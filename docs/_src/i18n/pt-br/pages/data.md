<!-- source: 21d47a12aeaf -->
# Diretório de dados e volumes {#data-directory-and-volumes}

Tudo o que o GuaraMQ persiste localmente fica em um único diretório, definido por `--data-dir` (cujo padrão na imagem de contêiner é `/data`). Se esse diretório for perdido, os dados do broker vão embora junto — por isso, ao rodar em contêiner, `/data` precisa ser montado em um volume persistente.

## O que há dentro {#what-is-inside}

```
/data
├── exchanges/<name>/segments/        logs de eventos: cada evento, em ordem
├── exchanges/<name>/aggregate_idx/   índice de versões por agregado
├── queues/                           estado das filas: ponteiros, acks e posições de grupos de consumidores
├── kv/                               exchanges usando o backend embedded_kv
├── cluster/                          topologia (exchanges, filas, bindings) e épocas
├── raft/                             máquina de estados do Raft e log Raft em raft/wal (modo raft)
├── raft-wal/                         log Raft compartilhado por todos os grupos (Multi-Raft)
└── groups/<n>/                       diretórios equivalentes para cada grupo Raft (Multi-Raft)
```

Como as filas guardam apenas ponteiros leves para os logs das exchanges — em vez de duplicar payloads —, o espaço ocupado em `--data-dir` corresponde basicamente ao tamanho dos logs das exchanges. Dimensione o disco multiplicando sua taxa esperada de publicação pela janela de [retenção](retention.html).

> No modo `postgres`, os eventos e o estado ficam no PostgreSQL, então os pods do broker não precisam de volume persistente.

## Docker no seu notebook {#docker-on-your-laptop}

Para desenvolvimento local, um volume nomeado do Docker é o caminho mais simples:

```bash
docker run -d --name guaramq -p 5672:5672 -p 8080:8080 \
  -v guaramq-data:/data ghcr.io/victorcarlquist/guaramq:latest
```

O Docker cria `guaramq-data` na primeira execução e preserva os dados mesmo se o contêiner for removido. Executar `docker rm guaramq` mantém os dados intactos; apenas `docker volume rm guaramq-data` os apaga.

### Usando um diretório do host {#a-host-directory}

Se você preferir salvar os arquivos em um diretório específico do host (um disco dedicado, por exemplo), fique atento à propriedade do diretório. A imagem roda como usuário não-root com UID **65532**, então um diretório criado pelo seu usuário não terá permissão de escrita e o broker encerrará imediatamente ao iniciar:

```
ERROR guaramq: falha fatal: local_epoch.meta: Permission denied (os error 13)
```

Atribua a propriedade do diretório ao UID 65532 uma única vez antes de subir o contêiner:

```bash
sudo mkdir -p /srv/guaramq
sudo chown 65532:65532 /srv/guaramq
docker run -d -v /srv/guaramq:/data ... ghcr.io/victorcarlquist/guaramq:latest
```

Outra opção é executar o contêiner com o seu próprio UID e GID para coincidir com o dono do diretório: `docker run --user "$(id -u):$(id -g)" -v "$PWD/data:/data" ...`.

## Docker em produção {#docker-in-production}

Exemplo de `compose.yaml` pronto para produção em nó único:

```yaml
services:
  guaramq:
    image: ghcr.io/victorcarlquist/guaramq:0.3.1   # fixe uma versão; evite :latest
    restart: unless-stopped
    stop_grace_period: 30s
    ports:
      - "5672:5672"
      - "8080:8080"
    volumes:
      - guaramq-data:/data
    ulimits:
      nofile: { soft: 1048576, hard: 1048576 }
    environment:
      GUARAMQ_USERS_FILE: /etc/guaramq/users.json
    configs:
      - source: users
        target: /etc/guaramq/users.json

configs:
  users:
    file: ./users.json   # veja Usuários, permissões e TLS

volumes:
  guaramq-data:
```

Por que cada configuração importa:

- **`ulimits.nofile`**: cada conexão de cliente e cada segmento aberto consome um descritor de arquivo. O broker registra o limite efetivo ao iniciar (`file descriptor limit nofile=1048576`) e emite um aviso se ele estiver baixo.
- **`stop_grace_period`**: dá tempo ao broker para concluir o desligamento limpo ao receber `SIGTERM`. Tudo o que já foi confirmado está garantido em disco, então um encerramento abrupto também não perde mensagens confirmadas — apenas deixa a recuperação no próximo boot mais lenta.
- **`GUARAMQ_USERS_FILE`**: sem um arquivo de usuários, o broker inicia em modo de desenvolvimento, com `guest`/`guest` e a porta de administração sem autenticação. Veja [Usuários, permissões e TLS](security.html).
- **Sem `healthcheck` no contêiner**: a imagem é mínima e não inclui shell nem `curl`. Faça a verificação externa em `GET /health` na porta 8080 pelo seu load balancer ou sistema de monitoramento.

Para gravar os dados em um disco dedicado do host, troque o volume nomeado pelo bind mount do diretório do host da seção anterior (aplicando `chown 65532:65532`).

## Kubernetes {#kubernetes}

Use um **StatefulSet** com `volumeClaimTemplate`. Assim, cada pod recebe o próprio PersistentVolumeClaim e volta a montar o mesmo volume (mantendo sua identidade de rede) sempre que for reagendado. Nunca use um Deployment com volume compartilhado para o GuaraMQ.

```yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: guaramq
spec:
  serviceName: guaramq
  replicas: 1
  selector:
    matchLabels: { app: guaramq }
  template:
    metadata:
      labels: { app: guaramq }
    spec:
      terminationGracePeriodSeconds: 30
      securityContext:
        runAsNonRoot: true
        fsGroup: 65532          # concede permissão de escrita ao usuário da imagem
      containers:
        - name: guaramq
          image: ghcr.io/victorcarlquist/guaramq:0.3.1
          ports:
            - { containerPort: 5672 }
            - { containerPort: 8080 }
          readinessProbe:
            httpGet: { path: /health, port: 8080 }
          volumeMounts:
            - { name: data, mountPath: /data }
  volumeClaimTemplates:
    - metadata: { name: data }
      spec:
        storageClassName: guaramq-xfs
        accessModes: ["ReadWriteOnce"]
        resources: { requests: { storage: 200Gi } }
```

O manifesto completo — incluindo a `StorageClass` XFS, o init container de `vm.max_map_count` e o `Secret` de credenciais — está em [`deploy/kubernetes/guaramq-single-node.yaml`](https://github.com/VictorCarlquist/GuaraMQ/blob/main/deploy/kubernetes/guaramq-single-node.yaml).

Pontos importantes no Kubernetes:

- **`fsGroup: 65532`**: faz o Kubernetes conceder permissão de escrita no volume ao grupo 65532. Sem isso, o pod falha na inicialização com o mesmo erro `Permission denied` do exemplo com Docker.
- **`ReadWriteOnce`**: cada volume pertence exclusivamente a um pod. Nunca monte o mesmo volume em dois pods ao mesmo tempo.
- **StorageClass**: o exemplo usa XFS em volumes gp3 da AWS (`ebs.csi.aws.com`); ajuste o provisioner para o seu ambiente. Configure `reclaimPolicy: Retain` para que a exclusão acidental de um PVC não apague o disco subjacente.
- **Raft e Multi-Raft**: use o mesmo padrão de StatefulSet com `replicas: 3` (ou `5`). Cada nó mantém a própria cópia dos dados no seu PVC; se um nó voltar com o volume vazio, ele reingressa no cluster e se [ressincroniza](membership.html) automaticamente com os demais.
- **Expandindo o disco**: quando a `StorageClass` tem `allowVolumeExpansion: true`, basta aumentar o campo `storage` do PVC; a maioria dos drivers CSI expande o volume online, sem parada.

## O disco {#the-disk}

- **Use armazenamento em bloco local ou na nuvem**: SSD/NVMe local ou volumes de bloco na nuvem (EBS, Persistent Disk, Azure Disk). Como cada publisher confirm aguarda um `fsync`, a latência do disco define diretamente a latência de publicação.
- **Prefira XFS**: o XFS lida muito bem com inodes dinâmicos e arquivos grandes append-only; `ext4` também funciona bem.
- **Evite sistemas de arquivos de rede (NFS, EFS, SMB)**: a latência de `fsync` é alta, e a semântica de locks e consistência não atende ao que um log sequencial exige.
- **Um broker por diretório de dados**: apontar dois brokers para o mesmo `--data-dir` corrompe os arquivos, e nada impede você de fazer essa configuração por engano.
- **Mantenha folga em disco**: acima de 85% de uso (`--disk-circuit-breaker-pct`), as publicações são recusadas até que haja espaço novamente. Configure alertas para `broker_disk_usage_pct` (veja [Monitoramento](monitoring.html)).
- **Defina um limite de memória no contêiner**: cada fila mantém até `--queue-resident-limit` ponteiros pendentes em RAM e relê o excedente do log. Com um limite de memória configurado no contêiner, o GuaraMQ recusa publicações ao atingir 80% do limite em vez de deixar o kernel encerrar o processo pelo OOM killer (veja [Memória](queues.html#memory)).

## Backups {#backups}

Copiar o volume com o broker em execução não gera um backup consistente. Use o [backup](backup.html) nativo do GuaraMQ (incremental e com restauração para um ponto no tempo) apontado para outro diretório ou volume, ou tire um snapshot do volume somente com o broker parado de forma limpa.
