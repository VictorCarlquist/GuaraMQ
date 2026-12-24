<!-- source: 2c3f19567c45 -->
# Diretório de dados e volumes {#data-directory-and-volumes}

Tudo o que o GuaraMQ guarda fica em um diretório: `--data-dir`, que é `/data` na imagem. Perca-o e você perde os dados do broker. Por isso, num contêiner, `/data` precisa ser um volume.

## O que tem dentro {#what-is-inside}

```
/data
├── exchanges/<name>/segments/        the logs: every event, in order
├── exchanges/<name>/aggregate_idx/   index of aggregate versions
├── queues/                           queue state: pointers, acks, consumer group positions
├── kv/                               exchanges on the embedded_kv backend
├── cluster/                          topology (exchanges, queues, bindings) and epochs
├── raft/                             Raft state machine, and the Raft log in raft/wal (raft mode)
├── raft-wal/                         Raft log shared by every group (Multi-Raft)
└── groups/<n>/                       one of the above per Raft group (Multi-Raft)
```

As filas guardam ponteiros, não cópias, então o tamanho do diretório é basicamente o tamanho dos logs das suas exchanges. Planeje o disco a partir da sua taxa de publicação × [retenção](retention.html).

> no modo `postgres`, os eventos ficam no PostgreSQL, então os pods do broker não precisam de volume.

## Docker, no seu notebook {#docker-on-your-laptop}

Um volume nomeado é o jeito fácil:

```bash
docker run -d --name guaramq -p 5672:5672 -p 8080:8080 \
  -v guaramq-data:/data ghcr.io/victorcarlquist/guaramq:latest
```

O Docker cria `guaramq-data` na primeira execução e o mantém quando o contêiner é removido. `docker rm guaramq` é seguro; `docker volume rm guaramq-data` apaga os dados.

### Um diretório do host {#a-host-directory}

Se você quer os arquivos num diretório que você escolhe (um disco dedicado, por exemplo), cuidado com o dono. A imagem roda com o uid **65532**, não como root, então um diretório criado por você não tem permissão de escrita e o broker para ao iniciar:

```
ERROR guaramq: falha fatal: local_epoch.meta: Permission denied (os error 13)
```

Passe o diretório para esse uid uma vez:

```bash
sudo mkdir -p /srv/guaramq
sudo chown 65532:65532 /srv/guaramq
docker run -d -v /srv/guaramq:/data ... ghcr.io/victorcarlquist/guaramq:latest
```

Ou rode o contêiner como o dono do diretório: `docker run --user "$(id -u):$(id -g)" -v "$PWD/data:/data" ...`.

## Docker em produção {#docker-in-production}

Um `compose.yaml` para um nó:

```yaml
services:
  guaramq:
    image: ghcr.io/victorcarlquist/guaramq:0.3.1   # a version, never :latest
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
    file: ./users.json   # see Users, permissions and TLS

volumes:
  guaramq-data:
```

Para que serve cada linha:

- **`ulimits.nofile`**: cada conexão e cada segmento aberto é um descritor de arquivo. O broker registra o seu limite ao iniciar (`file descriptor limit nofile=1048576`) e avisa quando ele está baixo.
- **`stop_grace_period`**: no `SIGTERM`, o broker para de forma limpa. Tudo o que foi confirmado já está em disco, então um kill também é seguro, só que a recuperação demora mais.
- **`GUARAMQ_USERS_FILE`**: sem ele, o broker roda em modo de desenvolvimento, com `guest`/`guest` e a porta de administração aberta. Veja [Usuários, permissões e TLS](security.html).
- **Sem `healthcheck`**: a imagem não tem shell nem `curl` para rodar um. Verifique `GET /health` na porta 8080 de fora (pelo seu load balancer ou monitoramento).

Para guardar os dados num disco seu, troque o volume nomeado pelo diretório do host da seção anterior (com o `chown`).

## Kubernetes {#kubernetes}

Use um **StatefulSet** com um `volumeClaimTemplate`: cada pod ganha o seu próprio PersistentVolumeClaim, e o mantém (junto com a sua identidade) quando é reagendado. Um Deployment com um volume compartilhado é errado para o GuaraMQ.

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
        fsGroup: 65532          # makes the volume writable for the image's user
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

O exemplo completo, com a StorageClass XFS, o init container de `vm.max_map_count` e o Secret de credenciais, está em [`deploy/kubernetes/guaramq-single-node.yaml`](https://github.com/VictorCarlquist/GuaraMQ/blob/main/deploy/kubernetes/guaramq-single-node.yaml).

O que importa aqui:

- **`fsGroup: 65532`**: o Kubernetes entrega o volume a esse grupo, para o broker conseguir gravar nele. Sem isso, o pod falha com o mesmo `Permission denied` do exemplo do Docker.
- **`ReadWriteOnce`**: um pod por volume. Nunca monte o mesmo volume em dois pods.
- **A StorageClass**: no exemplo, é XFS em gp3 (`ebs.csi.aws.com`); troque o provisioner pelo seu. Defina `reclaimPolicy: Retain` nela se apagar o PVC por engano não pode apagar o disco.
- **Raft e Multi-Raft**: o mesmo template com `replicas: 3` (ou 5). Cada nó guarda a própria cópia dos dados no próprio PVC; um nó que volta com o volume vazio entra de novo no cluster e se [ressincroniza](membership.html) a partir dos outros.
- **Aumentando o disco**: se a StorageClass tiver `allowVolumeExpansion: true`, edite o pedido `storage` do PVC; a maioria dos drivers CSI aumenta o volume online.

## O disco {#the-disk}

- **Armazenamento em bloco local**: SSD ou NVMe, ou volumes de bloco na nuvem (EBS, Persistent Disk, Azure Disk). Cada confirmação espera um fsync, então a latência do disco é a latência da publicação.
- **XFS** é o sistema de arquivos recomendado (inodes dinâmicos, bom com arquivos grandes append-only); ext4 também funciona.
- **Nada de sistemas de arquivos de rede** (NFS, EFS, SMB): o fsync neles é lento, e o travamento e a consistência deles não são o que um log espera.
- **Um broker por diretório.** Dois brokers no mesmo diretório de dados o corrompem, e nada impede você de fazer isso.
- **Deixe espaço**: acima de 85% de uso do disco (`--disk-circuit-breaker-pct`), as publicações são recusadas até haver espaço de novo. Crie um alerta para `broker_disk_usage_pct` (veja [Monitoramento](monitoring.html)).
- **Defina um limite de memória**: cada fila mantém até `--queue-resident-limit` ponteiros pendentes na RAM (o resto é lido de volta do log). Com um limite de memória no contêiner, as publicações são recusadas a 80% dele, em vez de o broker ser morto por OOM (veja [Memória](queues.html#memory)).

## Backups {#backups}

Uma cópia do volume feita com o broker rodando não é um backup consistente. Use o [backup](backup.html) do próprio broker (incremental, com restauração para um ponto no tempo) para um diretório ou volume separado, ou tire um snapshot do volume com o broker parado.
