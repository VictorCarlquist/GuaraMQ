<!-- source: 66bcd8c2c32c -->
# Kubernetes {#kubernetes}

O repositório tem manifestos de exemplo em [`deploy/kubernetes`](https://github.com/VictorCarlquist/GuaraMQ/tree/main/deploy/kubernetes):

| Arquivo | O quê |
|---|---|
| `guaramq-single-node.yaml` | Um broker com um volume persistente |
| `guaramq-postgres-ha.yaml` | N brokers sem estado sobre PostgreSQL HA (modo lease) |
| `consumer-deployment.yaml` | Um deployment de consumidor |
| `keda-scaledobject.yaml` | Autoscaling dos consumidores pelos agregados ativos |

As credenciais vêm de um `Secret` do Kubernetes (chamado `guaramq` nos exemplos), nunca do próprio manifesto.

## O que acertar {#things-to-get-right}

- **Descritores de arquivo**: cada exchange mantém arquivos de segmento abertos. O broker eleva o seu `RLIMIT_NOFILE` soft até o limite hard do runtime de contêiner e registra isso ao iniciar (`file descriptor limit`); se ele avisar, aumente o limite hard no runtime (configuração do containerd/CRI-O), já que a imagem não tem shell para rodar `ulimit`.
- **Imagem**: fixe uma versão (`ghcr.io/victorcarlquist/guaramq:0.2.0`), nunca `latest`. Ela roda com o uid 65532; defina `fsGroup: 65532` para que ela consiga gravar no volume (veja [Versões e atualizações](releases.html)).
- **Desligamento gracioso**: no `SIGTERM`, o broker para de forma limpa. Tudo o que foi confirmado já está em disco, então um kill também é seguro, só que a recuperação demora mais.
- **Código de saída 75**: nos modos de cluster, um nó que perde a liderança de um jeito de que não consegue se recuperar, ou que precisa de uma ressincronização, sai com 75 de propósito. Deixe o Kubernetes reiniciá-lo (`restartPolicy: Always`).
- **Probes**: `GET /health` na porta de administração, sem login.
- **Escale os consumidores pelos agregados ativos**: veja [Monitoramento e autoscaling](monitoring.html).

A imagem guarda os dados em `/data`. Use um StatefulSet com um `volumeClaimTemplate`, para que cada nó mantenha a sua identidade e o seu volume, e `fsGroup: 65532`, para que o volume tenha permissão de escrita: veja [Diretório de dados e volumes](data.html).
