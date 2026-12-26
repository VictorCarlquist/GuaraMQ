<!-- source: 443430cc53f6 -->
# Kubernetes {#kubernetes}

O repositório traz manifestos prontos para adaptação em [`deploy/kubernetes`](https://github.com/VictorCarlquist/GuaraMQ/tree/main/deploy/kubernetes), cobrindo implantação em nó único, PostgreSQL HA, consumidores e KEDA:

| Arquivo | Finalidade |
|---|---|
| `guaramq-single-node.yaml` | Broker único apoiado em um volume persistente |
| `guaramq-postgres-ha.yaml` | N brokers *stateless* sobre PostgreSQL HA (modo lease) |
| `consumer-deployment.yaml` | Exemplo de Deployment para consumidores |
| `keda-scaledobject.yaml` | Autoscaling de consumidores com base em agregados ativos |

Armazene as credenciais em um `Secret` do Kubernetes (chamado `guaramq` nos exemplos), nunca diretamente nos manifestos dos workloads.

## Pontos importantes de configuração {#things-to-get-right}

- **Descritores de arquivo**: cada exchange mantém arquivos de segmento abertos. Ao iniciar, o broker eleva automaticamente seu limite *soft* de `RLIMIT_NOFILE` até o limite *hard* do runtime de contêiner e registra o valor efetivo no log (`file descriptor limit`). Se o broker emitir um aviso, aumente o limite *hard* na configuração do runtime (`containerd` ou `CRI-O`), pois a imagem é *distroless* e não inclui shell para executar `ulimit`.
- **Imagem e permissões**: fixe sempre uma tag de versão específica (como `ghcr.io/victorcarlquist/guaramq:0.2.0`), nunca `latest`. O contêiner executa com UID `65532`, portanto defina `fsGroup: 65532` no `securityContext` do pod para que o broker consiga gravar no volume montado (veja [Releases e atualizações](releases.html)).
- **Encerramento gracioso**: ao receber `SIGTERM`, o broker encerra suas atividades de forma limpa. Como todo evento confirmado já está persistido em disco, um encerramento abrupto também é seguro — a recuperação na próxima inicialização apenas leva um pouco mais de tempo.
- **Código de saída 75**: nos modos em cluster, quando um nó perde a liderança de forma irrecuperável ou precisa passar por uma ressincronização, ele encerra intencionalmente com o código `75`. Mantenha `restartPolicy: Always` para que o Kubernetes reinicie o contêiner automaticamente.
- **Probes**: configure as liveness probes apontando para `GET /health` na porta administrativa; o endpoint não exige autenticação.
- **Autoscaling de consumidores**: escale as réplicas de consumidores pelos agregados ativos, e não pela contagem bruta de mensagens (veja [Monitoramento e autoscaling](monitoring.html)).

A imagem armazena os dados em `/data`. Em implantações com estado, utilize um `StatefulSet` com `volumeClaimTemplate` para que cada nó preserve sua identidade e seu volume persistente dedicado, junto com `fsGroup: 65532` para garantir permissão de escrita no volume (veja [Diretório de dados e volumes](data.html)).
