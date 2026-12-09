<!-- source: 662cdb4ea1ab -->
# Visão geral do cluster {#clustering-overview}

Um nó é ótimo até deixar de ser. O GuaraMQ tem três jeitos de rodar em cluster, e em todos eles uma escrita só é confirmada depois de estar durável no lado replicado.

| Modo | Replicação | Eleição de líder | Uso típico |
|---|---|---|---|
| Nó único (`fs_log`, `embedded_kv`, `hybrid`) | Nenhuma (fsync local) | — | Desenvolvimento, edge, um único host |
| Lease no PostgreSQL (`--storage-backend postgres`) | O seu PostgreSQL HA | Um lease com época de fencing | Times que já rodam PostgreSQL HA |
| [Raft](raft.html) (`--storage-backend raft`) | Raft sobre armazenamento local | Pre-Vote, timeouts aleatórios | 3 a 5 nós, sem banco externo |
| [Multi-Raft](multi-raft.html) (`--raft-groups N`) | N grupos Raft numa porta | Por grupo, líderes balanceados | 3 a 5 nós, escritas espalhadas entre os nós |

## O que é igual em todos {#things-that-are-the-same-everywhere}

- **Um líder roda os atores.** Em cada grupo, o líder é dono das exchanges e das filas. Os outros nós encaminham os clientes para ele, então você pode se conectar a qualquer nó.
- **As escritas são confirmadas depois da replicação.** Uma confirmação significa gravado pelo PostgreSQL ou pelo quórum do Raft.
- **Líderes zumbis não conseguem escrever.** Um nó que não consegue provar que é o líder é isolado (fencing): ele para de atender e recusa toda escrita. As entregas trazem `x-lock-epoch`, derivado do termo do líder, então os acks dos consumidores de um líder antigo são ignorados.
- **Os consumidores seguem o líder.** Quando a liderança muda, os consumidores são cancelados no líder antigo e se inscrevem de novo no novo.

## Modo lease no PostgreSQL {#postgresql-lease-mode}

```bash
guaramq --storage-backend postgres --postgres-url postgres://... \
        --node-id broker-1 --advertise-amqp 10.0.0.1:5672 --advertise-admin 10.0.0.1:8080
```

N brokers sem estado compartilham um PostgreSQL. Um segura o lease e roda os atores; os outros fazem proxy para ele e assumem quando o lease expira (`--lease-ttl-ms`, 10 s). Replicação e durabilidade são trabalho do PostgreSQL.

## Qual escolher? {#which-one}

- Já tem um PostgreSQL HA em que confia? O modo lease é o que tem menos peças móveis.
- Não quer nenhuma dependência externa? [Raft](raft.html).
- Um único líder Raft é o seu gargalo? O [Multi-Raft](multi-raft.html) espalha os líderes entre os nós.
