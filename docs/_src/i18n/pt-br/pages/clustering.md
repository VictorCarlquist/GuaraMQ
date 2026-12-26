<!-- source: e3e62bdb9b2a -->
# Visão geral de clustering {#clustering-overview}

Um único nó do GuaraMQ é simples e rápido de operar, mas cargas de produção acabam precisando de alta disponibilidade ou de mais vazão de escrita do que uma única máquina consegue entregar. O GuaraMQ oferece três modos de cluster, e em todos eles vale a mesma garantia fundamental: uma escrita só é confirmada ao cliente depois de estar durável no lado replicado.

| Modo | Replicação | Eleição de líder | Uso típico |
|---|---|---|---|
| Nó único (`fs_log`, `embedded_kv`, `hybrid`) | Nenhuma (`fsync` local) | — | Desenvolvimento, edge, host único |
| Lease com PostgreSQL (`--storage-backend postgres`) | Seu PostgreSQL em HA | Lease com época de fencing | Times que já operam PostgreSQL em HA |
| [Raft](raft.html) (`--storage-backend raft`) | Raft sobre armazenamento local | Pre-Vote e timeouts aleatórios | 3 a 5 nós, sem banco externo |
| [Multi-Raft](multi-raft.html) (`--raft-groups N`) | N grupos Raft na mesma porta | Por grupo, com líderes balanceados | 3 a 5 nós, escritas distribuídas entre os nós |

## Garantias comuns a todos os modos {#things-that-are-the-same-everywhere}

Mesmo mudando o mecanismo de armazenamento e consenso entre um modo e outro, o comportamento percebido pelos clientes permanece o mesmo:

- **Um único líder executa os atores.** Em cada grupo, um líder é responsável pelas exchanges e filas. Os outros nós encaminham o tráfego dos clientes automaticamente para ele, permitindo que a aplicação se conecte a qualquer nó do cluster.
- **Escritas só são confirmadas após a replicação.** Uma confirmação de publicação (confirm) significa que a escrita foi efetivada pelo PostgreSQL ou pelo quórum do Raft — nunca apenas aceita na memória de um único nó.
- **Líderes zumbis não conseguem escrever.** Se um nó não consegue mais provar que ainda detém a liderança, ele sofre fencing: para de atender requisições e recusa qualquer escrita. Além disso, as entregas carregam o cabeçalho `x-lock-epoch`, derivado do termo do líder, garantindo que acks vindos de consumidores ligados a um líder antigo sejam ignorados.
- **Consumidores acompanham as mudanças de liderança.** Quando a liderança muda de nó, os consumidores são cancelados no líder antigo e se reinscrevem automaticamente no novo líder.

## Modo lease com PostgreSQL {#postgresql-lease-mode}

No modo lease com PostgreSQL, `N` brokers sem estado compartilham a mesma instância (ou cluster) do PostgreSQL. Um broker mantém o lease ativo e executa os atores, enquanto os demais fazem proxy do tráfego dos clientes para ele e assumem automaticamente caso o lease expire (`--lease-ttl-ms`, padrão de 10 s). Toda a replicação e durabilidade ficam a cargo do PostgreSQL.

```bash
guaramq --storage-backend postgres --postgres-url postgres://... \
        --node-id broker-1 --advertise-amqp 10.0.0.1:5672 --advertise-admin 10.0.0.1:8080
```

## Qual modo escolher? {#which-one}

- **Já opera um PostgreSQL em HA no qual confia?** O modo lease oferece failover com a menor quantidade de componentes extras.
- **Prefere não depender de nenhum banco externo?** Use o [Raft](raft.html) para ter consenso nativo sobre disco local.
- **Um único líder Raft virou gargalo de escrita?** Use o [Multi-Raft](multi-raft.html) para particionar os dados em vários grupos e distribuir os líderes entre os nós.
