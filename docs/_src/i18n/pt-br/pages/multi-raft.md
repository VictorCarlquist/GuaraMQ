<!-- source: 26af336e7d91 -->
# Multi-Raft {#multi-raft}

Com um grupo Raft, um nó (o líder) faz toda a escrita. O Multi-Raft divide os dados em N grupos, cada um um shard completo (topologia, logs, estado das filas) com o próprio líder, e espalha os líderes entre os nós.

```bash
guaramq --storage-backend raft --raft-groups 6 --raft-node-id 1 --raft-peers "$PEERS" ...
```

## Posicionamento: hash tags {#placement-hash-tags}

O grupo de uma exchange ou fila vem do nome dela, com uma hash tag como no Redis Cluster:

```python
ch.exchange_declare("{orders}.log", "direct", durable=True)
ch.queue_declare("{orders}.billing", durable=True)     # same tag, same group
ch.queue_bind("{orders}.billing", "{orders}.log", "paid")
```

Tudo com `{orders}` fica no mesmo grupo. Nomes sem tag vão para o grupo padrão (`--raft-default-group`), então as aplicações existentes funcionam sem mudanças.

```bash
curl "localhost:8080/admin/placement/%7Borders%7D.log"   # tag, group and its current leader
```

!!! warning "Atenção"
    Nada atravessa grupos: um binding, uma dead-letter exchange ou uma [transação](transactions.html) entre dois grupos é recusado com `PRECONDITION_FAILED`. Use a mesma hash tag para coisas que trabalham juntas.

## Qualquer nó, qualquer cliente {#any-node-any-client}

Os clientes podem se conectar a qualquer nó. Os comandos vão para o líder do grupo dono por um barramento interno na porta do Raft. Quando um líder muda, os consumidores se inscrevem de novo no novo sem perceber.

Perder a liderança de um grupo isola (fencing) só o broker daquele grupo: o nó continua atendendo os outros grupos.

## Balanceamento e memória {#balancing-and-memory}

- Os líderes são rebalanceados a cada `--raft-balance-interval-ms` (3 s), só para nós que estão em dia.
- A memória é limitada por `--raft-cache-budget-mb` (dividido entre os grupos) e `--raft-event-cache-mb`.
- Todos os grupos de um nó dividem um único log do Raft (`raft-wal/` no diretório de dados). Cada fsync cobre o que todos os grupos têm pendente, então mais grupos não significam mais fsyncs disputando o disco.
- `POST /admin/groups/{g}/transfer-leader/{node}` move um líder manualmente.

## Réplicas parciais {#partial-replicas}

Por padrão, todo nó replica todo grupo. Com `--raft-replicas R`, cada grupo é criado em só R nós, e um nó continua atendendo os grupos que não replica (ele encontra o líder pelos outros). Os grupos podem crescer ou diminuir depois, veja [Membros e ressincronização](membership.html).

## Administração {#admin}

`/admin/cluster` mostra cada grupo: líder, termo, papel deste nó, índices do log e aplicados, réplicas. Todo nó responde `/metrics` e os scalers do [KEDA](monitoring.html#keda) (`/keda/queues/{queue}`, `/api/queues/{vhost}/{queue}` e gRPC em `--grpc-addr`) para filas de todos os grupos.
