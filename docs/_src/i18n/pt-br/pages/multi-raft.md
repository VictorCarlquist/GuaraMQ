<!-- source: 57266725e699 -->
# Multi-Raft {#multi-raft}

Com um único grupo Raft, apenas um líder processa todas as escritas do cluster, o que acaba limitando a vazão à capacidade de uma única máquina. O Multi-Raft elimina esse gargalo particionando os dados em `N` grupos Raft independentes. Cada grupo funciona como um shard completo — com topologia, logs, estado das filas e líder próprios — e o GuaraMQ distribui esses líderes entre os nós do cluster.

```bash
guaramq --storage-backend raft --raft-groups 6 --raft-node-id 1 --raft-peers "$PEERS" ...
```

## Distribuição com hash tags {#placement-hash-tags}

O GuaraMQ define em qual grupo uma exchange ou fila será alocada a partir do seu nome, usando hash tags no estilo do Redis Cluster (`{...}`). Recursos que compartilham a mesma tag ficam sempre no mesmo grupo:

```python
ch.exchange_declare("{orders}.log", "direct", durable=True)
ch.queue_declare("{orders}.billing", durable=True)     # mesma tag, mesmo grupo
ch.queue_bind("{orders}.billing", "{orders}.log", "paid")
```

Tudo que levar `{orders}` no nome vive no mesmo grupo. Nomes sem hash tag vão para o grupo padrão (`--raft-default-group`), permitindo que aplicações existentes continuem funcionando sem alterações.

Você pode consultar em qual grupo um recurso foi alocado e qual nó é o líder atual dele:

```bash
curl "localhost:8080/admin/placement/%7Borders%7D.log"   # tag, grupo e líder atual
```

!!! warning "Atenção"
    Nenhuma operação atravessa fronteiras de grupo: um binding, uma dead-letter exchange ou uma [transação](transactions.html) entre dois grupos diferentes é recusado com `PRECONDITION_FAILED`. Use sempre a mesma hash tag para recursos que precisam interagir.

## Qualquer nó, qualquer cliente {#any-node-any-client}

Os clientes podem se conectar a qualquer nó sem precisar conhecer a topologia dos grupos. Os comandos são roteados até o líder do grupo responsável por meio de um barramento interno multiplexado na própria porta do Raft. Quando a liderança de um grupo muda, os consumidores se reinscrevem automaticamente no novo líder sem perceber interrupção.

Perdas de liderança também ficam isoladas por grupo: perder a liderança de um grupo aplica fencing apenas ao broker daquele grupo, enquanto o nó continua atendendo normalmente todos os outros grupos.

## Balanceamento e memória {#balancing-and-memory}

- **Rebalanceamento automático de líderes:** os líderes são rebalanceados a cada `--raft-balance-interval-ms` (3 s), sempre migrando apenas para nós que estejam em dia com a replicação.
- **Uso de memória controlado:** o consumo de cache é limitado por `--raft-cache-budget-mb` (dividido entre os grupos) e `--raft-event-cache-mb`.
- **Um único log do Raft por nó:** todos os grupos de um nó compartilham o mesmo WAL do Raft (`raft-wal/` no diretório de dados). Cada `fsync` grava em disco tudo o que os grupos têm pendente ao mesmo tempo, então criar mais grupos não gera mais `fsync`s disputando o disco.
- **Transferência manual de líder:** `POST /admin/groups/{g}/transfer-leader/{node}` transfere a liderança de um grupo manualmente para outro nó.

## Réplicas parciais {#partial-replicas}

Por padrão, todo nó replica todos os grupos. Com `--raft-replicas R`, cada grupo passa a ser replicado em apenas `R` nós, evitando que clusters maiores precisem armazenar todos os shards em todas as máquinas. Mesmo um nó que não replica determinado grupo continua atendendo clientes para ele — basta descobrir o líder através dos peers e encaminhar a requisição. Os grupos podem crescer ou diminuir depois; veja [Membros do cluster e ressincronização](membership.html).

## Administração {#admin}

O endpoint `/admin/cluster` exibe o estado de cada grupo: líder atual, termo, papel deste nó, índices do log e aplicados, além das réplicas. Todo nó responde em `/metrics` e nos scalers do [KEDA](monitoring.html#keda) (`/keda/queues/{queue}`, `/api/queues/{vhost}/{queue}` e gRPC em `--grpc-addr`) para filas de todos os grupos, independentemente de onde esteja o líder de cada grupo.
