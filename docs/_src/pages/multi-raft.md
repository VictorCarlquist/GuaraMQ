# Multi-Raft

With a single Raft group, one leader handles every write in the cluster, which eventually caps throughput to what a single machine can handle. Multi-Raft removes that bottleneck by splitting data into `N` independent Raft groups. Each group is a complete shard — with its own topology, logs, queue state, and leader — and GuaraMQ spreads those leaders across the nodes in your cluster.

```bash
guaramq --storage-backend raft --raft-groups 6 --raft-node-id 1 --raft-peers "$PEERS" ...
```

## Placement: hash tags

GuaraMQ decides which group owns an exchange or queue based on its name, using Redis Cluster–style hash tags (`{...}`). Any resources that share the same tag always live in the same group:

```python
ch.exchange_declare("{orders}.log", "direct", durable=True)
ch.queue_declare("{orders}.billing", durable=True)     # same tag, same group
ch.queue_bind("{orders}.billing", "{orders}.log", "paid")
```

Everything containing `{orders}` is placed in the same group. Names without a hash tag fall back to the default group (`--raft-default-group`), so existing applications keep working without changes.

You can check which group owns a resource and which node currently leads it at any time:

```bash
curl "localhost:8080/admin/placement/%7Borders%7D.log"   # tag, group, and current leader
```

!!! warning
    Operations never cross group boundaries: a binding, dead-letter exchange, or [transaction](transactions.html) spanning two different groups is rejected with `PRECONDITION_FAILED`. Always use the same hash tag for resources that need to work together.

## Any node, any client

Clients can connect to any node without needing to know how groups are placed. Commands are routed to the owning group's leader over an internal bus multiplexed on the Raft port. When leadership moves to another node, consumers automatically resubscribe to the new leader without noticing an interruption.

Leadership loss is also isolated per group: losing leadership of one group fences only that group's broker, while the node keeps serving all other groups normally.

## Balancing and memory

- **Automatic leader rebalancing:** Leaders are rebalanced every `--raft-balance-interval-ms` (3 s), moving only to nodes whose logs are caught up.
- **Bounded memory usage:** Cache memory is bounded by `--raft-cache-budget-mb` (shared across groups) and `--raft-event-cache-mb`.
- **One shared Raft log per node:** Every group on a node shares a single Raft WAL (`raft-wal/` inside the data directory). Each `fsync` flushes pending entries for all groups together, so adding more groups does not create competing `fsync`s on disk.
- **Manual leader transfer:** Use `POST /admin/groups/{g}/transfer-leader/{node}` to move a group's leader manually.

## Partial replicas

By default, every node replicates every group. Passing `--raft-replicas R` places each group on only `R` nodes, so larger clusters do not have to store every shard on every machine. Even a node that does not replicate a given group can still serve clients for it — it discovers the leader from its peers and forwards requests transparently. Groups can also grow or shrink later; see [Membership and resync](membership.html).

## Admin

`/admin/cluster` reports the state of every group: current leader, term, this node's role, log and applied indexes, and replicas. Every node serves `/metrics` and the [KEDA](monitoring.html#keda) scalers (`/keda/queues/{queue}`, `/api/queues/{vhost}/{queue}`, and gRPC on `--grpc-addr`) for queues belonging to any group, regardless of where each group's leader lives.
