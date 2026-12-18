# Multi-Raft

With one Raft group, one node (the leader) does all the writing. Multi-Raft splits the data into N groups, each one a complete shard (topology, logs, queue state) with its own leader, and spreads the leaders across the nodes.

```bash
guaramq --storage-backend raft --raft-groups 6 --raft-node-id 1 --raft-peers "$PEERS" ...
```

## Placement: hash tags

The group of an exchange or queue comes from its name, with a hash tag like Redis Cluster:

```python
ch.exchange_declare("{orders}.log", "direct", durable=True)
ch.queue_declare("{orders}.billing", durable=True)     # same tag, same group
ch.queue_bind("{orders}.billing", "{orders}.log", "paid")
```

Everything with `{orders}` lives in the same group. Names without a tag go to the default group (`--raft-default-group`), so existing apps work unchanged.

```bash
curl "localhost:8080/admin/placement/%7Borders%7D.log"   # tag, group and its current leader
```

!!! warning
    Nothing crosses groups: a binding, a dead-letter exchange or a [transaction](transactions.html) between two groups is refused with `PRECONDITION_FAILED`. Use the same hash tag for things that work together.

## Any node, any client

Clients can connect to any node. Commands go to the leader of the owning group through an internal bus on the Raft port. When a leader moves, consumers resubscribe on the new one without noticing.

Losing the leadership of one group fences only that group's broker: the node keeps serving the other groups.

## Balancing and memory

- Leaders are rebalanced every `--raft-balance-interval-ms` (3 s), only to nodes that are caught up.
- Memory is bounded by `--raft-cache-budget-mb` (split among groups) and `--raft-event-cache-mb`.
- All groups of a node share one Raft log (`raft-wal/` in the data directory). Each fsync covers what every group has pending, so more groups do not mean more fsyncs competing for the disk.
- `POST /admin/groups/{g}/transfer-leader/{node}` moves a leader by hand.

## Partial replicas

By default every node replicates every group. With `--raft-replicas R`, each group is created on R nodes only, and a node still serves groups it does not replicate (it finds the leader through the others). Groups can grow or shrink later, see [Membership and resync](membership.html).

## Admin

`/admin/cluster` shows each group: leader, term, role of this node, log and applied indexes, replicas. Every node answers `/metrics` and the [KEDA](monitoring.html#keda) scalers (`/keda/queues/{queue}`, `/api/queues/{vhost}/{queue}` and gRPC on `--grpc-addr`) for queues of every group.
