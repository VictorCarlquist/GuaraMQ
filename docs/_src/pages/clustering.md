# Clustering overview

A single GuaraMQ node is fast and simple to operate, but production workloads eventually need high availability or more write throughput than one machine can provide. GuaraMQ supports three clustering modes, and all of them uphold the same core guarantee: a write is confirmed to the client only after it is durable on the replicated side.

| Mode | Replication | Leader election | Typical use |
|---|---|---|---|
| Single node (`fs_log`, `embedded_kv`, `hybrid`) | None (local fsync) | — | Dev, edge, a single host |
| PostgreSQL lease (`--storage-backend postgres`) | Your PostgreSQL HA | A lease with a fencing epoch | Teams already running PostgreSQL HA |
| [Raft](raft.html) (`--storage-backend raft`) | Raft over local storage | Pre-Vote, randomized timeouts | 3 to 5 nodes, no external database |
| [Multi-Raft](multi-raft.html) (`--raft-groups N`) | N Raft groups on one port | Per group, leaders balanced | 3 to 5 nodes, writes spread across nodes |

## Shared guarantees across all modes {#things-that-are-the-same-everywhere}

Even though the storage and consensus layers differ between modes, the operational behavior seen by clients stays consistent:

- **One leader runs the actors.** Within each group, a single leader owns the exchanges and queues. Other nodes transparently forward client traffic to that leader, so applications can connect to any node in the cluster.
- **Writes are confirmed only after replication.** A publish confirm means the write has been committed by PostgreSQL or by a Raft quorum — never just accepted in memory on a single node.
- **Zombie leaders cannot write.** If a node can no longer prove it is the active leader, it is fenced: it stops serving traffic and rejects every write. Deliveries also carry an `x-lock-epoch` derived from the leader term, so acknowledgments coming from consumers attached to a stale leader are ignored.
- **Consumers follow leadership changes.** When leadership moves to another node, consumers are cancelled on the old leader and automatically resubscribe on the new one.

## PostgreSQL lease mode

In PostgreSQL lease mode, `N` stateless brokers share a single PostgreSQL deployment. One broker holds the active lease and runs the actors, while the remaining brokers proxy client traffic to it and automatically take over if the lease expires (`--lease-ttl-ms`, default 10 s). Replication and durability are handled entirely by PostgreSQL.

```bash
guaramq --storage-backend postgres --postgres-url postgres://... \
        --node-id broker-1 --advertise-amqp 10.0.0.1:5672 --advertise-admin 10.0.0.1:8080
```

## Choosing a clustering mode {#which-one}

- **Already run PostgreSQL HA you trust?** PostgreSQL lease mode gives you failover with the fewest moving parts.
- **Want zero external dependencies?** Use [Raft](raft.html) for built-in consensus over local disk.
- **Is a single Raft leader becoming a write bottleneck?** Use [Multi-Raft](multi-raft.html) to partition data into multiple groups and spread leaders across nodes.
