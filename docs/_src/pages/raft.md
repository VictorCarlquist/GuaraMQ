# Raft

Raft mode runs a self-contained cluster of 3 or 5 nodes, where each node keeps its own local storage and replicates state using the Raft consensus protocol — with no external database required. Using an odd number of nodes lets the cluster survive 1 failure (in a 3-node cluster) or 2 failures (in a 5-node cluster) while maintaining a majority quorum.

## Starting a cluster

Every node starts with the full peer list, using the format `id=raft_addr@amqp_addr@admin_addr@grpc_addr` (node ID followed by its Raft, AMQP, Admin HTTP, and gRPC addresses). Here is how to launch a three-node cluster locally on one machine:

```bash
PEERS="1=127.0.0.1:7001@127.0.0.1:5672@127.0.0.1:8080@127.0.0.1:9090,\
2=127.0.0.1:7002@127.0.0.1:5673@127.0.0.1:8081@127.0.0.1:9091,\
3=127.0.0.1:7003@127.0.0.1:5674@127.0.0.1:8082@127.0.0.1:9092"

for i in 1 2 3; do
  ./target/release/guaramq --storage-backend raft --raft-node-id $i --raft-peers "$PEERS" \
    --raft-addr 127.0.0.1:700$i --amqp-addr 127.0.0.1:567$((1 + i)) \
    --admin-addr 127.0.0.1:808$((i - 1)) --grpc-addr 127.0.0.1:909$((i - 1)) \
    --data-dir ./data/n$i &
done
```

Clients can connect to any node in the cluster: followers automatically forward AMQP and admin traffic to the current leader.

```bash
curl localhost:8081/admin/cluster        # {"mode": "raft", "node_id": "1", "leader_node_id": "1", "leader_epoch": 2}
```

## How Raft works in GuaraMQ {#how-it-behaves}

- **Writes require a quorum.** A commit needs a majority of nodes: 2 of 3, or 3 of 5. Without a quorum, publishes wait rather than being confirmed locally and risking data loss later.
- **Pre-Vote prevents election storms.** A node that was temporarily isolated checks whether peers are healthy before starting a real election, so reconnecting after a partition does not disrupt a healthy leader.
- **Fail-stop on leadership loss.** If a leader loses its term, it exits immediately with code `75` and rejoins as a follower when restarted. Run GuaraMQ under a process supervisor that restarts it automatically.
- **One fsync per round in a shared Raft log.** Every Raft group on a node writes to one shared Raft log, so each `fsync` makes pending entries durable for all groups at once. Each node then applies committed writes to its local exchange logs and queue state without blocking on disk, flushing them in a checkpoint every second. After a crash, the node replays the Raft log from the last checkpoint so no confirmed message is lost.
- **Binary log and RPCs with rolling upgrades.** Both the Raft log and inter-node RPCs use a binary format. Newer nodes can still read logs written by older versions and fall back to JSON when talking to peers that have not been upgraded yet, allowing you to upgrade [one node at a time](releases.html). Downgrading is not possible: once a node runs a version with the shared Raft log, an older binary refuses to start on its data. Take a [backup](backup.html) before upgrading.
- **Pipelined replication.** The leader keeps up to 32 batches in flight per follower and group, so network latency (such as a 1 ms round trip between nodes) does not cap commits at one batch per round trip. Peers on an older version fall back to one batch per round trip, as before.
- **Lightweight snapshot catch-up.** Lagging followers catch up using snapshots that carry only a manifest (topology, queue states, and log heads) — never the events themselves. The lagging node pulls only the missing events, in chunks, from its peers.
- **Replicated retention.** Retention policies are replicated through Raft so every replica deletes the exact same range.

## Tuning

| Option | Default |
|---|---|
| `--raft-heartbeat-ms` | 50 |
| `--raft-election-timeout-min-ms` / `-max-ms` | 150 / 300 |
| `--raft-append-window` | 32 batches in flight per follower and group (0 = one per round trip) |
| `--raft-snapshot-every` | 50000 entries |
| `--raft-local-mode` | `fs_log` (also `embedded_kv`, `hybrid`) |

On a busy or noisy network, increase the election timeouts before tuning anything else.

For adding or removing nodes at runtime, and repairing a broken replica, see [Membership and resync](membership.html).
