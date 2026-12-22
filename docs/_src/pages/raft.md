# Raft

A cluster of 3 or 5 nodes, each with its own local storage, replicated with Raft. No external database.

## Starting a cluster

Every node gets the full peer list, in the format `id=raft_addr@amqp_addr@admin_addr@grpc_addr`. Three nodes on one machine:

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

Connect to any node: the ones that are not the leader forward AMQP and admin traffic to the leader.

```bash
curl localhost:8081/admin/cluster        # {"mode": "raft", "node_id": "1", "leader_node_id": "1", "leader_epoch": 2}
```

## How it behaves

- **Writes need a quorum.** 2 of 3, or 3 of 5. Without a quorum, publishes wait instead of being confirmed and lost later.
- **Pre-Vote.** A node that was isolated cannot disturb a healthy leader when it comes back.
- **Fail-stop on leadership loss.** A leader that loses its term exits (code 75) and comes back as a follower. Let your supervisor restart it.
- **One fsync per round, in the Raft log.** Every Raft group of a node writes to one shared log, and each fsync makes durable whatever all of them have pending. Each node applies writes to its own exchange logs and queue state without waiting for the disk, and makes them durable in a checkpoint every second. After a crash it replays the Raft log from the last checkpoint, so nothing confirmed is lost.
- **Binary log and RPCs, upgraded in place.** The Raft log and the messages between nodes are binary. A new node still reads a log written by an older one and talks JSON to peers that have not been upgraded yet, so you can upgrade [one node at a time](releases.html). Downgrading is not possible: once a node runs a version with the shared Raft log, an older binary refuses to start on its data. Take a [backup](backup.html) first.
- **Replication does not wait a round trip per batch.** The leader keeps up to 32 batches in flight to each follower and group, so a network with a millisecond of latency between nodes does not cap commits at one batch per round trip. Peers on an older version get one batch per round trip, as before.
- **Lagging followers catch up by snapshot.** Snapshots carry a manifest (topology, queue states, log heads), never the events. The lagging node pulls only the events it is missing, in chunks, from the others.
- **Retention is replicated.** Every replica deletes the same range.

## Tuning

| Option | Default |
|---|---|
| `--raft-heartbeat-ms` | 50 |
| `--raft-election-timeout-min-ms` / `-max-ms` | 150 / 300 |
| `--raft-append-window` | 32 batches in flight per follower and group (0 = one per round trip) |
| `--raft-snapshot-every` | 50000 entries |
| `--raft-local-mode` | `fs_log` (also `embedded_kv`, `hybrid`) |

On a busy or noisy network, raise the election timeouts before anything else.

Adding and removing nodes at runtime, and repairing a broken replica, are in [Membership and resync](membership.html).
