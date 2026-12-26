# Membership and resync

In production, nodes are added, replaced, and decommissioned over time. In both Raft and Multi-Raft modes, you can change cluster membership at runtime without downtime, and a replica that loses local data can repair itself safely.

## Adding a node

Start the new node with `--raft-peers` listing both itself and the existing nodes, then register it with the cluster:

```bash
curl -X POST localhost:8080/admin/cluster/members -H 'content-type: application/json' \
     -d '{"node_id": 4, "raft": "10.0.0.4:7000", "amqp": "10.0.0.4:5672", "admin": "10.0.0.4:8080", "grpc": "10.0.0.4:9090"}'
curl localhost:8080/admin/cluster/members        # leader, voters, learners, operations in progress
```

The new node joins first as a *learner* — it receives replicated data without counting toward the quorum yet, so an empty node never slows down or threatens commits. Once it catches up through a snapshot, the cluster promotes it to *voter*. The `POST` returns `202` immediately; use `GET` to follow progress.

## Removing a node

```bash
curl -X DELETE localhost:8080/admin/cluster/members/2
```

Removal is refused (`409`) if the remaining voters would no longer have a live majority. This safeguard prevents you from accidentally shrinking the cluster to a point where it can no longer commit writes.

## Automatic resync

Each node checks its own local replica every `--raft-resync-check-ms` (10 s). If a segment is missing, the node runs an automatic recovery workflow:

1. It asks the leader to remove it from the membership.
2. It writes a `RESYNC` marker and exits (code `75`, so your supervisor restarts it).
3. On restart, it wipes its local copy of the data and asks to rejoin as a learner.
4. It pulls a snapshot from its peers and is promoted back to voter.

Why not just wipe the disk and restart the node directly? A voter that loses its data also loses the record of its votes and the entries it already acknowledged. If it came back immediately as a voting member, it could break quorum guarantees and cause already-committed data to be lost. Leaving the voter set first makes recovery safe.

You can also trigger a resync manually:

```bash
curl -X POST localhost:8080/admin/cluster/members/3/resync
```

Alternatively, create an empty `RESYNC` file in the node's data directory before restarting it.

## Multi-Raft

In Multi-Raft mode, the same operations are available per group on any node:

```bash
curl localhost:8080/admin/groups/0/members
curl -X POST localhost:8080/admin/groups/0/members -d '{"node_id": 3, "raft": "...", ...}'
curl -X DELETE localhost:8080/admin/groups/0/members/3
curl -X POST localhost:8080/admin/groups/0/members/3/resync
```

This is how you grow or shrink a group created with `--raft-replicas`.

!!! note
    In Multi-Raft, a resync restarts the whole node; its other groups simply catch up from their logs.
