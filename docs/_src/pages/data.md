# Data directory and volumes

Everything GuaraMQ persists locally lives inside a single directory configured by `--data-dir` (which defaults to `/data` in the container image). If that directory is lost, the broker's data is lost with it — so whenever you run GuaraMQ in a container, `/data` must be backed by a persistent volume.

## What is inside

```
/data
├── exchanges/<name>/segments/        event logs: every event, in order
├── exchanges/<name>/aggregate_idx/   index of aggregate versions
├── queues/                           queue state: pointers, acks, consumer group positions
├── kv/                               exchanges using the embedded_kv backend
├── cluster/                          topology (exchanges, queues, bindings) and epochs
├── raft/                             Raft state machine and Raft log in raft/wal (raft mode)
├── raft-wal/                         shared Raft log across all groups (Multi-Raft)
└── groups/<n>/                       per-group data directories (Multi-Raft)
```

Because queues store lightweight pointers into exchange logs rather than duplicating payloads, the size of `--data-dir` is almost entirely determined by your exchange logs. Size your disk from your expected publish rate × [retention](retention.html).

> In `postgres` mode, events and state live in PostgreSQL, so broker pods do not need a persistent volume.

## Docker, on your laptop

For local development, a Docker named volume is the simplest option:

```bash
docker run -d --name guaramq -p 5672:5672 -p 8080:8080 \
  -v guaramq-data:/data ghcr.io/victorcarlquist/guaramq:latest
```

Docker creates `guaramq-data` on the first run and preserves it across container restarts and removals. Running `docker rm guaramq` leaves your data intact; `docker volume rm guaramq-data` deletes it.

### A host directory

If you prefer to store data in a specific host directory (such as a dedicated mount point), make sure its ownership matches the container user. The GuaraMQ image runs as non-root UID **65532**, so a directory owned by your user will not be writable and the broker will exit immediately on startup:

```
ERROR guaramq: falha fatal: local_epoch.meta: Permission denied (os error 13)
```

Transfer ownership of the directory to UID 65532 once before starting the container:

```bash
sudo mkdir -p /srv/guaramq
sudo chown 65532:65532 /srv/guaramq
docker run -d -v /srv/guaramq:/data ... ghcr.io/victorcarlquist/guaramq:latest
```

Alternatively, run the container under your own UID and GID so it matches the directory owner: `docker run --user "$(id -u):$(id -g)" -v "$PWD/data:/data" ...`.

## Docker in production

Here is a production-ready `compose.yaml` for a single node:

```yaml
services:
  guaramq:
    image: ghcr.io/victorcarlquist/guaramq:0.2.0   # pin a version; avoid :latest
    restart: unless-stopped
    stop_grace_period: 30s
    ports:
      - "5672:5672"
      - "8080:8080"
    volumes:
      - guaramq-data:/data
    ulimits:
      nofile: { soft: 1048576, hard: 1048576 }
    environment:
      GUARAMQ_USERS_FILE: /etc/guaramq/users.json
    configs:
      - source: users
        target: /etc/guaramq/users.json

configs:
  users:
    file: ./users.json   # see Users, permissions and TLS

volumes:
  guaramq-data:
```

Why each setting matters:

- **`ulimits.nofile`**: every client connection and every open segment consumes a file descriptor. The broker logs its effective limit at startup (`file descriptor limit nofile=1048576`) and warns if the limit is too low.
- **`stop_grace_period`**: gives the broker time to flush state and shut down cleanly on `SIGTERM`. Everything already confirmed is safely on disk, so an abrupt kill will not lose confirmed messages — it just makes startup recovery slower.
- **`GUARAMQ_USERS_FILE`**: without a users file, GuaraMQ starts in development mode with `guest`/`guest` and an unauthenticated admin port. See [Users, permissions and TLS](security.html).
- **No container `healthcheck`**: the image is minimal and includes neither a shell nor `curl`. Probe `GET /health` on port 8080 externally from your load balancer or monitoring stack.

To store data on a dedicated host disk, replace the named volume with a bind mount to your host directory (with `chown 65532:65532` applied as shown above).

## Kubernetes

Deploy GuaraMQ as a **StatefulSet** with a `volumeClaimTemplate`. Each pod receives its own dedicated PersistentVolumeClaim and reattaches to the same volume (with the same network identity) whenever it is rescheduled. Never use a Deployment with a shared volume for GuaraMQ.

```yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: guaramq
spec:
  serviceName: guaramq
  replicas: 1
  selector:
    matchLabels: { app: guaramq }
  template:
    metadata:
      labels: { app: guaramq }
    spec:
      terminationGracePeriodSeconds: 30
      securityContext:
        runAsNonRoot: true
        fsGroup: 65532          # grants the container user write access to the volume
      containers:
        - name: guaramq
          image: ghcr.io/victorcarlquist/guaramq:0.2.0
          ports:
            - { containerPort: 5672 }
            - { containerPort: 8080 }
          readinessProbe:
            httpGet: { path: /health, port: 8080 }
          volumeMounts:
            - { name: data, mountPath: /data }
  volumeClaimTemplates:
    - metadata: { name: data }
      spec:
        storageClassName: guaramq-xfs
        accessModes: ["ReadWriteOnce"]
        resources: { requests: { storage: 200Gi } }
```

A complete manifest — including the XFS `StorageClass`, the `vm.max_map_count` init container, and the credentials `Secret` — is available in [`deploy/kubernetes/guaramq-single-node.yaml`](https://github.com/VictorCarlquist/GuaraMQ/blob/main/deploy/kubernetes/guaramq-single-node.yaml).

Key points for Kubernetes deployments:

- **`fsGroup: 65532`**: tells Kubernetes to make the mounted volume writable by group 65532. Without it, the pod fails at startup with the same `Permission denied` error seen in the Docker bind-mount example.
- **`ReadWriteOnce`**: each volume must belong exclusively to one pod. Never mount the same volume in two pods simultaneously.
- **StorageClass**: the example uses XFS on AWS gp3 (`ebs.csi.aws.com`); adjust the provisioner for your cloud or cluster. Set `reclaimPolicy: Retain` so an accidental PVC deletion does not destroy the underlying disk.
- **Raft and Multi-Raft**: reuse the same StatefulSet pattern with `replicas: 3` (or `5`). Each node keeps its own copy of the data in its own PVC; if a node returns with an empty volume, it rejoins the cluster and [resyncs](membership.html) automatically from its peers.
- **Growing the disk**: when your `StorageClass` sets `allowVolumeExpansion: true`, increase the PVC's `storage` request — most CSI drivers expand the volume online without downtime.

## The disk

- **Use local or cloud block storage**: local SSD/NVMe or cloud block volumes (EBS, Persistent Disk, Azure Disk). Because every publisher confirm waits for an `fsync`, disk latency directly determines publish latency.
- **Prefer XFS**: XFS handles dynamic inodes and large append-only files well; `ext4` is also supported.
- **Avoid network filesystems (NFS, EFS, SMB)**: their `fsync` latency is high, and their locking and consistency semantics do not match what an append-only log requires.
- **One broker per data directory**: running two brokers against the same `--data-dir` will corrupt it, and nothing prevents you from misconfiguring it that way.
- **Keep headroom on disk**: once usage exceeds 85% (`--disk-circuit-breaker-pct`), publishes are refused until space is reclaimed. Alert early on `broker_disk_usage_pct` (see [Monitoring](monitoring.html)).
- **Set a container memory limit**: each queue keeps up to `--queue-resident-limit` pending pointers in RAM and pages any excess back from the log. When a container memory limit is set, GuaraMQ refuses publishes at 80% of that limit rather than letting the kernel OOM-kill the process (see [Memory](queues.html#memory)).

## Backups

Copying the data volume while the broker is running does not produce a consistent backup. Instead, use GuaraMQ's built-in [backup](backup.html) (incremental, with point-in-time restore) pointed at a separate directory or volume, or take a filesystem/volume snapshot only after stopping the broker cleanly.
