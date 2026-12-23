# Data directory and volumes

Everything GuaraMQ stores lives in one directory: `--data-dir`, which is `/data` in the image. Lose it and you lose the broker's data. So in a container, `/data` must be a volume.

## What is inside

```
/data
├── exchanges/<name>/segments/        the logs: every event, in order
├── exchanges/<name>/aggregate_idx/   index of aggregate versions
├── queues/                           queue state: pointers, acks, consumer group positions
├── kv/                               exchanges on the embedded_kv backend
├── cluster/                          topology (exchanges, queues, bindings) and epochs
├── raft/                             Raft state machine, and the Raft log in raft/wal (raft mode)
├── raft-wal/                         Raft log shared by every group (Multi-Raft)
└── groups/<n>/                       one of the above per Raft group (Multi-Raft)
```

Queues store pointers, not copies, so the size of the directory is basically the size of your exchange logs. Plan the disk from your publish rate × [retention](retention.html).

> in `postgres` mode the events live in PostgreSQL, so the broker pods need no volume.

## Docker, on your laptop

A named volume is the easy way:

```bash
docker run -d --name guaramq -p 5672:5672 -p 8080:8080 \
  -v guaramq-data:/data ghcr.io/victorcarlquist/guaramq:latest
```

Docker creates `guaramq-data` on the first run and keeps it when the container is removed. `docker rm guaramq` is safe; `docker volume rm guaramq-data` deletes the data.

### A host directory

If you want the files in a directory you choose (a dedicated disk, for example), mind the owner. The image runs as uid **65532**, not root, so a directory created by you is not writable and the broker stops at start:

```
ERROR guaramq: falha fatal: local_epoch.meta: Permission denied (os error 13)
```

Give the directory to that uid once:

```bash
sudo mkdir -p /srv/guaramq
sudo chown 65532:65532 /srv/guaramq
docker run -d -v /srv/guaramq:/data ... ghcr.io/victorcarlquist/guaramq:latest
```

Or run the container as the owner of the directory: `docker run --user "$(id -u):$(id -g)" -v "$PWD/data:/data" ...`.

## Docker in production

A `compose.yaml` for one node:

```yaml
services:
  guaramq:
    image: ghcr.io/victorcarlquist/guaramq:0.3.0   # a version, never :latest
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

What each line is for:

- **`ulimits.nofile`**: every connection and every open segment is a file descriptor. The broker logs its limit at start (`file descriptor limit nofile=1048576`) and warns when it is low.
- **`stop_grace_period`**: on `SIGTERM` the broker stops cleanly. Everything confirmed is already on disk, so a kill is safe too, just slower to recover.
- **`GUARAMQ_USERS_FILE`**: without it the broker runs in development mode, with `guest`/`guest` and an open admin port. See [Users, permissions and TLS](security.html).
- **No `healthcheck`**: the image has no shell and no `curl` to run one. Check `GET /health` on port 8080 from outside (your load balancer or monitoring).

To keep the data on a disk of your own, swap the named volume for the host directory from the previous section (with the `chown`).

## Kubernetes

Use a **StatefulSet** with a `volumeClaimTemplate`: each pod gets its own PersistentVolumeClaim, and keeps it (with its identity) when it is rescheduled. A Deployment with a shared volume is wrong for GuaraMQ.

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
        fsGroup: 65532          # makes the volume writable for the image's user
      containers:
        - name: guaramq
          image: ghcr.io/victorcarlquist/guaramq:0.3.0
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

The full example, with the XFS StorageClass, the `vm.max_map_count` init container and the credentials Secret, is [`deploy/kubernetes/guaramq-single-node.yaml`](https://github.com/VictorCarlquist/GuaraMQ/blob/main/deploy/kubernetes/guaramq-single-node.yaml).

What matters here:

- **`fsGroup: 65532`**: Kubernetes gives the volume to that group, so the broker can write to it. Without it, the pod fails with the same `Permission denied` as the Docker example.
- **`ReadWriteOnce`**: one pod per volume. Never mount the same volume in two pods.
- **The StorageClass**: in the example it is XFS on gp3 (`ebs.csi.aws.com`); change the provisioner to yours. Set `reclaimPolicy: Retain` on it if deleting the PVC by mistake must not delete the disk.
- **Raft and Multi-Raft**: the same template with `replicas: 3` (or 5). Each node keeps its own copy of the data in its own PVC; a node that comes back with an empty volume rejoins and [resyncs](membership.html) from the others.
- **Growing the disk**: if the StorageClass has `allowVolumeExpansion: true`, edit the PVC's `storage` request; most CSI drivers grow it online.

## The disk

- **Local block storage**: SSD or NVMe, or cloud block volumes (EBS, Persistent Disk, Azure Disk). Every confirm waits for an fsync, so disk latency is publish latency.
- **XFS** is the recommended filesystem (dynamic inodes, good with large append-only files); ext4 works too.
- **No network filesystems** (NFS, EFS, SMB): fsync on them is slow, and their locking and consistency are not what a log expects.
- **One broker per directory.** Two brokers on the same data directory corrupt it, and nothing stops you from doing it.
- **Leave room**: above 85% disk usage (`--disk-circuit-breaker-pct`) publishes are refused until there is space again. Alert on `broker_disk_usage_pct` (see [Monitoring](monitoring.html)).
- **Set a memory limit**: each queue keeps up to `--queue-resident-limit` pending pointers in RAM (the rest is read back from the log). With a container memory limit, publishes are refused at 80% of it instead of the broker being OOM-killed (see [Memory](queues.html#memory)).

## Backups

A copy of the volume taken while the broker runs is not a consistent backup. Use the broker's own [backup](backup.html) (incremental, with point-in-time restore) to a separate directory or volume, or snapshot the volume with the broker stopped.
