# Kubernetes

The repository has example manifests in [`deploy/kubernetes`](https://github.com/VictorCarlquist/GuaraMQ/tree/main/deploy/kubernetes):

| File | What |
|---|---|
| `guaramq-single-node.yaml` | One broker with a persistent volume |
| `guaramq-postgres-ha.yaml` | N stateless brokers over PostgreSQL HA (lease mode) |
| `consumer-deployment.yaml` | A consumer deployment |
| `keda-scaledobject.yaml` | Autoscaling consumers by active aggregates |

Credentials come from a Kubernetes `Secret` (named `guaramq` in the examples), never from the manifest itself.

## Things to get right

- **File descriptors**: each exchange keeps segment files open. The broker raises its soft `RLIMIT_NOFILE` to the hard limit of the container runtime and logs it at start (`file descriptor limit`); if it warns, raise the hard limit in the runtime (containerd/CRI-O config), since the image has no shell to run `ulimit`.
- **Image**: pin a version (`ghcr.io/victorcarlquist/guaramq:0.2.0`), never `latest`. It runs as uid 65532; set `fsGroup: 65532` so it can write to the volume (see [Releases and upgrades](releases.html)).
- **Graceful shutdown**: on `SIGTERM` the broker stops cleanly. Everything confirmed is already on disk, so a kill is safe too, just slower to recover.
- **Exit code 75**: in cluster modes a node that loses leadership in a way it cannot recover from, or that needs a resync, exits with 75 on purpose. Let Kubernetes restart it (`restartPolicy: Always`).
- **Probes**: `GET /health` on the admin port, no login needed.
- **Scale consumers on active aggregates**: see [Monitoring and autoscaling](monitoring.html).

The image keeps data in `/data`. Use a StatefulSet with a `volumeClaimTemplate` so each node keeps its identity and its volume, and `fsGroup: 65532` so the volume is writable: see [Data directory and volumes](data.html).
