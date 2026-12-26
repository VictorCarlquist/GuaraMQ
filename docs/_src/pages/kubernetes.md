# Kubernetes

The repository includes ready-to-adapt manifests in [`deploy/kubernetes`](https://github.com/VictorCarlquist/GuaraMQ/tree/main/deploy/kubernetes) covering single-node, PostgreSQL HA, consumer, and KEDA setups:

| File | Purpose |
|---|---|
| `guaramq-single-node.yaml` | Single broker backed by a persistent volume |
| `guaramq-postgres-ha.yaml` | N stateless brokers over PostgreSQL HA (lease mode) |
| `consumer-deployment.yaml` | Example consumer deployment |
| `keda-scaledobject.yaml` | Autoscaling consumers based on active aggregates |

Store credentials in a Kubernetes `Secret` (named `guaramq` in the example manifests) rather than hardcoding them in workload manifests.

## Things to get right

- **File descriptors**: Each exchange keeps segment files open. On startup, the broker raises its soft `RLIMIT_NOFILE` up to the container runtime's hard limit and logs the effective value (`file descriptor limit`). If the broker logs a warning, raise the hard limit in your container runtime configuration (`containerd` or `CRI-O`)—the container image is distroless and has no shell to run `ulimit`.
- **Image and permissions**: Always pin a specific release tag (such as `ghcr.io/victorcarlquist/guaramq:0.4.0`)—never `latest`. The container runs as UID `65532`, so set `fsGroup: 65532` in the pod `securityContext` to ensure the broker can write to its mounted volume (see [Releases and upgrades](releases.html)).
- **Graceful shutdown**: When sent `SIGTERM`, the broker stops cleanly. Because every acknowledged event is already persisted to disk, an abrupt kill is also safe—it simply takes longer to recover on the next start.
- **Exit code 75**: In cluster modes, a node that loses leadership in a way it cannot recover from, or that requires a resync, intentionally exits with code `75`. Keep `restartPolicy: Always` so Kubernetes restarts it automatically.
- **Probes**: Use `GET /health` on the admin port for liveness probes; it requires no authentication.
- **Autoscaling consumers**: Scale consumer replicas on active aggregates rather than raw message counts (see [Monitoring and autoscaling](monitoring.html)).

The container stores its data in `/data`. For stateful brokers, deploy a `StatefulSet` with a `volumeClaimTemplate` so each node keeps its stable identity and dedicated persistent volume, alongside `fsGroup: 65532` so the volume is writable (see [Data directory and volumes](data.html)).
