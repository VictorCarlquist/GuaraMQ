# Installation

GuaraMQ is a single binary written in Rust. No JVM, no Erlang, no external database (unless you want one).

## Build from source

You need a recent Rust toolchain ([rustup](https://rustup.rs) is the easiest way).

```bash
git clone https://github.com/VictorCarlquist/GuaraMQ.git
cd GuaraMQ
cargo build --release
./target/release/guaramq --data-dir ./data
```

That is it: a single node using the `fs_log` storage, listening on the default ports.

## Docker

```bash
docker run -d --name guaramq -p 5672:5672 -p 8080:8080 -v guaramq-data:/data ghcr.io/victorcarlquist/guaramq:latest
docker logs -f guaramq   # wait for "GuaraMQ v0.2.0 pronto"; Ctrl+C stops following, not the broker
```

`docker stop guaramq` stops it and `docker start guaramq` brings it back with the same data. Without `-d` the broker runs in the foreground of that terminal, which is fine too: just open another one for the [tutorial](tutorial.html).

The image keeps its data in `/data`, so mount a volume there if you want it to survive the container. A host directory needs `chown 65532:65532` first (the image does not run as root); the details, a production `compose.yaml` and the Kubernetes setup are in [Data directory and volumes](data.html). It is distroless (no shell), runs as a non-root user and is signed; pin a version in production. Tags and verification: [Releases and upgrades](releases.html).

To build it yourself: `docker build -t guaramq .`

!!! note "File descriptors"
    Every connection and every open segment uses a file descriptor. The broker raises its soft `RLIMIT_NOFILE` to the hard limit of the container and logs it at start (`file descriptor limit`). If it warns that the limit is low, raise it in the runtime: `docker run --ulimit nofile=1048576:1048576 ...`.

## Ports

| Port | What |
|---|---|
| 5672 | AMQP 0-9-1 and AMQP 1.0 (the broker detects the protocol) |
| 5671 | AMQPS, when TLS is on (see [Security](security.html)) |
| 8080 | Admin API, [web console](console.html), Prometheus `/metrics`, KEDA HTTP scaler |
| 9090 | KEDA External Scaler (gRPC); pass an empty `--grpc-addr` to turn it off |

## Every option

```bash
./target/release/guaramq --help
```

Every option also works as an environment variable: `--data-dir` becomes `GUARAMQ_DATA_DIR`, `--storage-backend` becomes `GUARAMQ_STORAGE_BACKEND`, and so on. Command line wins over the environment. The full list is in [Configuration](configuration.html).

## Check that it is alive

```bash
curl localhost:8080/health          # ok
open http://localhost:8080/ui       # the web console
```

!!! tip
    Without `--users-file` the broker runs in development mode: one user (`guest`/`guest`) with full access and an open admin port. Fine on your laptop, not in production. See [Users, permissions and TLS](security.html).

Next: [publish and consume your first events](tutorial.html).
