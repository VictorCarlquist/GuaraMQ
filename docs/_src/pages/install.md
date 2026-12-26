# Installation

GuaraMQ ships as a single binary written in Rust. You don't need a JVM, an Erlang runtime, or an external database (unless you choose to run it backed by PostgreSQL).

## Build from source

You only need a recent Rust toolchain — installing it via [rustup](https://rustup.rs) is the easiest option.

```bash
git clone https://github.com/VictorCarlquist/GuaraMQ.git
cd GuaraMQ
cargo build --release
./target/release/guaramq --data-dir ./data
```

That starts a single-node broker using the default `fs_log` storage backend, listening on the standard ports.

## Docker

If you prefer not to compile from source, run the official container image directly:

```bash
docker run -d --name guaramq -p 5672:5672 -p 8080:8080 -v guaramq-data:/data ghcr.io/victorcarlquist/guaramq:latest
docker logs -f guaramq   # wait for "GuaraMQ v0.4.0 pronto"; Ctrl+C stops following logs, not the broker
```

Use `docker stop guaramq` to stop the broker and `docker start guaramq` to bring it back with the same data. If you omit `-d`, GuaraMQ runs in the foreground of your current terminal — just open a second terminal to run the [tutorial](tutorial.html).

The container stores all data under `/data`, so always mount a persistent volume there if you want your events to survive container restarts. If you bind-mount a directory from the host instead of a named Docker volume, change its ownership with `chown 65532:65532` first because the image runs as a non-root user. For host-directory details, a production-ready `compose.yaml`, and Kubernetes manifests, see [Data directory and volumes](data.html).

The image is distroless (it includes no shell), runs as non-root, and is cryptographically signed. Always pin a specific version tag in production — see [Releases and upgrades](releases.html) for available tags and image signature verification.

To build the image yourself locally, run: `docker build -t guaramq .`

!!! note "File descriptors"
    Every client connection and every open log segment consumes a file descriptor. On startup, GuaraMQ automatically raises its soft `RLIMIT_NOFILE` up to the container's hard limit and logs the resulting value (`file descriptor limit`). If it warns that the limit is low, raise it in your container runtime, for example: `docker run --ulimit nofile=1048576:1048576 ...`.

## Ports

| Port | Purpose |
|---|---|
| 5672 | AMQP 0-9-1 and AMQP 1.0 (the broker auto-detects the protocol) |
| 5671 | AMQPS when TLS is enabled (see [Security](security.html)) |
| 8080 | Admin HTTP API, [web console](console.html), Prometheus `/metrics`, and KEDA HTTP scaler |
| 9090 | KEDA External Scaler (gRPC); pass an empty `--grpc-addr` to disable it |

## Every option

To see all available command-line flags, run:

```bash
./target/release/guaramq --help
```

Every CLI flag can also be configured through an environment variable: `--data-dir` maps to `GUARAMQ_DATA_DIR`, `--storage-backend` maps to `GUARAMQ_STORAGE_BACKEND`, and so on. When both are set, command-line flags take precedence over environment variables. See [Configuration](configuration.html) for the full reference.

## Check that it is alive

Verify that the broker is healthy and open the web console:

```bash
curl localhost:8080/health          # returns "ok"
open http://localhost:8080/ui       # opens the web console
```

!!! tip
    When started without `--users-file`, GuaraMQ runs in development mode with a single user (`guest`/`guest`) that has full permissions and an unauthenticated admin port. That is convenient on your laptop, but never use it in production — see [Users, permissions and TLS](security.html).

Next: [publish and consume your first events](tutorial.html).
