# Benchmarks

```bash
cargo build --release --bins --examples
.venv/bin/python bench/bench.py rust 15 48 32   # Rust generator: 48 connections x 32 in-flight confirms
.venv/bin/python bench/bench.py 15 24           # Pika: 24 synchronous producers (client-bound)
```

Each mode (single node, Raft with 1 group, Multi-Raft with 3 and 6 groups) runs on a fresh
deployment; after the load the harness checks that every confirmed message is ready in its queue.

| File | Content |
|---|---|
| `results-rust.json` | Pipelined confirms (current codec) |
| `results-rust-before-codec.json` | Same load before the compact payload codec |
| `results-24p.json` | 24 Pika producers (shows the client bottleneck) |

Interpretation: [`ARCHITECTURE.md` §11](../ARCHITECTURE.md#11-benchmarks).

## Queue memory

```bash
.venv/bin/python bench/queue_memory.py target/release/guaramq 100000 4
```

Memory per pending pointer, with no consumers (one aggregate per event, 4 queues = 400k pointers).
Release build, `fs_log`, RssAnon growth:

| Version | 1 queue | 4 queues |
|---|---|---|
| Before shared names (#39) | 1008 B | 760 B |
| Shared `Arc<str>` names | 570 B | 297 B |

The first column includes the per-event cost of the exchange itself (active segment index),
which the extra queues do not repeat.
