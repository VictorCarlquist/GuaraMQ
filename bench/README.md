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
