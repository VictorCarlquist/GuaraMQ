# Architecture (interactive)

Explore the entire broker on a single interactive screen. Click any component to read what it does, press **Play a publish** to follow an event from publisher to consumer, and toggle **Raft cluster** to see where replication fits into the write path.

<div class="arch" id="arch"><noscript>This diagram requires JavaScript. The same flow is explained in <a href="exchanges.html">Exchanges are logs</a> and <a href="queues.html">Queues and aggregates</a>.</noscript></div>
<script src="assets/architecture.js"></script>

## The path of one event

1. The **publisher** sends an event tagged with its aggregate ID (`order-42`) and, optionally, the version it expects.
2. The **exchange actor** — the single writer for that log — checks the expected version and verifies whether the publish is a duplicate retry.
3. The event is appended to the **log**, sharing a single `fsync` per batch (group commit). In a Raft cluster, that `fsync` happens in the Raft log instead and waits for a quorum of nodes to persist the entry; each node flushes its local exchange log asynchronously during a periodic checkpoint.
4. Only after persistence succeeds does the publisher receive **confirmation**.
5. The **router** hands each matching queue a lightweight pointer — the event's offset in the log — without copying the payload.
6. Each **queue** delivers the head of the aggregate's sub-queue. The next event for `order-42` waits for an ack while other aggregates continue flowing in parallel. If a backlog grows large, excess pointers stay in the log and are paged back into memory as the queue drains.
7. The **consumer** receives the payload, read directly from the exchange log by offset.
8. Once the consumer finishes processing, the **ack** is persisted and the next event for that aggregate is unlocked.

## Where to go next

- [Exchanges are logs](exchanges.html) and [Queues and aggregates](queues.html) dive deep into each half of the broker's architecture.
- [Clustering overview](clustering.html) explains PostgreSQL lease mode, Raft, and Multi-Raft.
- The [architecture manifesto](https://github.com/VictorCarlquist/GuaraMQ/blob/main/ARCHITECTURE.md) covers the full design, trade-offs, and known limitations.
