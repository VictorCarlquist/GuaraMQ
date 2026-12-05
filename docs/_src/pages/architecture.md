# Architecture (interactive)

The whole broker on one screen. Click any box to read about it, press **Play** to follow one event from the publisher to the consumers, and switch to **Raft cluster** to see where replication fits.

<div class="arch" id="arch"><noscript>This diagram needs JavaScript. The same path is described in <a href="exchanges.html">Exchanges are logs</a> and <a href="queues.html">Queues and aggregates</a>.</noscript></div>
<script src="assets/architecture.js"></script>

## The path of one event

1. The **publisher** sends the event with its aggregate (`order-42`) and, if it wants, the version it expects.
2. The **exchange actor**, the only writer of that log, checks the version and whether this is a retry.
3. The event is appended to the **log**, with one `fsync` per batch. In a Raft cluster that `fsync` happens in the Raft log instead, and a quorum of nodes must have the entry; each node syncs its own log later, in a checkpoint.
4. Only now the publisher gets its **confirm**.
5. The **router** gives each matching queue a pointer, the event's offset. No copies.
6. Each **queue** delivers the head of the aggregate's sub-queue. The next event of `order-42` waits; other aggregates keep flowing. A long backlog stays in the log and is read back as the queue drains.
7. The **consumer** gets the payload, read from the log by offset.
8. The **ack** is persisted and the next event of the aggregate is unlocked.

## Where to go next

- [Exchanges are logs](exchanges.html) and [Queues and aggregates](queues.html) explain each half in detail.
- [Clustering overview](clustering.html) covers PostgreSQL lease, Raft and Multi-Raft.
- The [architecture manifesto](https://github.com/VictorCarlquist/GuaraMQ/blob/main/ARCHITECTURE.md) has the full design, trade-offs and known limitations.
