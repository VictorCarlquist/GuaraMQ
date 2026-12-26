# Partitions

By default, every exchange is backed by a single log with a single writer. That design keeps aggregate versions contiguous and ordering straightforward, and group commit makes a single writer very fast—but eventually, one log becomes a throughput bottleneck. Partitions solve this by splitting an exchange across multiple parallel logs.

```python
ch.exchange_declare("orders", "direct", durable=True, arguments={"x-partitions": 8})
```

With this declaration, `orders` becomes a logical exchange backed by 8 physical logs (`orders~p0` through `orders~p7`), each with its own independent writer. Your application code only ever interacts with `orders`—you publish to it, bind queues to it, and consume from those queues without changing anything else.

## How events are split

GuaraMQ routes each event to a partition using a stable hash of its `x-aggregate-id`. Because every event for a given aggregate always lands on the same partition, per-aggregate ordering and optimistic version control behave identically to an unpartitioned exchange.

Events without an `x-aggregate-id` are distributed by hashing their message ID, or spread round-robin when no message ID is present.

## What changes

- **Per-partition offsets:** `x-global-offset` represents the event's position within its partition's log, rather than across the entire exchange.
- **Parallel stream consumption:** [Stream consumer groups](streams.html) distribute partitions among their members, just like Kafka.
- **Observability:** The [web console](console.html) displays metrics and log state for each partition individually.

## Rules

- `x-partitions` is set at declaration time (between 1 and 256) and cannot be changed afterward.
- Physical partition names (such as `orders~p3`) are internal: attempting to delete, configure, or bind them directly is rejected. Always target the logical exchange name.
- Retention, compression, and storage settings apply uniformly to every partition.

!!! tip
    Partitions scale write throughput within a single node or a single Raft group. To spread work across multiple nodes, see [Multi-Raft](multi-raft.html).

Next: [retention](retention.html).
