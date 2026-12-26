# Web console

Open `http://localhost:8080/ui` in your browser. The web console is embedded directly in the GuaraMQ binary, works identically in single-node and clustered deployments, and requires no separate installation.

![The overview page of the GuaraMQ console](assets/screens/overview.png){ .shot loading=lazy }

## Nothing is consumed

Every view in the console reads directly from the event log or takes a non-destructive snapshot of a queue. Inspecting a message never dequeues it and never marks it as redelivered — unlike RabbitMQ's "Get messages", which pops messages from the head of the queue and requeues them.

> And you can inspect any pending message in a queue, not just the oldest one ;)

## Overview

The Overview page summarizes broker health at a glance: top-level counters (ready and in-flight messages, active aggregates, quarantines, DLQ depth, and connected consumers), two 10-minute rolling charts (sampled every 5 seconds on the server), and a table of the busiest queues. The page refreshes automatically every 5 seconds; uncheck the toggle in the top-right corner to pause updates while investigating.

## Exchanges and the log browser

![The exchanges list](assets/screens/exchanges.png){ .shot loading=lazy }

The Exchanges view lists total events, publish rate, and integrity status for every exchange. Click any exchange to open its **log browser**:

![The log browser of the orders exchange](assets/screens/log-browser.png){ .shot loading=lazy }

- Browse from the newest events backward, jump to a specific offset, or seek to a date and time (via binary search over the log).
- Filter by aggregate ID to reconstruct an entity's complete history in version order.
- Search for text across payloads, headers, and message IDs within a selected window.
- Switch between partitions on partitioned exchanges.

Click any event to inspect its full payload, headers, and metadata in a side drawer with a shareable link:

![The event details drawer](assets/screens/event.png){ .shot loading=lazy }

## Queues and the inspector

![The queues list](assets/screens/queues.png){ .shot loading=lazy }

Click a queue to open the **queue inspector**. The first tab lists sub-queues grouped by aggregate, sorted deepest first so hot keys stand out immediately:

![Sub-queues per aggregate of the billing queue](assets/screens/queue-subqueues.png){ .shot loading=lazy }

The **Messages** tab lists pending events in the exact order they will be delivered per aggregate, showing each event's state (ready, in flight, parked behind a quarantine, or awaiting redelivery):

![Pending messages in delivery order](assets/screens/queue-messages.png){ .shot loading=lazy }

The **In flight** tab displays every active delivery along with its `x-lock-epoch`, the consumer currently holding it, how long ago it was dispatched, and when its delivery lock expires:

![In-flight deliveries](assets/screens/queue-inflight.png){ .shot loading=lazy }

The **DLQ** tab shows dead-lettered events, their failure reason, and a per-aggregate redrive button. In the screenshot below, you can see aggregate quarantine in action: once one event for an order fails, subsequent events for that same order wait in the DLQ with reason `preceding_event_dead_lettered`, preserving order while all other orders keep flowing uninterrupted (see [Dead letters and redrive](dead-letters.html)).

![The DLQ of the fraud-check queue](assets/screens/queue-dlq.png){ .shot loading=lazy }

Additional tabs show connected consumers (prefetch, in-flight count, and state), scheduled retries, and per-exchange backlog together with the age of the oldest pending event.

## Consumer groups

The Consumer groups page displays lag per partition, current partition ownership, and controls to reposition a group's offset or delete the group (see [Streams](streams.html)).

![The consumer groups page](assets/screens/consumer-groups.png){ .shot loading=lazy }

## Cluster

In single-node mode, PostgreSQL lease mode, and single-group [Raft](raft.html), the Cluster page shows the active mode, the node serving your request, the current leader, and its epoch (followers automatically forward admin requests to the leader). Under Raft, the epoch corresponds to the Raft term, and the members table lists voters, learners, and their advertised addresses.

In [Multi-Raft](multi-raft.html), the page breaks this down per Raft group, showing each group's leader, term, log and applied indexes, and replica set.

## Login

When `--users-file` is enabled, the console prompts for credentials. Users tagged `monitoring` get read-only access; users tagged `administrator` can also redrive dead letters, purge queues, and reposition consumer groups (see [Security](security.html)).

Everything shown in the console is powered by the same [Admin HTTP API](admin-api.html) available to your scripts and automation.
