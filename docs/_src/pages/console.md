# Web console

Open `http://localhost:8080/ui`. The console is embedded in the binary, works in every mode (single node and clusters), and needs nothing else installed.

![The overview page of the GuaraMQ console](assets/screens/overview.png){ .shot loading=lazy }

## Nothing is consumed

Every view reads the log or takes a snapshot of a queue. Looking at a message never takes it from the queue and never marks it as redelivered. (In RabbitMQ, "Get messages" takes the message from the head of the queue and puts it back.)

> and you can inspect any message of the queue, not just the oldest one ;)

## Overview

Totals at the top (messages ready and in flight, active aggregates, quarantines, DLQ, consumers), two charts of the last 10 minutes (one sample every 5 s, collected by the server), and the busiest queues. Everything refreshes every 5 seconds; untick the box at the top right to freeze it.

## Exchanges and the log browser

![The exchanges list](assets/screens/exchanges.png){ .shot loading=lazy }

The list shows events, publish rate and integrity of each exchange. Click one to open the **log browser**:

![The log browser of the orders exchange](assets/screens/log-browser.png){ .shot loading=lazy }

- Browse newest first, from an offset, or from a date and time (binary search over the log).
- Filter by aggregate to rebuild its history in version order.
- Search text in payloads, headers and ids, inside a window you choose.
- Pick the partition, for partitioned exchanges.

Click an event to see everything about it, with a link you can share:

![The event details drawer](assets/screens/event.png){ .shot loading=lazy }

## Queues and the inspector

![The queues list](assets/screens/queues.png){ .shot loading=lazy }

Click a queue to open the **inspector**. The first tab shows the sub-queues per aggregate, deepest first: the hot keys.

![Sub-queues per aggregate of the billing queue](assets/screens/queue-subqueues.png){ .shot loading=lazy }

**Messages** lists the pending events in the exact order they will be delivered, per aggregate, with their state (ready, in flight, parked behind a quarantine, redelivery):

![Pending messages in delivery order](assets/screens/queue-messages.png){ .shot loading=lazy }

**In flight** shows each delivery with its `x-lock-epoch`, the consumer holding it, how long ago it was sent and when its lock expires:

![In-flight deliveries](assets/screens/queue-inflight.png){ .shot loading=lazy }

**DLQ** shows the dead letters with their reason and a redrive button per aggregate. Here you can see a quarantine at work: after one event of an order failed, the following events of that order wait in the DLQ as `preceding_event_dead_lettered`, in order, while every other order keeps flowing (see [Dead letters and redrive](dead-letters.html)).

![The DLQ of the fraud-check queue](assets/screens/queue-dlq.png){ .shot loading=lazy }

The other tabs show the consumers (prefetch, in flight, state), retries, and the backlog per exchange with the age of the oldest pending event.

## Consumer groups

Lag per partition, who owns each partition, and buttons to move a group's position or delete it (see [Streams](streams.html)).

![The consumer groups page](assets/screens/consumer-groups.png){ .shot loading=lazy }

## Cluster

On a single node, with a PostgreSQL lease or in [Raft](raft.html), the page shows the mode, the node serving the request, the leader and its epoch. Followers forward admin requests to the leader. In Raft the epoch is the term, and the members table shows voters, learners and their addresses.

In [Multi-Raft](multi-raft.html), the page shows each group's leader, term, log and applied indexes, and replicas.

## Login

With `--users-file`, the console asks for a login. `monitoring` users can look; `administrator` users can also redrive, purge and move consumer groups (see [Security](security.html)).

The data comes from the same [Admin HTTP API](admin-api.html) you can use from scripts.
