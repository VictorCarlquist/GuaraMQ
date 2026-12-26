<div class="hero"><img src="assets/logo-full.png" alt="GuaraMQ logo"><div>
<h1>GuaraMQ Documentation</h1>
<p class="lead">An Event Sourcing–focused message broker compatible with <strong>Pika (AMQP 0-9-1)</strong> and <strong>AMQP 1.0</strong>.</p>
</div></div>

GuaraMQ brings together the familiar messaging model of RabbitMQ and the durable, log-based storage of Kafka. Every exchange stores its events in an append-only log, while queues simply hold lightweight pointers (offsets) into that log.

> Routing an event to ten queues never duplicates the payload ten times on disk.

It also manages **aggregates** automatically: events belonging to the same aggregate (such as an order, an account, or a user) are delivered strictly in order, one at a time, while events from different aggregates run in parallel across as many consumers as you want.

## Why GuaraMQ

- **Your existing RabbitMQ client already works.** Pika, standard AMQP 0-9-1 clients, and AMQP 1.0 clients all connect on the same port.
- **Every exchange is a durable log.** Replay history into a brand-new queue, inspect past events, or read an exchange directly as a Kafka-style stream.
- **Strict order per aggregate, full parallelism across aggregates.** No more sacrificing throughput by limiting yourself to a single consumer per queue just to keep events in order.
- **Built-in optimistic concurrency.** Publish with `x-expected-version` and the broker rejects stale writes before they enter the log.
- **Exactly-once workflows when you need them.** AMQP transactions make a consume → process → publish pipeline atomic.
- **Starts small, scales to a cluster.** Run a single binary on your laptop during development, or deploy a 3- to 5-node Raft / Multi-Raft cluster in production.

## Where to start

<div class="cards">
<a class="card" href="install.html"><strong>Installation</strong><span>Build from source, run with Docker, and check the default ports.</span></a>
<a class="card" href="tutorial.html"><strong>Tutorial</strong><span>Publish and consume your first events in Python.</span></a>
<a class="card" href="exchanges.html"><strong>Concepts</strong><span>Learn how exchanges work as logs and queues as aggregate-aware pointers.</span></a>
<a class="card" href="streams.html"><strong>Streams</strong><span>Read exchanges with server-tracked consumer groups.</span></a>
<a class="card" href="clustering.html"><strong>Clustering</strong><span>High availability with PostgreSQL leases, Raft, and Multi-Raft.</span></a>
<a class="card" href="arguments.html"><strong>Reference</strong><span>Complete reference for AMQP arguments, headers, and HTTP endpoints.</span></a>
</div>

## The 30-second version

<div class="arch" id="flow30"><noscript>This animation requires JavaScript. In short: the exchange writes each event once to its log, queues store only offsets grouped by aggregate, and consumers scale up and down with the number of active aggregates.</noscript></div>
<script src="assets/flow.js"></script>

When a publisher sends an event, the exchange writes it to its log, flushes it to disk with `fsync`, and only then confirms the publish. Queues store just the event's offset rather than a copy of the payload; at delivery time, GuaraMQ reads the event directly from the log file. That is why routing an event to ten queues still takes up space only once.

**Default ports:** **5672** for AMQP (0-9-1 and 1.0), **8080** for the Admin API, web console, KEDA HTTP scaler, and Prometheus metrics, and **9090** for the KEDA External Scaler (gRPC).
