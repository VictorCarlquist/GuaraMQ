<div class="hero"><img src="assets/logo-full.png" alt="GuaraMQ logo"><div>
<h1>GuaraMQ Documentation</h1>
<p class="lead">A message broker focused on Event Sourcing, compatible with <strong>Pika (AMQP 0-9-1)</strong> and <strong>AMQP 1.0</strong>.</p>
</div></div>

GuaraMQ is inspired by RabbitMQ and Kafka. Exchanges store every message as a log, and queues are pointers to the data stored in the exchange.

> yes, the data is not duplicated in every queue like a fanout ;)

It also manages aggregates for you: events of the same aggregate (an order, an account, a user) are delivered in order, one at a time, while different aggregates are processed in parallel by as many consumers as you want.

## Why GuaraMQ

- **Your RabbitMQ client already works.** Pika, any AMQP 0-9-1 client, and AMQP 1.0 clients connect on the same port.
- **Every exchange is a log.** Replay history into a new queue, browse old events, read the exchange as a stream like Kafka.
- **Ordering per aggregate, parallelism across aggregates.** No more "one consumer per queue so the order does not break".
- **Optimistic versioning built in.** Publish with `x-expected-version` and the broker refuses a stale write.
- **Exactly-once processing when you need it.** AMQP transactions make consume → process → publish atomic.
- **Runs alone or as a cluster.** A single binary on your laptop, or Raft / Multi-Raft with 3 to 5 nodes.

## Where to start

<div class="cards">
<a class="card" href="install.html"><strong>Installation</strong><span>Build it, run it, open the ports.</span></a>
<a class="card" href="tutorial.html"><strong>Tutorial</strong><span>Publish and consume your first events with Python.</span></a>
<a class="card" href="exchanges.html"><strong>Concepts</strong><span>Exchanges as logs, queues as pointers, aggregates.</span></a>
<a class="card" href="streams.html"><strong>Streams</strong><span>Consumer groups with offsets kept by the server.</span></a>
<a class="card" href="clustering.html"><strong>Clustering</strong><span>PostgreSQL lease, Raft and Multi-Raft.</span></a>
<a class="card" href="arguments.html"><strong>Reference</strong><span>Every argument, header and endpoint.</span></a>
</div>

## The 30-second version

<div class="arch" id="flow30"><noscript>This animation needs JavaScript. In short: the exchange writes each event once to its log, queues keep only offsets grouped by aggregate, and consumers scale with the number of active aggregates.</noscript></div>
<script src="assets/flow.js"></script>

The publisher sends the event to the exchange, which writes it to the log (with fsync) and only then confirms. Queues store only the event's offset in the log; at delivery time, the event is read straight from the file. That is why a message routed to 10 queues takes up space only once.

Ports: **5672** AMQP, **8080** admin, web console, KEDA and Prometheus, **9090** KEDA External Scaler (gRPC).
