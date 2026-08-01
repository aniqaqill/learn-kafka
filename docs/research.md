# Message-Queue Research and Design Rationale

Research date: 2026-08-02. Implementation details were checked against current
primary documentation and maintained client repositories. Local books were used
for conceptual cross-checking, not as the source for current API syntax.

## Findings that shaped the lab

### Kafka is a retained, partitioned event log

Kafka topics can have multiple producers and subscribers, retain events after
consumption, and guarantee order only within a topic partition. Keys keep related
events on the same partition. Consumer groups generalize queue and pub-sub
behavior: one member per group processes a partition, while separate groups each
receive the event stream. Sources: [Apache Kafka introduction](https://kafka.apache.org/documentation/),
[Kafka design](https://kafka.apache.org/41/design/design/).

Consequences here:

- `order_id` is the record key, preserving per-order order.
- fulfillment and audit have different group IDs.
- the topic has three partitions, and processing is sequential per partition but
  concurrent across partitions.
- source offsets are committed only after handling or confirmed DLQ publication.

Kafka's producer supports idempotence, and transactional APIs can provide
exactly-once semantics for Kafka-to-Kafka flows. That does not make an arbitrary
database, email, or payment side effect exactly once. Consumers still need an
idempotency strategy. The maintained Go client documents producing, consuming,
transactions, hooks, and the rebalance safety contract used here:
[franz-go](https://github.com/twmb/franz-go).

### RabbitMQ separates routing, queues, and delivery confirmation

RabbitMQ exchanges route messages to queues. Consumer acknowledgements and
publisher confirms solve different halves of reliable transfer. Manual
acknowledgement with bounded prefetch prevents unbounded in-flight deliveries;
reject/nack with `requeue=false` can route a message through a configured
dead-letter exchange. Sources: [acknowledgements and confirms](https://www.rabbitmq.com/docs/confirms),
[dead-letter exchanges](https://www.rabbitmq.com/docs/dlx),
[reliability guide](https://www.rabbitmq.com/docs/reliability).

Consequences here:

- the API waits for a publisher confirm before returning `202`;
- messages are persistent and queues/exchanges durable;
- each logical subscriber owns a separate queue bound to the topic exchange;
- prefetch equals handler concurrency;
- exhausted deliveries are rejected without requeue and routed by the DLX.

RabbitMQ warns that immediate requeue loops consume CPU and network. Its docs
also explain that classic-queue dead-letter republishing is not internally
confirmed by default; quorum queues can provide at-least-once dead-lettering.
This single-node learning stack uses classic queues, so the limitation is called
out rather than hidden. The API usage was checked against the core-team Go
client: [rabbitmq/amqp091-go](https://github.com/rabbitmq/amqp091-go).

### DLQ means diagnosable failure, not automatic recovery

A poison message can otherwise fail, be redelivered, and repeatedly kill or
occupy workers. A bounded retry plus a DLQ stops that loop and preserves evidence
for diagnosis. Useful DLQ metadata includes the original event, consumer,
attempts, error, correlation/event IDs, and failure time. Alert on DLQ growth;
replay only after correcting code or data.

Local cross-check: Sam Newman's *Building Microservices, 2nd ed.*, sections
"Pattern: Event-Driven Communication" and "Message Brokers", describes the
real-world "message hospital" response to an unbounded poison-message retry and
recommends monitoring and correlation IDs. Martin Kleppmann's *Designing
Data-Intensive Applications* reinforces idempotence, redelivery, broker buffering,
and the limits of distributed exactly-once claims. The local Kafka primer covers
partition assignment, consumer groups, rebalance, and manual offset commits.

### Measure the queue, not just the HTTP endpoint

API publish latency answers "how long until the broker accepted responsibility?"
End-to-end latency answers "how long until a subscriber completed work?" Under
burst load, concurrency primarily reduces queueing delay. The lab records both
histograms and includes a deterministic service-time experiment.

Prometheus officially supports Docker deployment and scrape-based metrics:
[installation](https://prometheus.io/docs/prometheus/latest/installation/).
Grafana's official image and provisioning are used for a ready-to-view dashboard:
[Grafana Docker documentation](https://grafana.com/docs/grafana/latest/setup-grafana/installation/docker/).

### Container choices follow upstream images

Apache publishes an official Kafka Docker image and a KRaft single-node Compose
example. This lab adapts its separate internal/host listener configuration:
[Kafka Docker guide](https://kafka.apache.org/41/getting-started/docker/),
[upstream Compose example](https://github.com/apache/kafka/blob/trunk/docker/examples/docker-compose-files/single-node/plaintext/docker-compose.yml).
RabbitMQ uses its official management image:
[RabbitMQ official image](https://hub.docker.com/_/rabbitmq).

## GitHub implementations inspected

- [twmb/franz-go](https://github.com/twmb/franz-go): maintained Go Kafka client,
  examples, manual commit/rebalance safety, metrics hooks, transactions.
- [rabbitmq/amqp091-go](https://github.com/rabbitmq/amqp091-go): core-team Go
  AMQP client and publisher-confirm APIs.
- [rabbitmq/rabbitmq-tutorials](https://github.com/rabbitmq/rabbitmq-tutorials):
  executable work-queue and pub-sub examples across languages.
- [open-telemetry/opentelemetry-demo](https://github.com/open-telemetry/opentelemetry-demo):
  a deliberately larger real-world reference for event flow and observability;
  this lab avoids copying its production-demo complexity.

## Why this is intentionally not a framework

The broker interface contains only `Publish`, `Run`, and `Close`. Reliability
behavior remains visible inside each adapter, where Kafka offsets/partitions and
RabbitMQ acknowledgements/prefetch actually matter. Hiding those differences
behind a feature-heavy abstraction would make the code shorter to call but worse
for learning.

