# Basic-to-Advanced Learning Path

This path is ordered so every step adds one concept to a system you have already
seen working. Keep `make logs` open in a second terminal and use Grafana beside
it; asynchronous systems become much easier to understand when you watch both
events and measurements.

## 1. One API, one broker, one worker

Start the stack, post one normal order to Kafka, and find these three log entries:

1. HTTP returns `202 Accepted` only after Kafka confirms the publish.
2. The fulfillment worker logs `order fulfilled`.
3. The audit worker logs `audit recorded order event`.

Repeat against port `8082`. The business code is unchanged; only the broker
adapter differs. Read `internal/app/orders.go`, then each adapter's `Publish`.

Question to answer: why is `202` more honest than `200` here? The work is
accepted, not completed.

## 2. Compare HTTP and gRPC at the boundary

Send the same command through both transports. HTTP uses JSON for approachability;
gRPC uses the schema in `api/orders/v1/orders.proto`. Both call the same
application service and create the same versioned event envelope.

Question to answer: what should be a command field, and what belongs in event
metadata such as `event_id`, `occurred_at`, and `correlation_id`?

## 3. See pub-sub versus competing consumers

The API does not know about fulfillment or audit.

- Kafka broadcasts by using two consumer groups on one topic. Within a group,
  partitions are assigned among consumer instances.
- RabbitMQ broadcasts through one topic exchange bound to two durable queues.
  Within a queue, consumer instances compete for deliveries.

Run `make kafka-topics` and `make rabbit-queues`. Then inspect `compose.yaml` to
map every logical subscriber to its group or queue.

Question to answer: if you accidentally give audit the fulfillment group/queue,
why will only one of them see each event?

## 4. Retry a transient failure

Publish an order with `"failure_mode":"transient"`. The fulfillment handler
fails once, waits 50 ms, then succeeds. Audit remains independent and succeeds
immediately. Grafana's retry counter increments.

The short in-process retry is deliberate for the lab. Long backoffs should use
scheduled retry topics/queues so one poison message does not hold a Kafka
partition or consume a RabbitMQ worker slot.

Question to answer: which errors are truly transient, and which will never be
fixed by retrying the same payload?

## 5. Follow a poison event into the DLQ

Publish `"failure_mode":"permanent"` or run `make demo`.

- Kafka wraps the original payload with error, consumer, attempt count, and
  timestamp, confirms it in `orders.created.v1.dlq`, then commits the source
  offset.
- RabbitMQ rejects without requeue; the broker's dead-letter exchange routes the
  original message to `orders.fulfillment.dlq` and adds death metadata.

The order is not silently lost and does not crash workers forever. But a DLQ is
not success: alert on its growth, inspect the cause, fix or quarantine data, and
replay deliberately.

Question to answer: what validation must a replay tool perform to avoid putting
the same poison event back into an infinite loop?

## 6. Prove scaling changes queueing latency

Run `make latency-kafka`, then `make latency-rabbitmq`. Each lab sends a burst
whose service time is known, first with one active handler and then three.

- Kafka processes separate partitions concurrently while preserving order inside
  each partition. More workers than partitions would sit idle.
- RabbitMQ uses prefetch to bound unacknowledged work and a matching number of
  concurrent handlers. Excessive prefetch can increase memory and unfairness.

Compare end-to-end p95, not only API latency. A fast `202` can hide a growing
queue, while end-to-end latency includes that queueing delay.

Question to answer: when does adding concurrency stop helping—CPU, downstream
limits, partitions, broker capacity, or contention?

## 7. Read the observability story

The Grafana dashboard separates:

- ingress: publish rate and confirmed publish latency;
- processing: success/dead-letter outcomes and handler duration;
- user-impact proxy: event creation-to-completion latency;
- failure pressure: retry and DLQ totals.

Prometheus also scrapes RabbitMQ's broker plugin. Use the RabbitMQ UI to connect
queue depth and consumers to the application metrics.

Question to answer: what alert would detect a stopped worker before a user reports
missing fulfillment?

## 8. Design the production evolution

Read `docs/production-gaps.md`. The next meaningful exercise is not another
framework: add a database-backed idempotency record and transactional outbox,
then test a crash between the side effect and broker acknowledgement.

