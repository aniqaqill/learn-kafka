# Event-Driven Go Learning Lab

A runnable order-processing lab that teaches the same event-driven workflow with
Apache Kafka and RabbitMQ. An HTTP or gRPC API accepts an order, publishes an
`order.created.v1` fact, and independent fulfillment and audit subscribers react
to it. Poison events retry twice and then move to an inspectable dead-letter
destination.

The repository intentionally stays small: one Go binary, one event schema, two
broker adapters, Docker Compose, Prometheus, and Grafana.

## What you can see working

```mermaid
flowchart LR
    C[HTTP or gRPC client] --> API[Order API]
    API -->|order.created.v1| B{Kafka topic or<br/>RabbitMQ topic exchange}
    B -->|group / queue 1| F[Fulfillment worker]
    B -->|group / queue 2| A[Audit worker]
    F -->|after bounded retries| D[Kafka DLQ topic or<br/>RabbitMQ dead-letter queue]
    API -. metrics .-> P[Prometheus]
    F -. metrics .-> P
    A -. metrics .-> P
    P --> G[Grafana dashboard]
```

- Pub-sub: fulfillment and audit each receive a copy of every event.
- Competing consumers: instances in one Kafka group or RabbitMQ queue share work.
- At-least-once handling: acknowledge/commit only after success or confirmed DLQ handoff.
- Ordering: Kafka processes partitions concurrently but records within a partition sequentially.
- Reliability: Kafka publishes with all in-sync-replica acknowledgements; RabbitMQ uses persistent messages and publisher confirms.
- Failure handling: `transient` succeeds on retry; `permanent` reaches the DLQ.
- Evidence: a repeatable lab measures end-to-end p95 with worker concurrency 1 and 3.

## Start the whole lab

Requirements: Docker with Compose, Go 1.25+, `curl`, and `jq`.

```bash
make up
make demo
make logs
```

Open:

- Grafana dashboard: <http://localhost:13000/d/eventlab>
- Prometheus: <http://localhost:19090>
- RabbitMQ management: <http://localhost:15672> (`guest` / `guest`, local lab only)

The APIs are intentionally side by side:

| Broker | HTTP | gRPC | Fulfillment stats |
|---|---:|---:|---:|
| Kafka | `localhost:8081` | `localhost:18091` | `localhost:9101/debug/stats` |
| RabbitMQ | `localhost:8082` | `localhost:18092` | `localhost:9201/debug/stats` |

Send one successful HTTP event:

```bash
curl --fail-with-body -H 'Content-Type: application/json' \
  -d '{"customer_id":"customer-7","sku":"SKU-42","quantity":2,"amount_cents":4999,"failure_mode":"none","processing_delay_ms":40}' \
  http://localhost:8081/v1/orders
```

Use the gRPC API without server reflection (`buf` is also used for schema linting):

```bash
buf curl --schema . --protocol grpc --http2-prior-knowledge \
  --data '{"customerId":"customer-7","sku":"SKU-42","quantity":2,"amountCents":"4999"}' \
  http://localhost:18092/orders.v1.OrderService/CreateOrder
```

## Make failure visible

`make demo` sends these modes to both brokers:

- `none`: succeeds immediately.
- `transient`: fails once, retries, then succeeds.
- `permanent`: exhausts three total attempts and is dead-lettered.

Inspect the destinations:

```bash
make kafka-dlq       # Ctrl-C after reading the Kafka DLQ
make rabbit-queues   # orders.fulfillment.dlq should have a ready message
```

RabbitMQ's management UI can inspect and manually republish the queued message.
Kafka keeps DLQ records according to topic retention, so replay should be a
separate, audited tool that validates or fixes the payload before republishing.

## Measure a real latency improvement

The lab keeps the reliability boundary identical and changes only worker
concurrency. Kafka preserves order inside each of its three partitions; RabbitMQ
raises prefetch and active handlers from one to three.

```bash
make latency-kafka
make latency-rabbitmq
```

Each command recreates only the fulfillment worker, completes an unmeasured
warm-up event after the consumer joins, sends 60 orders with 40 ms of simulated
work, waits for completion, and prints baseline/optimized p50,
p95, p99, and the measured p95 improvement. Your machine's output is the
evidence; do not treat numbers from another machine as a capacity promise.

See [docs/latency-evidence.md](docs/latency-evidence.md) for the verified sample
from this repository's implementation and the measurement caveats.

## Kafka or RabbitMQ?

| Need | Kafka | RabbitMQ |
|---|---|---|
| Replay or add a new subscriber later | Natural: retained partition log | Not natural: an acknowledged queue message is removed |
| Per-entity ordering with horizontal scale | Key by entity; order within a partition | Requires careful queue/routing design |
| Work queue with flexible routing | Possible through consumer groups | Natural through exchanges, bindings, and queues |
| Very large event streams | Core design goal | Prefer RabbitMQ Streams when classic queues are the bottleneck |
| Broker-managed DLQ | Application convention: publish to a DLQ topic | Native dead-letter exchanges/queues |
| Simple request/task distribution | More operational machinery | Usually the simpler fit |

Neither broker removes the need for idempotent consumers. A process can perform
a side effect and crash before acknowledging, so redelivery is a normal
at-least-once outcome.

## Learning path

Work through [docs/learning-path.md](docs/learning-path.md) from the basic API and
worker to pub-sub, retries, DLQs, scaling, and observability. The implementation
choices and primary sources are recorded in
[docs/research.md](docs/research.md). The deliberately missing production pieces
are listed in [docs/production-gaps.md](docs/production-gaps.md).

## Development

```bash
make generate   # requires buf, protoc-gen-go, and protoc-gen-go-grpc
make test
make check
make down
```

Generated protobuf files are checked in, so running the lab does not require the
generators. CI verifies protobuf linting, Go tests/vet, and Compose syntax.

## Local-only security note

The Compose stack uses plaintext listeners and RabbitMQ's default local
credentials to reduce learning setup. Do not expose these ports to an untrusted
network. Production needs TLS, authentication/ACLs, secret management,
multi-node brokers, backups, quotas, and broker-specific capacity planning.

## License

MIT. See [LICENSE](LICENSE).
