# Production Gaps and Safe Next Steps

This repository demonstrates messaging mechanics; it is not a deployable order
system. These gaps are explicit so the lab does not imply guarantees it does not
provide.

## Data and delivery

- The API has no database. In a real system, committing an order and publishing
  its event requires a transactional outbox (or an equivalent proven mechanism)
  to avoid the dual-write gap.
- Fulfillment deduplication is in process memory. A restart forgets it. Persist an
  idempotency key with the business side effect, ideally in one database
  transaction protected by a unique constraint.
- Kafka DLQ publication followed by offset commit is at-least-once; a crash
  between them may duplicate a DLQ record. Make replay idempotent.
- RabbitMQ classic-queue dead-letter transfer is not guaranteed safe in every
  clustered failure. Evaluate quorum queues and at-least-once dead-lettering.
- Retry happens in-process. Use retry topics/queues with delayed scheduling for
  long backoffs so poison events do not block useful work.

## Schema and evolution

- The HTTP/gRPC command is protobuf-defined, but the event payload uses JSON.
  Add JSON Schema, Protobuf, or Avro governance and compatibility checks before
  multiple teams independently evolve events.
- Consumers should tolerate additive fields and route unsupported schema
  versions to a diagnosable quarantine path.
- Keep events as facts (`OrderCreated`), not remote commands disguised as events.

## Infrastructure

- Both brokers are single-node with replication factor one. Production needs
  multi-node placement, failure-domain design, backups, restore tests, capacity
  limits, retention policies, and upgrade drills.
- Listeners are plaintext and the lab uses local default credentials. Add TLS,
  authentication, authorization/ACLs, network policy, and managed secrets.
- Add broker lag/queue-depth alerts, DLQ alerts, saturation metrics, and on-call
  runbooks. Application success counters alone cannot prove a healthy pipeline.
- Put real downstream dependencies into the latency/load test and establish an
  SLO. Simulated 40 ms work proves the concurrency relationship, not production
  capacity.

## Suggested implementation order

1. Add PostgreSQL with an orders table, outbox table, and atomic transaction.
2. Publish outbox rows and mark them sent idempotently.
3. Store fulfillment idempotency and outcome transactionally.
4. Add crash-point integration tests around publish, side effect, ack/commit,
   and DLQ handoff.
5. Add schema compatibility checks and a controlled DLQ replay CLI.
6. Move to replicated brokers and verify failover behavior under load.

