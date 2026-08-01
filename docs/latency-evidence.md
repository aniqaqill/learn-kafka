# Latency Evidence

Verified on 2026-08-02 using the Docker Compose stack on a local WSL2/Docker
Desktop host. These figures demonstrate a causal relationship in this lab; they
are not broker benchmarks or production capacity claims.

## Method

- Same Go application, event schema, synchronous publisher confirmation, retry
  policy, and broker containers in both cases.
- 60 orders submitted with HTTP concurrency 20.
- Every fulfillment handler performs 40 ms of simulated work.
- One unmeasured event completes after each worker restart, then stats reset.
  This excludes consumer startup/group-rebalance time from queueing latency.
- Baseline uses handler concurrency 1; optimized uses 3.
- Kafka topic has three partitions and preserves sequential work per partition.
- RabbitMQ prefetch and active handler limit both change from one to three.
- End-to-end time starts at event creation and stops after successful handling.

## Results

| Broker | Concurrency | HTTP accepted | Processing p95 | End-to-end p95 | End-to-end p50 |
|---|---:|---:|---:|---:|---:|
| Kafka | 1 | 60/60 | 40.86 ms | 2302.86 ms | 1251.63 ms |
| Kafka | 3 | 60/60 | 41.09 ms | 711.01 ms | 432.32 ms |
| RabbitMQ | 1 | 60/60 | 40.84 ms | 2355.00 ms | 1286.76 ms |
| RabbitMQ | 3 | 60/60 | 41.19 ms | 771.28 ms | 449.55 ms |

- Kafka p95 improvement: **69.12%**.
- RabbitMQ p95 improvement: **67.25%**.

Processing p95 stayed near the fixed 40 ms in every case. The improvement came
from reducing time waiting behind other events, not making the handler itself
faster. This is why API latency alone is insufficient: all 240 measured requests
were broker-accepted quickly even while the baseline queue drained for seconds.

## Reproduce

```bash
make up
make latency-kafka
make latency-rabbitmq
```

The scripts print the raw HTTP and worker percentile snapshots. Results vary with
CPU scheduling and Docker resources. For a statistically useful capacity study,
run repeated trials, preserve raw samples, include broker lag/queue depth and
resource saturation, and replace simulated work with the real downstream path.

## Measurement lesson found during verification

The initial Kafka trial began when the diagnostics HTTP endpoint was healthy but
before its consumer group had completed rejoining. That added roughly 43 seconds
of startup delay to both samples and hid the concurrency effect. The script now
requires one completed warm-up event before resetting stats. In an operational
service, expose separate liveness and broker-readiness signals for the same
reason.

