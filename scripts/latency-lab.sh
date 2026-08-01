#!/usr/bin/env sh
set -eu

broker="${1:-kafka}"
requests="${REQUESTS:-60}"
case "$broker" in
  kafka)
    service=fulfillment-kafka
    variable=KAFKA_FULFILLMENT_CONCURRENCY
    api_port=8081
    metrics_port=9101
    ;;
  rabbitmq)
    service=fulfillment-rabbitmq
    variable=RABBIT_FULFILLMENT_CONCURRENCY
    api_port=8082
    metrics_port=9201
    ;;
  *)
    echo "usage: $0 kafka|rabbitmq" >&2
    exit 2
    ;;
esac

wait_for_health() {
  attempts=0
  until curl --fail --silent "http://localhost:${metrics_port}/healthz" >/dev/null; do
    attempts=$((attempts + 1))
    if [ "$attempts" -ge 60 ]; then
      echo "worker did not become healthy" >&2
      exit 1
    fi
    sleep 1
  done
}

wait_for_count() {
  expected="$1"
  attempts=0
  while :; do
    count="$(curl --fail --silent "http://localhost:${metrics_port}/debug/stats" | jq -r '.end_to_end.count')"
    if [ "$count" -ge "$expected" ]; then
      return
    fi
    attempts=$((attempts + 1))
    if [ "$attempts" -ge 120 ]; then
      echo "timed out after processing ${count}/${expected} events" >&2
      exit 1
    fi
    sleep 1
  done
}

run_case() {
  concurrency="$1"
  if [ "$variable" = KAFKA_FULFILLMENT_CONCURRENCY ]; then
    KAFKA_FULFILLMENT_CONCURRENCY="$concurrency" docker compose up -d --no-deps --force-recreate "$service" >&2
  else
    RABBIT_FULFILLMENT_CONCURRENCY="$concurrency" docker compose up -d --no-deps --force-recreate "$service" >&2
  fi
  wait_for_health
  # HTTP health proves the process is serving, not that a broker group/consumer
  # has completed its join. Complete one event before measuring so startup and
  # rebalance time cannot masquerade as queueing latency.
  curl --fail --silent -X POST "http://localhost:${metrics_port}/debug/reset" >/dev/null
  go run ./cmd/loadgen \
    -url "http://localhost:${api_port}/v1/orders" \
    -requests 1 -concurrency 1 -processing-delay-ms 1 >&2
  wait_for_count 1
  curl --fail --silent -X POST "http://localhost:${metrics_port}/debug/reset" >/dev/null
  go run ./cmd/loadgen \
    -url "http://localhost:${api_port}/v1/orders" \
    -requests "$requests" -concurrency 20 -processing-delay-ms 40 >&2
  wait_for_count "$requests"
  curl --fail --silent "http://localhost:${metrics_port}/debug/stats"
}

echo "Baseline: ${broker}, concurrency=1"
baseline="$(run_case 1)"
echo "$baseline" | jq .

echo "Optimized: ${broker}, concurrency=3"
optimized="$(run_case 3)"
echo "$optimized" | jq .

baseline_p95="$(echo "$baseline" | jq -r '.end_to_end.p95_ms')"
optimized_p95="$(echo "$optimized" | jq -r '.end_to_end.p95_ms')"
jq -n --arg broker "$broker" --argjson before "$baseline_p95" --argjson after "$optimized_p95" \
  '{broker: $broker, baseline_p95_ms: $before, optimized_p95_ms: $after, improvement_percent: (if $before > 0 then ((($before - $after) / $before) * 100) else 0 end)}'
