#!/usr/bin/env sh
set -eu

post_order() {
  port="$1"
  mode="$2"
  curl --fail-with-body --silent --show-error \
    -H 'Content-Type: application/json' \
    -d "{\"customer_id\":\"demo-customer\",\"sku\":\"SKU-42\",\"quantity\":2,\"amount_cents\":4999,\"failure_mode\":\"${mode}\",\"processing_delay_ms\":40}" \
    "http://localhost:${port}/v1/orders"
}

echo "Kafka: normal, transient retry, permanent failure -> DLQ"
post_order 8081 none
post_order 8081 transient
post_order 8081 permanent

echo "RabbitMQ: normal, transient retry, permanent failure -> DLQ"
post_order 8082 none
post_order 8082 transient
post_order 8082 permanent

echo "Follow worker logs: make logs"
echo "Grafana:            http://localhost:13000/d/eventlab"
echo "Prometheus:         http://localhost:19090"
echo "RabbitMQ UI:        http://localhost:15672 (guest / guest)"
echo "Inspect queues:     make rabbit-queues"
echo "Inspect Kafka DLQ:  make kafka-dlq"
