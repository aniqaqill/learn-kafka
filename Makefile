.PHONY: generate test check build up down logs demo latency-kafka latency-rabbitmq kafka-topics kafka-dlq rabbit-queues

generate:
	BUF_CACHE_DIR=/tmp/learn-kafka-buf-cache buf generate

test:
	go test ./...

check:
	BUF_CACHE_DIR=/tmp/learn-kafka-buf-cache buf lint
	go vet ./...
	go test -race ./...
	docker compose config --quiet

build:
	docker compose build

up:
	docker compose up -d --build

down:
	docker compose down --remove-orphans

logs:
	docker compose logs -f api-kafka fulfillment-kafka audit-kafka api-rabbitmq fulfillment-rabbitmq audit-rabbitmq

demo:
	./scripts/demo.sh

latency-kafka:
	./scripts/latency-lab.sh kafka

latency-rabbitmq:
	./scripts/latency-lab.sh rabbitmq

kafka-topics:
	docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --describe

kafka-dlq:
	docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:19092 --topic orders.created.v1.dlq --from-beginning --property print.headers=true

rabbit-queues:
	docker compose exec rabbitmq rabbitmqctl list_queues name messages_ready messages_unacknowledged consumers

