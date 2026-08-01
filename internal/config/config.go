package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Role              string
	Broker            string
	HTTPAddr          string
	GRPCAddr          string
	MetricsAddr       string
	KafkaBrokers      []string
	KafkaTopic        string
	KafkaDLQTopic     string
	RabbitMQURL       string
	RabbitQueues      []string
	WorkerName        string
	ConsumerGroup     string
	Queue             string
	WorkerConcurrency int
	MaxRetries        int
	RetryBackoff      time.Duration
}

func Load() (Config, error) {
	concurrency, err := intEnv("WORKER_CONCURRENCY", 3)
	if err != nil {
		return Config{}, err
	}
	maxRetries, err := intEnv("MAX_RETRIES", 2)
	if err != nil {
		return Config{}, err
	}
	backoff, err := time.ParseDuration(env("RETRY_BACKOFF", "50ms"))
	if err != nil {
		return Config{}, fmt.Errorf("RETRY_BACKOFF: %w", err)
	}
	cfg := Config{
		Role: env("ROLE", "api"), Broker: env("BROKER", "kafka"),
		HTTPAddr: env("HTTP_ADDR", ":8080"), GRPCAddr: env("GRPC_ADDR", ":9090"), MetricsAddr: env("METRICS_ADDR", ":9100"),
		KafkaBrokers: splitEnv("KAFKA_BROKERS", "localhost:29092"), KafkaTopic: env("KAFKA_TOPIC", "orders.created.v1"),
		KafkaDLQTopic: env("KAFKA_DLQ_TOPIC", "orders.created.v1.dlq"), RabbitMQURL: env("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/"),
		RabbitQueues: splitEnv("RABBIT_QUEUES", "orders.fulfillment,orders.audit"), WorkerName: env("WORKER_NAME", "fulfillment"),
		ConsumerGroup: env("CONSUMER_GROUP", "orders.fulfillment.v1"), Queue: env("RABBIT_QUEUE", "orders.fulfillment"),
		WorkerConcurrency: concurrency, MaxRetries: maxRetries, RetryBackoff: backoff,
	}
	if cfg.Role != "api" && cfg.Role != "worker" {
		return Config{}, fmt.Errorf("ROLE must be api or worker")
	}
	if cfg.Broker != "kafka" && cfg.Broker != "rabbitmq" {
		return Config{}, fmt.Errorf("BROKER must be kafka or rabbitmq")
	}
	if cfg.WorkerConcurrency < 1 || cfg.WorkerConcurrency > 128 {
		return Config{}, fmt.Errorf("WORKER_CONCURRENCY must be between 1 and 128")
	}
	if cfg.MaxRetries < 0 || cfg.MaxRetries > 20 {
		return Config{}, fmt.Errorf("MAX_RETRIES must be between 0 and 20")
	}
	return cfg, nil
}

func env(name, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(name)); value != "" {
		return value
	}
	return fallback
}

func splitEnv(name, fallback string) []string {
	parts := strings.Split(env(name, fallback), ",")
	values := make([]string, 0, len(parts))
	for _, part := range parts {
		if value := strings.TrimSpace(part); value != "" {
			values = append(values, value)
		}
	}
	return values
}

func intEnv(name string, fallback int) (int, error) {
	raw := env(name, strconv.Itoa(fallback))
	value, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", name, err)
	}
	return value, nil
}
