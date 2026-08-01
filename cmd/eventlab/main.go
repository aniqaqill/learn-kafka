package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	ordersv1 "github.com/aniqaqil/learn-kafka/gen/orders/v1"
	"github.com/aniqaqil/learn-kafka/internal/app"
	"github.com/aniqaqil/learn-kafka/internal/broker"
	brokerkafka "github.com/aniqaqil/learn-kafka/internal/broker/kafka"
	brokerrabbit "github.com/aniqaqil/learn-kafka/internal/broker/rabbitmq"
	"github.com/aniqaqil/learn-kafka/internal/config"
	"github.com/aniqaqil/learn-kafka/internal/observability"
	"google.golang.org/grpc"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})).With("role", cfg.Role, "broker", cfg.Broker)
	slog.SetDefault(logger)

	metrics, err := observability.NewMetrics(cfg.Broker)
	if err != nil {
		logger.Error("configure metrics", "error", err)
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if cfg.Role == "api" {
		err = runAPI(ctx, cfg, metrics)
	} else {
		err = runWorker(ctx, cfg, metrics)
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		logger.Error("service stopped", "error", err)
		os.Exit(1)
	}
}

func runAPI(ctx context.Context, cfg config.Config, metrics *observability.Metrics) error {
	publisher, err := newPublisher(cfg)
	if err != nil {
		return err
	}
	defer publisher.Close()
	orders := app.NewOrders(publisher, cfg.Broker, metrics)

	httpServer := &http.Server{Addr: cfg.HTTPAddr, Handler: app.HTTPHandler(orders), ReadHeaderTimeout: 5 * time.Second}
	grpcListener, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		return fmt.Errorf("listen for gRPC: %w", err)
	}
	grpcServer := grpc.NewServer()
	ordersv1.RegisterOrderServiceServer(grpcServer, app.NewGRPCServer(orders))

	errorsCh := make(chan error, 2)
	go func() {
		slog.Info("HTTP API listening", "address", cfg.HTTPAddr)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errorsCh <- fmt.Errorf("serve HTTP: %w", err)
		}
	}()
	go func() {
		slog.Info("gRPC API listening", "address", cfg.GRPCAddr)
		if err := grpcServer.Serve(grpcListener); err != nil {
			errorsCh <- fmt.Errorf("serve gRPC: %w", err)
		}
	}()

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		grpcServer.GracefulStop()
		return httpServer.Shutdown(shutdownCtx)
	case err := <-errorsCh:
		return err
	}
}

func runWorker(ctx context.Context, cfg config.Config, metrics *observability.Metrics) error {
	consumer, err := newConsumer(cfg, metrics)
	if err != nil {
		return err
	}
	defer consumer.Close()
	worker := app.NewWorker(cfg.WorkerName, metrics)

	diagnostics := &http.Server{Addr: cfg.MetricsAddr, Handler: observability.Handler(metrics), ReadHeaderTimeout: 5 * time.Second}
	errorsCh := make(chan error, 2)
	go func() {
		slog.Info("worker diagnostics listening", "address", cfg.MetricsAddr, "worker", cfg.WorkerName, "concurrency", cfg.WorkerConcurrency)
		if err := diagnostics.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errorsCh <- fmt.Errorf("serve worker diagnostics: %w", err)
		}
	}()
	go func() {
		slog.Info("worker consuming", "worker", cfg.WorkerName, "group", cfg.ConsumerGroup, "queue", cfg.Queue)
		errorsCh <- consumer.Run(ctx, worker.Handle)
	}()

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return diagnostics.Shutdown(shutdownCtx)
	case err := <-errorsCh:
		return err
	}
}

func newPublisher(cfg config.Config) (broker.Publisher, error) {
	switch cfg.Broker {
	case "kafka":
		return brokerkafka.NewPublisher(cfg.KafkaBrokers, cfg.KafkaTopic)
	case "rabbitmq":
		return brokerrabbit.NewPublisher(cfg.RabbitMQURL, cfg.RabbitQueues)
	default:
		return nil, fmt.Errorf("unsupported broker %q", cfg.Broker)
	}
}

func newConsumer(cfg config.Config, hooks broker.Hooks) (broker.Consumer, error) {
	switch cfg.Broker {
	case "kafka":
		return brokerkafka.NewConsumer(brokerkafka.ConsumerConfig{
			Brokers: cfg.KafkaBrokers, Topic: cfg.KafkaTopic, DLQTopic: cfg.KafkaDLQTopic,
			Group: cfg.ConsumerGroup, ConsumerName: cfg.WorkerName, Concurrency: cfg.WorkerConcurrency,
			MaxRetries: cfg.MaxRetries, RetryBackoff: cfg.RetryBackoff, Hooks: hooks,
		})
	case "rabbitmq":
		return brokerrabbit.NewConsumer(brokerrabbit.ConsumerConfig{
			URL: cfg.RabbitMQURL, Queue: cfg.Queue, ConsumerName: cfg.WorkerName,
			Concurrency: cfg.WorkerConcurrency, MaxRetries: cfg.MaxRetries, RetryBackoff: cfg.RetryBackoff, Hooks: hooks,
		})
	default:
		return nil, fmt.Errorf("unsupported broker %q", cfg.Broker)
	}
}
