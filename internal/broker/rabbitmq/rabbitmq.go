package rabbitmq

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/aniqaqil/learn-kafka/internal/broker"
	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	EventsExchange = "orders.events"
	DLXExchange    = "orders.dlx"
	RoutingKey     = "order.created.v1"
)

type Publisher struct {
	connection *amqp.Connection
	channel    *amqp.Channel
}

func NewPublisher(url string, queues []string) (*Publisher, error) {
	connection, channel, err := open(url)
	if err != nil {
		return nil, err
	}
	if err := declareTopology(channel, queues); err != nil {
		_ = channel.Close()
		_ = connection.Close()
		return nil, err
	}
	if err := channel.Confirm(false); err != nil {
		return nil, fmt.Errorf("enable rabbitmq publisher confirms: %w", err)
	}
	return &Publisher{connection: connection, channel: channel}, nil
}

func (p *Publisher) Publish(ctx context.Context, message broker.Message) error {
	confirmation, err := p.channel.PublishWithDeferredConfirmWithContext(ctx, EventsExchange, RoutingKey, true, false, publishing(message))
	if err != nil {
		return fmt.Errorf("publish rabbitmq event: %w", err)
	}
	if confirmation == nil {
		return fmt.Errorf("publish rabbitmq event: publisher confirms are unavailable")
	}
	acknowledged, err := confirmation.WaitContext(ctx)
	if err != nil {
		return fmt.Errorf("wait for rabbitmq publish confirm: %w", err)
	}
	if !acknowledged {
		return fmt.Errorf("rabbitmq negatively acknowledged event %s", message.ID)
	}
	return nil
}

func (p *Publisher) Close() {
	_ = p.channel.Close()
	_ = p.connection.Close()
}

type ConsumerConfig struct {
	URL          string
	Queue        string
	ConsumerName string
	Concurrency  int
	MaxRetries   int
	RetryBackoff time.Duration
	Hooks        broker.Hooks
}

type Consumer struct {
	connection *amqp.Connection
	channel    *amqp.Channel
	cfg        ConsumerConfig
}

func NewConsumer(cfg ConsumerConfig) (*Consumer, error) {
	if cfg.Concurrency < 1 {
		cfg.Concurrency = 1
	}
	if cfg.Hooks == nil {
		cfg.Hooks = broker.NoopHooks{}
	}
	connection, channel, err := open(cfg.URL)
	if err != nil {
		return nil, err
	}
	if err := declareTopology(channel, []string{cfg.Queue}); err != nil {
		_ = channel.Close()
		_ = connection.Close()
		return nil, err
	}
	if err := channel.Qos(cfg.Concurrency, 0, false); err != nil {
		return nil, fmt.Errorf("set rabbitmq prefetch: %w", err)
	}
	return &Consumer{connection: connection, channel: channel, cfg: cfg}, nil
}

func (c *Consumer) Run(ctx context.Context, handler broker.Handler) error {
	deliveries, err := c.channel.ConsumeWithContext(ctx, c.cfg.Queue, c.cfg.ConsumerName, false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("consume rabbitmq queue %s: %w", c.cfg.Queue, err)
	}
	sem := make(chan struct{}, c.cfg.Concurrency)
	for {
		select {
		case <-ctx.Done():
			return nil
		case delivery, ok := <-deliveries:
			if !ok {
				if ctx.Err() != nil {
					return nil
				}
				return fmt.Errorf("rabbitmq delivery channel closed")
			}
			select {
			case sem <- struct{}{}:
				go func() {
					defer func() { <-sem }()
					c.processDelivery(ctx, delivery, handler)
				}()
			case <-ctx.Done():
				return nil
			}
		}
	}
}

func (c *Consumer) processDelivery(ctx context.Context, delivery amqp.Delivery, handler broker.Handler) {
	message := fromDelivery(delivery)
	var lastErr error
	for attempt := 0; attempt <= c.cfg.MaxRetries; attempt++ {
		if attempt > 0 {
			c.cfg.Hooks.Retry(c.cfg.ConsumerName)
			select {
			case <-time.After(c.cfg.RetryBackoff * time.Duration(attempt)):
			case <-ctx.Done():
				return
			}
		}
		if err := handler(ctx, message); err != nil {
			lastErr = err
			continue
		}
		if err := delivery.Ack(false); err != nil {
			slog.ErrorContext(ctx, "ack rabbitmq event", "error", err, "event_id", message.ID)
			return
		}
		c.cfg.Hooks.Processed(c.cfg.ConsumerName, "success")
		return
	}
	if err := delivery.Nack(false, false); err != nil {
		slog.ErrorContext(ctx, "dead-letter rabbitmq event", "error", err, "event_id", message.ID)
		return
	}
	c.cfg.Hooks.Processed(c.cfg.ConsumerName, "dead_lettered")
	c.cfg.Hooks.DeadLettered(c.cfg.ConsumerName)
	slog.WarnContext(ctx, "event moved to rabbitmq DLQ", "event_id", message.ID, "consumer", c.cfg.ConsumerName, "error", lastErr)
}

func (c *Consumer) Close() {
	_ = c.channel.Close()
	_ = c.connection.Close()
}

func open(url string) (*amqp.Connection, *amqp.Channel, error) {
	connection, err := amqp.Dial(url)
	if err != nil {
		return nil, nil, fmt.Errorf("connect rabbitmq: %w", err)
	}
	channel, err := connection.Channel()
	if err != nil {
		_ = connection.Close()
		return nil, nil, fmt.Errorf("open rabbitmq channel: %w", err)
	}
	return connection, channel, nil
}

func declareTopology(channel *amqp.Channel, queues []string) error {
	if err := channel.ExchangeDeclare(EventsExchange, "topic", true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare rabbitmq events exchange: %w", err)
	}
	if err := channel.ExchangeDeclare(DLXExchange, "direct", true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare rabbitmq DLX: %w", err)
	}
	for _, queue := range queues {
		dlq := queue + ".dlq"
		if _, err := channel.QueueDeclare(dlq, true, false, false, false, nil); err != nil {
			return fmt.Errorf("declare rabbitmq DLQ %s: %w", dlq, err)
		}
		if err := channel.QueueBind(dlq, dlq, DLXExchange, false, nil); err != nil {
			return fmt.Errorf("bind rabbitmq DLQ %s: %w", dlq, err)
		}
		arguments := amqp.Table{"x-dead-letter-exchange": DLXExchange, "x-dead-letter-routing-key": dlq}
		if _, err := channel.QueueDeclare(queue, true, false, false, false, arguments); err != nil {
			return fmt.Errorf("declare rabbitmq queue %s: %w", queue, err)
		}
		if err := channel.QueueBind(queue, RoutingKey, EventsExchange, false, nil); err != nil {
			return fmt.Errorf("bind rabbitmq queue %s: %w", queue, err)
		}
	}
	return nil
}

func publishing(message broker.Message) amqp.Publishing {
	headers := amqp.Table{"event_id": message.ID, "event_type": message.Type, "published_at": message.PublishedAt.UTC().Format(time.RFC3339Nano)}
	for key, value := range message.Headers {
		headers[key] = value
	}
	return amqp.Publishing{
		Headers: headers, ContentType: "application/json", DeliveryMode: amqp.Persistent,
		MessageId: message.ID, Timestamp: message.PublishedAt, Type: message.Type, Body: message.Body,
	}
}

func fromDelivery(delivery amqp.Delivery) broker.Message {
	message := broker.Message{
		ID: delivery.MessageId, Key: delivery.MessageId, Type: delivery.Type,
		Body: append([]byte(nil), delivery.Body...), PublishedAt: delivery.Timestamp, Headers: map[string]string{},
	}
	for key, value := range delivery.Headers {
		text := fmt.Sprint(value)
		switch key {
		case "event_id":
			message.ID = text
		case "event_type":
			message.Type = text
		case "published_at":
			message.PublishedAt, _ = time.Parse(time.RFC3339Nano, text)
		default:
			message.Headers[key] = text
		}
	}
	if delivery.Redelivered {
		message.Headers["redelivered"] = strconv.FormatBool(true)
	}
	return message
}
