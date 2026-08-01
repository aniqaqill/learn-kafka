package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/aniqaqil/learn-kafka/internal/broker"
	"github.com/twmb/franz-go/pkg/kgo"
)

type Publisher struct {
	client *kgo.Client
	topic  string
}

func NewPublisher(brokers []string, topic string) (*Publisher, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ClientID("eventlab-api"),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchCompression(kgo.ZstdCompression()),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka producer: %w", err)
	}
	return &Publisher{client: client, topic: topic}, nil
}

func (p *Publisher) Publish(ctx context.Context, message broker.Message) error {
	record := toRecord(p.topic, message)
	if err := p.client.ProduceSync(ctx, record).FirstErr(); err != nil {
		return fmt.Errorf("produce kafka event: %w", err)
	}
	return nil
}

func (p *Publisher) Close() { p.client.Close() }

type ConsumerConfig struct {
	Brokers      []string
	Topic        string
	DLQTopic     string
	Group        string
	ConsumerName string
	Concurrency  int
	MaxRetries   int
	RetryBackoff time.Duration
	Hooks        broker.Hooks
}

type Consumer struct {
	client *kgo.Client
	cfg    ConsumerConfig
}

func NewConsumer(cfg ConsumerConfig) (*Consumer, error) {
	if cfg.Concurrency < 1 {
		cfg.Concurrency = 1
	}
	if cfg.Hooks == nil {
		cfg.Hooks = broker.NoopHooks{}
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID("eventlab-"+cfg.ConsumerName),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchCompression(kgo.ZstdCompression()),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka consumer: %w", err)
	}
	return &Consumer{client: client, cfg: cfg}, nil
}

func (c *Consumer) Run(ctx context.Context, handler broker.Handler) error {
	for {
		fetches := c.client.PollRecords(ctx, 100)
		if ctx.Err() != nil {
			return nil
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			return fmt.Errorf("poll kafka records: %v", errs)
		}

		var (
			wg       sync.WaitGroup
			sem      = make(chan struct{}, c.cfg.Concurrency)
			mu       sync.Mutex
			batchErr error
			records  []*kgo.Record
		)
		fetches.EachPartition(func(partition kgo.FetchTopicPartition) {
			if len(partition.Records) == 0 {
				return
			}
			records = append(records, partition.Records...)
			wg.Add(1)
			go func() {
				defer wg.Done()
				select {
				case sem <- struct{}{}:
					defer func() { <-sem }()
				case <-ctx.Done():
					return
				}
				for _, record := range partition.Records {
					if err := c.processRecord(ctx, record, handler); err != nil {
						mu.Lock()
						batchErr = errors.Join(batchErr, err)
						mu.Unlock()
						return
					}
				}
			}()
		})
		wg.Wait()
		if batchErr == nil && len(records) > 0 {
			if err := c.client.CommitRecords(ctx, records...); err != nil {
				batchErr = fmt.Errorf("commit kafka offsets: %w", err)
			}
		}
		c.client.AllowRebalance()
		if batchErr != nil {
			// Stop and close the client. The committed group offset did not move,
			// so a supervisor restart will fetch this batch again. Continuing with
			// the client's advanced in-memory position would stall it until a later
			// rebalance instead of promptly redelivering.
			return fmt.Errorf("kafka batch not committed; restart for redelivery: %w", batchErr)
		}
	}
}

func (c *Consumer) processRecord(ctx context.Context, record *kgo.Record, handler broker.Handler) error {
	message := fromRecord(record)
	var lastErr error
	for attempt := 0; attempt <= c.cfg.MaxRetries; attempt++ {
		if attempt > 0 {
			c.cfg.Hooks.Retry(c.cfg.ConsumerName)
			select {
			case <-time.After(c.cfg.RetryBackoff * time.Duration(attempt)):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if err := handler(ctx, message); err != nil {
			lastErr = err
			continue
		}
		c.cfg.Hooks.Processed(c.cfg.ConsumerName, "success")
		return nil
	}

	dlq, err := deadLetterMessage(message, c.cfg.ConsumerName, c.cfg.MaxRetries+1, lastErr)
	if err != nil {
		return err
	}
	if err := c.client.ProduceSync(ctx, toRecord(c.cfg.DLQTopic, dlq)).FirstErr(); err != nil {
		return fmt.Errorf("publish kafka DLQ event: %w", err)
	}
	c.cfg.Hooks.Processed(c.cfg.ConsumerName, "dead_lettered")
	c.cfg.Hooks.DeadLettered(c.cfg.ConsumerName)
	slog.WarnContext(ctx, "event moved to kafka DLQ", "event_id", message.ID, "consumer", c.cfg.ConsumerName, "error", lastErr)
	return nil
}

func (c *Consumer) Close() { c.client.Close() }

func toRecord(topic string, message broker.Message) *kgo.Record {
	headers := make([]kgo.RecordHeader, 0, len(message.Headers)+3)
	headers = append(headers,
		kgo.RecordHeader{Key: "event_id", Value: []byte(message.ID)},
		kgo.RecordHeader{Key: "event_type", Value: []byte(message.Type)},
		kgo.RecordHeader{Key: "published_at", Value: []byte(message.PublishedAt.UTC().Format(time.RFC3339Nano))},
	)
	for key, value := range message.Headers {
		headers = append(headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
	}
	return &kgo.Record{Topic: topic, Key: []byte(message.Key), Value: message.Body, Headers: headers}
}

func fromRecord(record *kgo.Record) broker.Message {
	message := broker.Message{Key: string(record.Key), Body: append([]byte(nil), record.Value...), Headers: map[string]string{}}
	for _, header := range record.Headers {
		switch header.Key {
		case "event_id":
			message.ID = string(header.Value)
		case "event_type":
			message.Type = string(header.Value)
		case "published_at":
			message.PublishedAt, _ = time.Parse(time.RFC3339Nano, string(header.Value))
		default:
			message.Headers[header.Key] = string(header.Value)
		}
	}
	return message
}

type deadLetterEnvelope struct {
	Original      json.RawMessage   `json:"original"`
	OriginalID    string            `json:"original_event_id"`
	OriginalType  string            `json:"original_event_type"`
	Consumer      string            `json:"consumer"`
	Attempts      int               `json:"attempts"`
	Error         string            `json:"error"`
	DeadLettered  time.Time         `json:"dead_lettered_at"`
	OriginalAttrs map[string]string `json:"original_headers,omitempty"`
}

func deadLetterMessage(message broker.Message, consumer string, attempts int, cause error) (broker.Message, error) {
	body, err := json.Marshal(deadLetterEnvelope{
		Original: message.Body, OriginalID: message.ID, OriginalType: message.Type,
		Consumer: consumer, Attempts: attempts, Error: cause.Error(), DeadLettered: time.Now().UTC(), OriginalAttrs: message.Headers,
	})
	if err != nil {
		return broker.Message{}, fmt.Errorf("encode kafka DLQ envelope: %w", err)
	}
	return broker.Message{
		ID: message.ID, Key: message.Key, Type: message.Type + ".dead_letter", Body: body,
		PublishedAt: time.Now().UTC(), Headers: map[string]string{"original_event_id": message.ID},
	}, nil
}
