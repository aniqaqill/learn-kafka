package app

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aniqaqil/learn-kafka/internal/broker"
	"github.com/aniqaqil/learn-kafka/internal/domain"
	"github.com/aniqaqil/learn-kafka/internal/observability"
)

type Worker struct {
	name      string
	metrics   *observability.Metrics
	processed sync.Map
	attempts  sync.Map
}

func NewWorker(name string, metrics *observability.Metrics) *Worker {
	return &Worker{name: name, metrics: metrics}
}

func (w *Worker) Handle(ctx context.Context, message broker.Message) error {
	started := time.Now()
	var event domain.OrderCreated
	if err := json.Unmarshal(message.Body, &event); err != nil {
		return fmt.Errorf("decode %s: %w", message.ID, err)
	}
	if event.EventType != domain.EventTypeOrderCreated {
		return fmt.Errorf("unsupported event type %q", event.EventType)
	}

	if w.name == "audit" {
		w.observe(started, event.OccurredAt)
		slog.InfoContext(ctx, "audit recorded order event", "event_id", event.EventID, "order_id", event.Order.ID, "customer_id", event.Order.CustomerID)
		return nil
	}

	if _, loaded := w.processed.LoadOrStore(event.EventID, struct{}{}); loaded {
		w.metrics.ProcessedEvent(w.name, "duplicate")
		slog.InfoContext(ctx, "duplicate event ignored", "event_id", event.EventID, "order_id", event.Order.ID)
		return nil
	}
	failed := true
	defer func() {
		if failed {
			w.processed.Delete(event.EventID)
		}
	}()

	attemptValue, _ := w.attempts.LoadOrStore(event.EventID, &atomic.Int32{})
	attempt := attemptValue.(*atomic.Int32).Add(1)
	switch event.Order.FailureMode {
	case domain.FailureTransient:
		if attempt == 1 {
			return fmt.Errorf("simulated transient inventory timeout")
		}
	case domain.FailurePermanent:
		return fmt.Errorf("simulated permanent invalid SKU")
	}

	delay := time.Duration(event.Order.ProcessingDelayMS) * time.Millisecond
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	failed = false
	w.observe(started, event.OccurredAt)
	slog.InfoContext(ctx, "order fulfilled", "event_id", event.EventID, "order_id", event.Order.ID, "sku", event.Order.SKU, "quantity", event.Order.Quantity)
	return nil
}

func (w *Worker) observe(started, occurredAt time.Time) {
	w.metrics.ObserveHandling(w.name, time.Since(started), time.Since(occurredAt))
}
