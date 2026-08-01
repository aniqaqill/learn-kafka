package app

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/aniqaqil/learn-kafka/internal/broker"
	"github.com/aniqaqil/learn-kafka/internal/domain"
	"github.com/aniqaqil/learn-kafka/internal/observability"
)

func TestWorkerTransientFailureThenSuccessAndDeduplication(t *testing.T) {
	metrics, _ := observability.NewMetrics("fake")
	worker := NewWorker("fulfillment", metrics)
	message := testMessage(t, domain.FailureTransient)

	if err := worker.Handle(context.Background(), message); err == nil {
		t.Fatal("first Handle() error = nil, want transient error")
	}
	if err := worker.Handle(context.Background(), message); err != nil {
		t.Fatalf("second Handle() error = %v", err)
	}
	if err := worker.Handle(context.Background(), message); err != nil {
		t.Fatalf("duplicate Handle() error = %v", err)
	}
	if got := metrics.EndToEndStats.Snapshot().Count; got != 1 {
		t.Fatalf("end-to-end sample count = %d, want 1", got)
	}
}

func TestWorkerPermanentFailure(t *testing.T) {
	metrics, _ := observability.NewMetrics("fake")
	worker := NewWorker("fulfillment", metrics)
	if err := worker.Handle(context.Background(), testMessage(t, domain.FailurePermanent)); err == nil {
		t.Fatal("Handle() error = nil, want permanent error")
	}
}

func testMessage(t *testing.T, failureMode string) broker.Message {
	t.Helper()
	event, err := domain.NewOrderCreated(domain.CreateOrder{
		CustomerID: "customer-1", SKU: "SKU-1", Quantity: 1, AmountCents: 1000, FailureMode: failureMode,
	}, time.Now().Add(-time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	return broker.Message{ID: event.EventID, Key: event.Order.ID, Type: event.EventType, Body: body, PublishedAt: event.OccurredAt}
}
