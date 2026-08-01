package app

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/aniqaqil/learn-kafka/internal/broker"
	"github.com/aniqaqil/learn-kafka/internal/domain"
	"github.com/aniqaqil/learn-kafka/internal/observability"
)

type fakePublisher struct {
	message broker.Message
	err     error
}

func (f *fakePublisher) Publish(_ context.Context, message broker.Message) error {
	f.message = message
	return f.err
}
func (*fakePublisher) Close() {}

func TestOrdersCreatePublishesVersionedEvent(t *testing.T) {
	publisher := &fakePublisher{}
	metrics, err := observability.NewMetrics("fake")
	if err != nil {
		t.Fatal(err)
	}
	service := NewOrders(publisher, "fake", metrics)
	service.now = func() time.Time { return time.Date(2026, 8, 2, 0, 0, 0, 0, time.UTC) }

	accepted, err := service.Create(context.Background(), domain.CreateOrder{
		CustomerID: "customer-1", SKU: "SKU-1", Quantity: 1, AmountCents: 1000,
	})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if accepted.Status != "accepted" || accepted.Broker != "fake" || accepted.EventID != publisher.message.ID {
		t.Fatalf("accepted = %#v, message = %#v", accepted, publisher.message)
	}
	if publisher.message.Key != accepted.OrderID || publisher.message.Type != domain.EventTypeOrderCreated {
		t.Fatalf("published message = %#v", publisher.message)
	}
	var event domain.OrderCreated
	if err := json.Unmarshal(publisher.message.Body, &event); err != nil {
		t.Fatal(err)
	}
	if event.SchemaVersion != 1 || event.Order.ID != accepted.OrderID {
		t.Fatalf("event = %#v", event)
	}
}

func TestOrdersCreateReturnsPublishError(t *testing.T) {
	publisher := &fakePublisher{err: errors.New("broker unavailable")}
	metrics, _ := observability.NewMetrics("fake")
	service := NewOrders(publisher, "fake", metrics)
	_, err := service.Create(context.Background(), domain.CreateOrder{
		CustomerID: "customer-1", SKU: "SKU-1", Quantity: 1, AmountCents: 1000,
	})
	if !errors.Is(err, publisher.err) {
		t.Fatalf("Create() error = %v, want %v", err, publisher.err)
	}
}
