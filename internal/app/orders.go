package app

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/aniqaqil/learn-kafka/internal/broker"
	"github.com/aniqaqil/learn-kafka/internal/domain"
	"github.com/aniqaqil/learn-kafka/internal/observability"
)

type Orders struct {
	publisher  broker.Publisher
	brokerName string
	metrics    *observability.Metrics
	now        func() time.Time
}

type AcceptedOrder struct {
	OrderID string `json:"order_id"`
	EventID string `json:"event_id"`
	Status  string `json:"status"`
	Broker  string `json:"broker"`
}

func NewOrders(publisher broker.Publisher, brokerName string, metrics *observability.Metrics) *Orders {
	return &Orders{publisher: publisher, brokerName: brokerName, metrics: metrics, now: time.Now}
}

func (o *Orders) Create(ctx context.Context, command domain.CreateOrder) (AcceptedOrder, error) {
	event, err := domain.NewOrderCreated(command, o.now())
	if err != nil {
		return AcceptedOrder{}, err
	}
	body, err := json.Marshal(event)
	if err != nil {
		return AcceptedOrder{}, fmt.Errorf("encode order event: %w", err)
	}
	message := broker.Message{
		ID: event.EventID, Key: event.Order.ID, Type: event.EventType, Body: body,
		PublishedAt: event.OccurredAt, Headers: map[string]string{"correlation_id": event.CorrelationID, "schema_version": "1"},
	}
	started := time.Now()
	err = o.publisher.Publish(ctx, message)
	o.metrics.ObservePublish(event.EventType, started, err)
	if err != nil {
		return AcceptedOrder{}, err
	}
	return AcceptedOrder{OrderID: event.Order.ID, EventID: event.EventID, Status: "accepted", Broker: o.brokerName}, nil
}
