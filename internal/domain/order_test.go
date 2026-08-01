package domain

import (
	"strings"
	"testing"
	"time"
)

func TestNewOrderCreatedNormalizesAndBuildsEnvelope(t *testing.T) {
	now := time.Date(2026, time.August, 2, 12, 0, 0, 0, time.FixedZone("MYT", 8*60*60))
	event, err := NewOrderCreated(CreateOrder{
		CustomerID: " customer-1 ", SKU: " SKU-42 ", Quantity: 2, AmountCents: 4999,
	}, now)
	if err != nil {
		t.Fatalf("NewOrderCreated() error = %v", err)
	}
	if event.EventType != EventTypeOrderCreated || event.SchemaVersion != 1 {
		t.Fatalf("unexpected envelope: %#v", event)
	}
	if !strings.HasPrefix(event.EventID, "evt_") || !strings.HasPrefix(event.Order.ID, "ord_") {
		t.Fatalf("unexpected IDs: event=%q order=%q", event.EventID, event.Order.ID)
	}
	if event.Order.CustomerID != "customer-1" || event.Order.SKU != "SKU-42" || event.Order.FailureMode != FailureNone {
		t.Fatalf("command was not normalized: %#v", event.Order)
	}
	if !event.OccurredAt.Equal(now) || event.OccurredAt.Location() != time.UTC {
		t.Fatalf("occurred_at = %v, want UTC %v", event.OccurredAt, now.UTC())
	}
}

func TestCreateOrderValidationReportsAllInvalidFields(t *testing.T) {
	command := CreateOrder{Quantity: 0, AmountCents: -1, FailureMode: "sometimes", ProcessingDelayMS: 30_001}
	err := command.Validate()
	if err == nil {
		t.Fatal("Validate() error = nil")
	}
	for _, fragment := range []string{"customer_id", "sku", "quantity", "amount_cents", "failure_mode", "processing_delay_ms"} {
		if !strings.Contains(err.Error(), fragment) {
			t.Errorf("Validate() error %q does not contain %q", err, fragment)
		}
	}
}
