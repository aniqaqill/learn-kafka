package domain

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	EventTypeOrderCreated = "order.created.v1"
	FailureNone           = "none"
	FailureTransient      = "transient"
	FailurePermanent      = "permanent"
)

type CreateOrder struct {
	CustomerID        string `json:"customer_id"`
	SKU               string `json:"sku"`
	Quantity          int32  `json:"quantity"`
	AmountCents       int64  `json:"amount_cents"`
	FailureMode       string `json:"failure_mode,omitempty"`
	ProcessingDelayMS int32  `json:"processing_delay_ms,omitempty"`
}

func (c *CreateOrder) Normalize() {
	c.CustomerID = strings.TrimSpace(c.CustomerID)
	c.SKU = strings.TrimSpace(c.SKU)
	c.FailureMode = strings.ToLower(strings.TrimSpace(c.FailureMode))
	if c.FailureMode == "" {
		c.FailureMode = FailureNone
	}
}

func (c CreateOrder) Validate() error {
	var err error
	if c.CustomerID == "" {
		err = errors.Join(err, errors.New("customer_id is required"))
	}
	if c.SKU == "" {
		err = errors.Join(err, errors.New("sku is required"))
	}
	if c.Quantity < 1 || c.Quantity > 1000 {
		err = errors.Join(err, errors.New("quantity must be between 1 and 1000"))
	}
	if c.AmountCents < 1 {
		err = errors.Join(err, errors.New("amount_cents must be positive"))
	}
	switch c.FailureMode {
	case FailureNone, FailureTransient, FailurePermanent:
	default:
		err = errors.Join(err, fmt.Errorf("failure_mode must be %q, %q, or %q", FailureNone, FailureTransient, FailurePermanent))
	}
	if c.ProcessingDelayMS < 0 || c.ProcessingDelayMS > 30_000 {
		err = errors.Join(err, errors.New("processing_delay_ms must be between 0 and 30000"))
	}
	return err
}

type Order struct {
	ID                string `json:"id"`
	CustomerID        string `json:"customer_id"`
	SKU               string `json:"sku"`
	Quantity          int32  `json:"quantity"`
	AmountCents       int64  `json:"amount_cents"`
	FailureMode       string `json:"failure_mode"`
	ProcessingDelayMS int32  `json:"processing_delay_ms"`
}

type OrderCreated struct {
	EventID       string    `json:"event_id"`
	EventType     string    `json:"event_type"`
	SchemaVersion int       `json:"schema_version"`
	OccurredAt    time.Time `json:"occurred_at"`
	CorrelationID string    `json:"correlation_id"`
	Order         Order     `json:"order"`
}

func NewOrderCreated(command CreateOrder, now time.Time) (OrderCreated, error) {
	command.Normalize()
	if err := command.Validate(); err != nil {
		return OrderCreated{}, err
	}

	orderID, err := newID("ord")
	if err != nil {
		return OrderCreated{}, err
	}
	eventID, err := newID("evt")
	if err != nil {
		return OrderCreated{}, err
	}

	return OrderCreated{
		EventID:       eventID,
		EventType:     EventTypeOrderCreated,
		SchemaVersion: 1,
		OccurredAt:    now.UTC(),
		CorrelationID: orderID,
		Order: Order{
			ID:                orderID,
			CustomerID:        command.CustomerID,
			SKU:               command.SKU,
			Quantity:          command.Quantity,
			AmountCents:       command.AmountCents,
			FailureMode:       command.FailureMode,
			ProcessingDelayMS: command.ProcessingDelayMS,
		},
	}, nil
}

func newID(prefix string) (string, error) {
	var raw [12]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("generate %s id: %w", prefix, err)
	}
	return prefix + "_" + hex.EncodeToString(raw[:]), nil
}
