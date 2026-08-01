package broker

import (
	"context"
	"time"
)

type Message struct {
	ID          string
	Key         string
	Type        string
	Body        []byte
	PublishedAt time.Time
	Headers     map[string]string
}

type Publisher interface {
	Publish(context.Context, Message) error
	Close()
}

type Handler func(context.Context, Message) error

type Consumer interface {
	Run(context.Context, Handler) error
	Close()
}

type Hooks interface {
	Processed(consumer, result string)
	Retry(consumer string)
	DeadLettered(consumer string)
}

type NoopHooks struct{}

func (NoopHooks) Processed(string, string) {}
func (NoopHooks) Retry(string)             {}
func (NoopHooks) DeadLettered(string)      {}
