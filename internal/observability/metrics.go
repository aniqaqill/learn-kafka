package observability

import (
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type Metrics struct {
	Registry          *prometheus.Registry
	Published         *prometheus.CounterVec
	ProcessedTotal    *prometheus.CounterVec
	Retries           *prometheus.CounterVec
	DeadLetteredTotal *prometheus.CounterVec
	PublishDuration   *prometheus.HistogramVec
	Processing        *prometheus.HistogramVec
	EndToEnd          *prometheus.HistogramVec
	EndToEndStats     LatencyStats
	ProcessingStats   LatencyStats
	broker            string
}

func NewMetrics(brokerName string) (*Metrics, error) {
	registry := prometheus.NewRegistry()
	m := &Metrics{
		Registry: registry,
		broker:   brokerName,
		Published: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "eventlab", Name: "events_published_total", Help: "Events durably accepted by the broker.",
		}, []string{"broker", "event_type"}),
		ProcessedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "eventlab", Name: "events_processed_total", Help: "Event processing outcomes.",
		}, []string{"broker", "consumer", "result"}),
		Retries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "eventlab", Name: "event_retries_total", Help: "Handler retries before success or dead-lettering.",
		}, []string{"broker", "consumer"}),
		DeadLetteredTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "eventlab", Name: "events_dead_lettered_total", Help: "Events moved to a dead-letter destination.",
		}, []string{"broker", "consumer"}),
		PublishDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "eventlab", Name: "publish_duration_seconds", Help: "Synchronous broker publish latency.", Buckets: prometheus.ExponentialBuckets(0.0005, 2, 15),
		}, []string{"broker"}),
		Processing: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "eventlab", Name: "processing_duration_seconds", Help: "Business handler duration.", Buckets: prometheus.ExponentialBuckets(0.001, 2, 15),
		}, []string{"broker", "consumer"}),
		EndToEnd: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "eventlab", Name: "end_to_end_latency_seconds", Help: "Time from event creation to completed handling.", Buckets: prometheus.ExponentialBuckets(0.002, 2, 16),
		}, []string{"broker", "consumer"}),
	}
	for _, collector := range []prometheus.Collector{m.Published, m.ProcessedTotal, m.Retries, m.DeadLetteredTotal, m.PublishDuration, m.Processing, m.EndToEnd} {
		if err := registry.Register(collector); err != nil {
			return nil, fmt.Errorf("register metrics: %w", err)
		}
	}
	registry.MustRegister(prometheus.NewGoCollector(), prometheus.NewProcessCollector(prometheus.ProcessCollectorOpts{}))
	return m, nil
}

func (m *Metrics) ObservePublish(eventType string, started time.Time, err error) {
	m.PublishDuration.WithLabelValues(m.broker).Observe(time.Since(started).Seconds())
	if err == nil {
		m.Published.WithLabelValues(m.broker, eventType).Inc()
	}
}

func (m *Metrics) ObserveHandling(consumer string, processing, endToEnd time.Duration) {
	m.Processing.WithLabelValues(m.broker, consumer).Observe(processing.Seconds())
	m.EndToEnd.WithLabelValues(m.broker, consumer).Observe(endToEnd.Seconds())
	m.ProcessingStats.Observe(processing)
	m.EndToEndStats.Observe(endToEnd)
}

func (m *Metrics) ProcessedEvent(consumer, result string) {
	m.ProcessedTotal.WithLabelValues(m.broker, consumer, result).Inc()
}

func (m *Metrics) Processed(consumer, result string) { m.ProcessedEvent(consumer, result) }
func (m *Metrics) Retry(consumer string)             { m.Retries.WithLabelValues(m.broker, consumer).Inc() }
func (m *Metrics) DeadLetteredEvent(consumer string) {
	m.DeadLetteredTotal.WithLabelValues(m.broker, consumer).Inc()
}
func (m *Metrics) DeadLettered(consumer string) { m.DeadLetteredEvent(consumer) }
