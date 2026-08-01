package observability

import (
	"sort"
	"sync"
	"time"
)

const maxSamples = 10_000

type LatencyStats struct {
	mu      sync.RWMutex
	samples []time.Duration
}

type Snapshot struct {
	Count int64   `json:"count"`
	P50MS float64 `json:"p50_ms"`
	P95MS float64 `json:"p95_ms"`
	P99MS float64 `json:"p99_ms"`
	MaxMS float64 `json:"max_ms"`
}

func (s *LatencyStats) Observe(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.samples) == maxSamples {
		copy(s.samples, s.samples[1:])
		s.samples[len(s.samples)-1] = d
		return
	}
	s.samples = append(s.samples, d)
}

func (s *LatencyStats) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.samples = nil
}

func (s *LatencyStats) Snapshot() Snapshot {
	s.mu.RLock()
	copyOf := append([]time.Duration(nil), s.samples...)
	s.mu.RUnlock()
	if len(copyOf) == 0 {
		return Snapshot{}
	}
	sort.Slice(copyOf, func(i, j int) bool { return copyOf[i] < copyOf[j] })
	return Snapshot{
		Count: int64(len(copyOf)),
		P50MS: milliseconds(percentile(copyOf, 0.50)),
		P95MS: milliseconds(percentile(copyOf, 0.95)),
		P99MS: milliseconds(percentile(copyOf, 0.99)),
		MaxMS: milliseconds(copyOf[len(copyOf)-1]),
	}
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	index := int(float64(len(sorted)-1)*p + 0.5)
	return sorted[index]
}

func milliseconds(d time.Duration) float64 {
	return float64(d) / float64(time.Millisecond)
}
