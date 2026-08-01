package observability

import (
	"testing"
	"time"
)

func TestLatencyStatsSnapshotAndReset(t *testing.T) {
	var stats LatencyStats
	for _, sample := range []time.Duration{10, 20, 30, 40, 50} {
		stats.Observe(sample * time.Millisecond)
	}
	snapshot := stats.Snapshot()
	if snapshot.Count != 5 || snapshot.P50MS != 30 || snapshot.P95MS != 50 || snapshot.MaxMS != 50 {
		t.Fatalf("Snapshot() = %#v", snapshot)
	}
	stats.Reset()
	if got := stats.Snapshot(); got.Count != 0 {
		t.Fatalf("Snapshot() after Reset() = %#v", got)
	}
}
