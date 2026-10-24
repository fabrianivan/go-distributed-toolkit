package metrics

import (
	"testing"
)

func TestMetricsRegistry(t *testing.T) {
	reg := NewRegistry()

	cnt := reg.Counter("http_requests_total")
	cnt.Inc()
	cnt.Add(4)

	if cnt.Value() != 5 {
		t.Fatalf("expected counter 5, got %d", cnt.Value())
	}

	hist := reg.Histogram("latency_ms")
	hist.Observe(10)
	hist.Observe(20)
	hist.Observe(100)

	p99 := hist.Percentile(99)
	if p99 < 90 {
		t.Fatalf("expected P99 ~ 100, got %f", p99)
	}
}
