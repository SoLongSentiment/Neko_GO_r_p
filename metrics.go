package realtimeplatform

import (
	"runtime"
	"sync/atomic"
	"time"
)

type Metrics struct {
	startedAt time.Time

	activeConnections     atomic.Int64
	totalConnections      atomic.Int64
	totalRequests         atomic.Int64
	totalErrors           atomic.Int64
	totalRequestLatencyNs atomic.Int64
}

type MetricsSnapshot struct {
	UptimeSeconds       int64   `json:"uptime_seconds"`
	ActiveConnections   int64   `json:"active_connections"`
	TotalConnections    int64   `json:"total_connections"`
	TotalRequests       int64   `json:"total_requests"`
	TotalErrors         int64   `json:"total_errors"`
	AverageLatencyMs    float64 `json:"avg_latency_ms"`
	CurrentGoroutines   int     `json:"goroutines"`
	CurrentHeapAlloc    uint64  `json:"heap_alloc_bytes"`
	CurrentHeapSysBytes uint64  `json:"heap_sys_bytes"`
}

func NewMetrics() *Metrics {
	return &Metrics{startedAt: time.Now().UTC()}
}

func (m *Metrics) Connected() {
	m.totalConnections.Add(1)
	m.activeConnections.Add(1)
}

func (m *Metrics) Disconnected() {
	m.activeConnections.Add(-1)
}

func (m *Metrics) ObserveRequest(duration time.Duration, ok bool) {
	m.totalRequests.Add(1)
	m.totalRequestLatencyNs.Add(duration.Nanoseconds())
	if !ok {
		m.totalErrors.Add(1)
	}
}

func (m *Metrics) Snapshot() MetricsSnapshot {
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)

	requests := m.totalRequests.Load()
	avgLatencyMs := 0.0
	if requests > 0 {
		avgLatencyMs = float64(m.totalRequestLatencyNs.Load()) / float64(time.Millisecond) / float64(requests)
	}

	return MetricsSnapshot{
		UptimeSeconds:       int64(time.Since(m.startedAt).Seconds()),
		ActiveConnections:   m.activeConnections.Load(),
		TotalConnections:    m.totalConnections.Load(),
		TotalRequests:       requests,
		TotalErrors:         m.totalErrors.Load(),
		AverageLatencyMs:    avgLatencyMs,
		CurrentGoroutines:   runtime.NumGoroutine(),
		CurrentHeapAlloc:    mem.HeapAlloc,
		CurrentHeapSysBytes: mem.HeapSys,
	}
}
