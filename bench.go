package realtimeplatform

import (
	"bufio"
	"net"
	"time"
)

type BenchScenario struct {
	Name      string        `json:"name"`
	Ops       int64         `json:"ops"`
	Duration  time.Duration `json:"duration"`
	OpsPerSec float64       `json:"ops_per_sec"`
}

type BenchReport struct {
	Module    string          `json:"module"`
	StartedAt time.Time       `json:"started_at"`
	Duration  time.Duration   `json:"duration"`
	Results   []BenchScenario `json:"results"`
}

func RunBenchmarks(duration time.Duration) BenchReport {
	if duration <= 0 {
		duration = time.Second
	}

	cfg := DefaultConfig()
	cfg.MaxMessageBytes = 1 << 16
	cfg.RequestTimeout = 2 * time.Second
	cfg.ActionWorkers = 2
	cfg.MaxActionWorkers = 2
	cfg.PoolShards = 2
	cfg.ActionQueueSize = 128

	server := New(cfg)
	defer server.Close()

	serverConn, clientConn := net.Pipe()
	done := make(chan struct{})
	go func() {
		server.handleConn(serverConn)
		close(done)
	}()
	defer func() {
		_ = clientConn.Close()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
		}
	}()

	reader := bufio.NewReader(clientConn)
	writer := bufio.NewWriter(clientConn)
	_, _ = ReadBinaryFrame(reader, cfg.MaxMessageBytes)
	payload, _ := MarshalRequest(Request{Type: "ping"})

	report := BenchReport{
		Module:    "realtime-platform",
		StartedAt: time.Now().UTC(),
		Duration:  duration,
		Results:   make([]BenchScenario, 0, 1),
	}

	startedAt := time.Now()
	var ops int64
	for time.Since(startedAt) < duration {
		if err := WriteBinaryFrame(writer, BinaryFrame{RequestID: uint32(ops + 1), Payload: payload}); err != nil {
			break
		}
		frame, err := ReadBinaryFrame(reader, cfg.MaxMessageBytes)
		if err != nil {
			break
		}
		resp, err := UnmarshalResponse(frame.Payload)
		if err != nil || resp.Type != "pong" || !resp.OK {
			break
		}
		ops++
	}
	report.Results = append(report.Results, BenchScenario{
		Name:      "ping_roundtrip",
		Ops:       ops,
		Duration:  time.Since(startedAt),
		OpsPerSec: float64(ops) / time.Since(startedAt).Seconds(),
	})

	return report
}
