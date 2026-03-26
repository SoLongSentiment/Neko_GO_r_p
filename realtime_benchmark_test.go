package realtimeplatform

import (
	"bufio"
	"net"
	"testing"
	"time"
)

func BenchmarkRealtimePlatform(b *testing.B) {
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

	reader := bufio.NewReader(clientConn)
	writer := bufio.NewWriter(clientConn)
	_, _ = ReadBinaryFrame(reader, cfg.MaxMessageBytes)
	payload, _ := MarshalRequest(Request{Type: "ping"})

	b.ReportAllocs()
	start := time.Now()
	for i := 0; i < b.N; i++ {
		if err := WriteBinaryFrame(writer, BinaryFrame{RequestID: uint32(i + 1), Payload: payload}); err != nil {
			b.Fatalf("write ping: %v", err)
		}
		frame, err := ReadBinaryFrame(reader, cfg.MaxMessageBytes)
		if err != nil {
			b.Fatalf("read pong: %v", err)
		}
		resp, err := UnmarshalResponse(frame.Payload)
		if err != nil {
			b.Fatalf("decode pong: %v", err)
		}
		if resp.Type != "pong" || !resp.OK {
			b.Fatalf("unexpected response: %+v", resp)
		}
	}
	elapsed := time.Since(start)
	if elapsed > 0 {
		b.ReportMetric(float64(b.N)/elapsed.Seconds(), "roundtrip/s")
	}

	_ = clientConn.Close()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		b.Fatalf("server did not stop")
	}
}
