package realtimeplatform

import (
	"bufio"
	"context"
	"net"
	"testing"
	"time"
)

func TestBinaryFrameRoundTrip(t *testing.T) {
	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()

	command := Request{Type: "echo", Text: "hello"}
	payload, err := MarshalRequest(command)
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}

	go func() {
		writer := bufio.NewWriter(clientConn)
		_ = WriteBinaryFrame(writer, BinaryFrame{RequestID: 7, Payload: payload})
	}()

	reader := bufio.NewReader(serverConn)
	frame, err := ReadBinaryFrame(reader, 1<<16)
	if err != nil {
		t.Fatalf("read frame: %v", err)
	}
	if frame.RequestID != 7 {
		t.Fatalf("unexpected request id: %d", frame.RequestID)
	}
	got, err := UnmarshalRequest(frame.Payload)
	if err != nil {
		t.Fatalf("unmarshal request: %v", err)
	}
	if got.Type != "echo" || got.Text != "hello" {
		t.Fatalf("unexpected request: %+v", got)
	}
}

func TestServerPingAndWorkOverPipe(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxMessageBytes = 1 << 16
	cfg.RequestTimeout = 2 * time.Second
	cfg.ActionWorkers = 2
	cfg.MaxActionWorkers = 2
	cfg.PoolShards = 2
	cfg.ActionQueueSize = 64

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

	helloFrame, err := ReadBinaryFrame(reader, cfg.MaxMessageBytes)
	if err != nil {
		t.Fatalf("read hello: %v", err)
	}
	hello, err := UnmarshalResponse(helloFrame.Payload)
	if err != nil {
		t.Fatalf("decode hello: %v", err)
	}
	if hello.Type != "hello" || !hello.OK {
		t.Fatalf("unexpected hello: %+v", hello)
	}

	pingPayload, _ := MarshalRequest(Request{Type: "ping"})
	if err := WriteBinaryFrame(writer, BinaryFrame{RequestID: 1, Payload: pingPayload}); err != nil {
		t.Fatalf("write ping: %v", err)
	}
	pingFrame, err := ReadBinaryFrame(reader, cfg.MaxMessageBytes)
	if err != nil {
		t.Fatalf("read pong: %v", err)
	}
	pong, err := UnmarshalResponse(pingFrame.Payload)
	if err != nil {
		t.Fatalf("decode pong: %v", err)
	}
	if pong.Type != "pong" || !pong.OK {
		t.Fatalf("unexpected pong: %+v", pong)
	}

	workPayload, _ := MarshalRequest(Request{Type: "work", Payload: "abc", Rounds: 4})
	if err := WriteBinaryFrame(writer, BinaryFrame{RequestID: 2, Payload: workPayload}); err != nil {
		t.Fatalf("write work: %v", err)
	}
	workFrame, err := ReadBinaryFrame(reader, cfg.MaxMessageBytes)
	if err != nil {
		t.Fatalf("read work: %v", err)
	}
	work, err := UnmarshalResponse(workFrame.Payload)
	if err != nil {
		t.Fatalf("decode work: %v", err)
	}
	if work.Type != "work_result" || !work.OK || len(work.Digest) != 64 {
		t.Fatalf("unexpected work response: %+v", work)
	}

	_ = clientConn.Close()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("server did not stop")
	}
}

func TestClientRoundTrip(t *testing.T) {
	cfg := DefaultConfig()
	cfg.TCPAddr = "127.0.0.1:0"
	cfg.RequestTimeout = 2 * time.Second
	cfg.MaxMessageBytes = 1 << 16
	server := New(cfg)
	defer server.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	go func() {
		_ = server.Serve(ctx, ln)
	}()

	client, hello, err := Dial(ln.Addr().String(), time.Second, cfg.MaxMessageBytes)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer client.Close()
	if hello.Type != "hello" {
		t.Fatalf("unexpected hello: %+v", hello)
	}

	resp, err := client.Do(Request{Type: "echo", Text: "arena"})
	if err != nil {
		t.Fatalf("client do: %v", err)
	}
	if resp.Type != "echo" || resp.Text != "arena" || !resp.OK {
		t.Fatalf("unexpected echo response: %+v", resp)
	}
}
