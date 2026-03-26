package realtimeplatform

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net"
	"strings"
	"sync"
	"time"
)

type HandlerFunc func(context.Context, Request) (Response, error)

type Server struct {
	cfg      Config
	metrics  *Metrics
	pool     *Pool
	mu       sync.RWMutex
	handlers map[string]HandlerFunc
}

func New(cfg Config) *Server {
	s := &Server{
		cfg:      cfg,
		metrics:  NewMetrics(),
		pool:     NewPool(cfg.ActionWorkers, cfg.MaxActionWorkers, cfg.PoolShards, cfg.ActionQueueSize, cfg.PoolScaleInterval),
		handlers: make(map[string]HandlerFunc),
	}
	s.Register("ping", func(_ context.Context, _ Request) (Response, error) {
		return Response{Type: "pong", OK: true, Message: "pong"}, nil
	})
	s.Register("echo", func(_ context.Context, req Request) (Response, error) {
		return Response{Type: "echo", OK: true, Text: req.Text}, nil
	})
	s.Register("work", func(_ context.Context, req Request) (Response, error) {
		rounds := req.Rounds
		if rounds < 1 {
			rounds = 1
		}
		if rounds > 4096 {
			rounds = 4096
		}
		return Response{Type: "work_result", OK: true, Digest: computeDigest(req.Payload, rounds)}, nil
	})
	s.Register("stats", func(_ context.Context, _ Request) (Response, error) {
		snap := s.metrics.Snapshot()
		return Response{
			Type:              "stats",
			OK:                true,
			ActiveConnections: snap.ActiveConnections,
			Message:           "metrics snapshot",
		}, nil
	})
	return s
}

func (s *Server) Close() {
	s.pool.Close()
}

func (s *Server) Register(name string, handler HandlerFunc) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.handlers[strings.ToLower(strings.TrimSpace(name))] = handler
}

func (s *Server) Serve(ctx context.Context, listener net.Listener) error {
	for {
		conn, err := listener.Accept()
		if err != nil {
			select {
			case <-ctx.Done():
				return nil
			default:
				return err
			}
		}
		go s.handleConn(conn)
	}
}

func (s *Server) handleConn(conn net.Conn) {
	s.metrics.Connected()
	defer s.metrics.Disconnected()
	defer conn.Close()

	reader := bufio.NewReader(conn)
	writer := bufio.NewWriter(conn)
	writeMu := sync.Mutex{}

	send := func(resp Response) error {
		payload, err := MarshalResponse(resp)
		if err != nil {
			return err
		}
		writeMu.Lock()
		defer writeMu.Unlock()
		return WriteBinaryFrame(writer, BinaryFrame{
			RequestID: resp.RequestID,
			Payload:   payload,
		})
	}

	if err := send(Response{
		Type:              "hello",
		OK:                true,
		Message:           "realtime platform ready",
		ActiveConnections: s.metrics.Snapshot().ActiveConnections,
	}); err != nil {
		return
	}

	for {
		frame, err := ReadBinaryFrame(reader, s.cfg.MaxMessageBytes)
		if err != nil {
			if errors.Is(err, net.ErrClosed) || strings.Contains(strings.ToLower(err.Error()), "eof") {
				return
			}
			_ = send(Response{Type: "error", OK: false, Error: err.Error()})
			return
		}

		req, err := UnmarshalRequest(frame.Payload)
		if err != nil {
			_ = send(Response{RequestID: frame.RequestID, Type: "error", OK: false, Error: "invalid request payload"})
			continue
		}

		startedAt := time.Now()
		resp, err := s.execute(frame.RequestID, req)
		s.metrics.ObserveRequest(time.Since(startedAt), err == nil && resp.OK)
		if err != nil {
			resp = Response{RequestID: frame.RequestID, Type: "error", OK: false, Error: err.Error()}
		}
		if err := send(resp); err != nil {
			return
		}
	}
}

func (s *Server) execute(requestID uint32, req Request) (Response, error) {
	s.mu.RLock()
	handler := s.handlers[strings.ToLower(strings.TrimSpace(req.Type))]
	s.mu.RUnlock()
	if handler == nil {
		return Response{}, errors.New("unknown realtime command")
	}

	ctx, cancel := context.WithTimeout(context.Background(), s.cfg.RequestTimeout)
	defer cancel()

	var resp Response
	err := s.pool.Submit(ctx, func(ctx context.Context) error {
		var err error
		resp, err = handler(ctx, req)
		return err
	})
	if err != nil {
		return Response{}, err
	}
	resp.RequestID = requestID
	if resp.Type == "" {
		resp.Type = req.Type + "_result"
	}
	return resp, nil
}

func computeDigest(payload string, rounds int) string {
	sum := sha256.Sum256([]byte(payload))
	for i := 1; i < rounds; i++ {
		sum = sha256.Sum256(sum[:])
	}
	return hex.EncodeToString(sum[:])
}
