package realtimeplatform

import (
	"bufio"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

type Client struct {
	conn       net.Conn
	reader     *bufio.Reader
	writer     *bufio.Writer
	writeMu    sync.Mutex
	maxPayload int
	nextID     atomic.Uint32
}

func Dial(addr string, timeout time.Duration, maxPayload int) (*Client, Response, error) {
	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return nil, Response{}, err
	}
	client := &Client{
		conn:       conn,
		reader:     bufio.NewReader(conn),
		writer:     bufio.NewWriter(conn),
		maxPayload: maxPayload,
	}
	frame, err := ReadBinaryFrame(client.reader, maxPayload)
	if err != nil {
		_ = conn.Close()
		return nil, Response{}, err
	}
	hello, err := UnmarshalResponse(frame.Payload)
	if err != nil {
		_ = conn.Close()
		return nil, Response{}, err
	}
	return client, hello, nil
}

func (c *Client) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	return c.conn.Close()
}

func (c *Client) Do(req Request) (Response, error) {
	requestID := c.nextID.Add(1)
	payload, err := MarshalRequest(req)
	if err != nil {
		return Response{}, err
	}

	c.writeMu.Lock()
	err = WriteBinaryFrame(c.writer, BinaryFrame{
		RequestID: requestID,
		Payload:   payload,
	})
	c.writeMu.Unlock()
	if err != nil {
		return Response{}, err
	}

	frame, err := ReadBinaryFrame(c.reader, c.maxPayload)
	if err != nil {
		return Response{}, err
	}
	return UnmarshalResponse(frame.Payload)
}
