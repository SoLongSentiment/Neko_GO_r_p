package realtimeplatform

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
)

const (
	binaryWireMagic      uint16 = 0x5254
	binaryWireVersion    byte   = 1
	binaryWireHeaderSize        = 12
)

var ErrInvalidBinaryFrame = errors.New("invalid binary frame")

type BinaryFrame struct {
	RequestID uint32
	Payload   []byte
}

type Request struct {
	Type    string `json:"type"`
	Text    string `json:"text,omitempty"`
	Payload string `json:"payload,omitempty"`
	Rounds  int    `json:"rounds,omitempty"`
}

type Response struct {
	RequestID         uint32 `json:"request_id,omitempty"`
	Type              string `json:"type"`
	OK                bool   `json:"ok"`
	Error             string `json:"error,omitempty"`
	Message           string `json:"message,omitempty"`
	Text              string `json:"text,omitempty"`
	Digest            string `json:"digest,omitempty"`
	ActiveConnections int64  `json:"active_connections,omitempty"`
}

func ReadBinaryFrame(r *bufio.Reader, maxPayload int) (BinaryFrame, error) {
	var header [binaryWireHeaderSize]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return BinaryFrame{}, err
	}
	if binary.BigEndian.Uint16(header[0:2]) != binaryWireMagic || header[2] != binaryWireVersion {
		return BinaryFrame{}, ErrInvalidBinaryFrame
	}

	payloadLen := int(binary.BigEndian.Uint32(header[8:12]))
	if payloadLen < 0 || payloadLen > maxPayload {
		return BinaryFrame{}, ErrInvalidBinaryFrame
	}

	frame := BinaryFrame{RequestID: binary.BigEndian.Uint32(header[4:8])}
	if payloadLen == 0 {
		return frame, nil
	}
	frame.Payload = make([]byte, payloadLen)
	if _, err := io.ReadFull(r, frame.Payload); err != nil {
		return BinaryFrame{}, err
	}
	return frame, nil
}

func WriteBinaryFrame(w *bufio.Writer, frame BinaryFrame) error {
	var header [binaryWireHeaderSize]byte
	binary.BigEndian.PutUint16(header[0:2], binaryWireMagic)
	header[2] = binaryWireVersion
	binary.BigEndian.PutUint32(header[4:8], frame.RequestID)
	binary.BigEndian.PutUint32(header[8:12], uint32(len(frame.Payload)))
	if _, err := w.Write(header[:]); err != nil {
		return err
	}
	if len(frame.Payload) > 0 {
		if _, err := w.Write(frame.Payload); err != nil {
			return err
		}
	}
	return w.Flush()
}

func MarshalRequest(req Request) ([]byte, error) {
	return json.Marshal(req)
}

func UnmarshalRequest(payload []byte) (Request, error) {
	var req Request
	if err := json.Unmarshal(payload, &req); err != nil {
		return Request{}, err
	}
	if req.Type == "" {
		return Request{}, errors.New("request type is required")
	}
	return req, nil
}

func MarshalResponse(resp Response) ([]byte, error) {
	return json.Marshal(resp)
}

func UnmarshalResponse(payload []byte) (Response, error) {
	var resp Response
	if err := json.Unmarshal(payload, &resp); err != nil {
		return Response{}, err
	}
	return resp, nil
}
