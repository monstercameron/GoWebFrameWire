//go:build !js || !wasm

package socket

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"sync"
	"unicode/utf8"

	"github.com/coder/websocket"
)

func acceptExtended(w http.ResponseWriter, r *http.Request, subprotocol string, limit int64) (*extendedConn, error) {
	if r.ProtoMajor != 2 || r.Method != http.MethodConnect || extendedProtocol(r) != "websocket" || r.Header.Get("Sec-WebSocket-Version") != "13" {
		http.Error(w, "invalid WebSocket Extended CONNECT handshake", http.StatusBadRequest)
		return nil, errors.New("invalid Extended CONNECT WebSocket handshake")
	}
	controller := http.NewResponseController(w)
	if err := controller.EnableFullDuplex(); err != nil {
		http.Error(w, "Extended CONNECT full duplex unavailable", http.StatusNotImplemented)
		return nil, err
	}
	w.Header().Set("Sec-WebSocket-Protocol", subprotocol)
	w.WriteHeader(http.StatusOK)
	if err := controller.Flush(); err != nil {
		return nil, err
	}
	return &extendedConn{body: r.Body, writer: w, controller: controller, protocol: subprotocol, limit: limit}, nil
}

// extendedConn carries RFC 6455 frames over an RFC 8441 HTTP/2 stream.
type extendedConn struct {
	body       io.ReadCloser
	writer     http.ResponseWriter
	controller *http.ResponseController
	protocol   string
	limit      int64
	writeMu    sync.Mutex
	fragment   bytes.Buffer
	fragmentOp byte
	closed     bool
}

func (c *extendedConn) Subprotocol() string { return c.protocol }

func (c *extendedConn) Read(ctx context.Context) (websocket.MessageType, []byte, error) {
	for {
		if err := ctx.Err(); err != nil {
			return 0, nil, err
		}
		var header [2]byte
		if _, err := io.ReadFull(c.body, header[:]); err != nil {
			return 0, nil, err
		}
		fin, opcode := header[0]&0x80 != 0, header[0]&0x0f
		if header[0]&0x70 != 0 || header[1]&0x80 == 0 {
			return 0, nil, errors.New("invalid WebSocket frame flags")
		}
		length := uint64(header[1] & 0x7f)
		if length == 126 {
			var raw [2]byte
			if _, err := io.ReadFull(c.body, raw[:]); err != nil {
				return 0, nil, err
			}
			length = uint64(binary.BigEndian.Uint16(raw[:]))
			if length < 126 {
				return 0, nil, errors.New("non-canonical WebSocket frame length")
			}
		} else if length == 127 {
			var raw [8]byte
			if _, err := io.ReadFull(c.body, raw[:]); err != nil {
				return 0, nil, err
			}
			length = binary.BigEndian.Uint64(raw[:])
			if length>>63 != 0 || length <= 0xffff {
				return 0, nil, errors.New("invalid WebSocket frame length")
			}
		}
		control := opcode >= 8
		if length > uint64(c.limit) || control && (!fin || length > 125) {
			_ = c.Close(websocket.StatusMessageTooBig, "message too large")
			return 0, nil, errors.New("WebSocket message exceeds configured limit")
		}
		var mask [4]byte
		if _, err := io.ReadFull(c.body, mask[:]); err != nil {
			return 0, nil, err
		}
		payload := make([]byte, int(length))
		if _, err := io.ReadFull(c.body, payload); err != nil {
			return 0, nil, err
		}
		for i := range payload {
			payload[i] ^= mask[i&3]
		}
		if control {
			switch opcode {
			case 8:
				if len(payload) == 1 {
					return 0, nil, errors.New("invalid WebSocket close payload")
				}
				_ = c.Close(websocket.StatusNormalClosure, "")
				return 0, nil, io.EOF
			case 9:
				if err := c.writeFrame(10, payload); err != nil {
					return 0, nil, err
				}
			case 10:
			default:
				return 0, nil, errors.New("unknown WebSocket control opcode")
			}
			continue
		}
		switch opcode {
		case 1, 2:
			if c.fragmentOp != 0 {
				return 0, nil, errors.New("nested WebSocket message")
			}
			c.fragmentOp = opcode
			c.fragment.Reset()
		case 0:
			if c.fragmentOp == 0 {
				return 0, nil, errors.New("unexpected WebSocket continuation")
			}
		default:
			return 0, nil, errors.New("unknown WebSocket data opcode")
		}
		if int64(c.fragment.Len())+int64(len(payload)) > c.limit {
			_ = c.Close(websocket.StatusMessageTooBig, "message too large")
			return 0, nil, errors.New("WebSocket message exceeds configured limit")
		}
		_, _ = c.fragment.Write(payload)
		if !fin {
			continue
		}
		op := c.fragmentOp
		message := append([]byte(nil), c.fragment.Bytes()...)
		c.fragmentOp = 0
		c.fragment.Reset()
		if op == 1 && !utf8.Valid(message) {
			return 0, nil, errors.New("invalid UTF-8 in WebSocket text message")
		}
		if op == 1 {
			return websocket.MessageText, message, nil
		}
		return websocket.MessageBinary, message, nil
	}
}

func (c *extendedConn) Write(ctx context.Context, kind websocket.MessageType, payload []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if int64(len(payload)) > c.limit {
		return errors.New("WebSocket message exceeds configured limit")
	}
	opcode := byte(2)
	if kind == websocket.MessageText {
		if !utf8.Valid(payload) {
			return errors.New("invalid UTF-8 in WebSocket text message")
		}
		opcode = 1
	} else if kind != websocket.MessageBinary {
		return errors.New("invalid WebSocket message type")
	}
	return c.writeFrame(opcode, payload)
}

func (c *extendedConn) Close(code websocket.StatusCode, reason string) error {
	if len(reason) > 123 || !utf8.ValidString(reason) {
		return errors.New("invalid WebSocket close reason")
	}
	payload := make([]byte, 2+len(reason))
	binary.BigEndian.PutUint16(payload[:2], uint16(code))
	copy(payload[2:], reason)
	err := c.writeFrame(8, payload)
	_ = c.body.Close()
	return err
}

func (c *extendedConn) CloseNow() error {
	c.writeMu.Lock()
	c.closed = true
	c.writeMu.Unlock()
	return c.body.Close()
}

func (c *extendedConn) writeFrame(opcode byte, payload []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closed {
		return net.ErrClosed
	}
	if opcode >= 8 && len(payload) > 125 {
		return errors.New("WebSocket control frame too large")
	}
	var frame bytes.Buffer
	frame.WriteByte(0x80 | opcode)
	switch n := len(payload); {
	case n < 126:
		frame.WriteByte(byte(n))
	case uint64(n) <= 0xffff:
		frame.WriteByte(126)
		var raw [2]byte
		binary.BigEndian.PutUint16(raw[:], uint16(n))
		frame.Write(raw[:])
	default:
		frame.WriteByte(127)
		var raw [8]byte
		binary.BigEndian.PutUint64(raw[:], uint64(n))
		frame.Write(raw[:])
	}
	frame.Write(payload)
	if _, err := c.writer.Write(frame.Bytes()); err != nil {
		return err
	}
	if err := c.controller.Flush(); err != nil {
		return err
	}
	if opcode == 8 {
		c.closed = true
	}
	return nil
}
