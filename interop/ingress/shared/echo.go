// Package shared declares the portable request, response and method used by
// both the Wasm client and the loopback service.
package shared

import (
	"encoding/binary"
	"errors"

	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
)

// Path is the full unary method name.
const Path = "/probe.v1.Echo/Unary"

// Message carries one length-prefixed string in the fixture's binary format.
type Message struct{ Text string }

// MarshalBinary encodes a two-byte length followed by the UTF-8 text.
func (m *Message) MarshalBinary() ([]byte, error) {
	if m == nil || len(m.Text) > 65535 {
		return nil, errors.New("invalid probe message")
	}
	b := make([]byte, 2+len(m.Text))
	binary.BigEndian.PutUint16(b, uint16(len(m.Text)))
	copy(b[2:], m.Text)
	return b, nil
}

// UnmarshalBinary requires exactly one complete message.
func (m *Message) UnmarshalBinary(b []byte) error {
	if len(b) < 2 || int(binary.BigEndian.Uint16(b)) != len(b)-2 {
		return errors.New("invalid probe message length")
	}
	m.Text = string(b[2:])
	return nil
}

// Codec returns the Werks codec for this fixture.
func Codec() grpcws.BinaryCodec[*Message] { return grpcws.NewBinaryStructCodec[Message, *Message]() }

// Unary constructs the shared unary descriptor.
func Unary() (grpcws.Method[*Message, *Message], error) {
	return grpcws.NewMethod(Path, grpcws.UnaryMode, Codec(), Codec())
}
