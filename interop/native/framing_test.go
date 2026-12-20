package native

import (
	"bytes"
	"encoding/hex"
	"testing"

	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
)

func TestPinnedGRPCWSFrameKnownBytes(t *testing.T) {
	metadata := grpcws.Metadata{"trace": {"abc"}}
	openPayload, err := grpcws.EncodeOpenPayload(grpcws.OpenPayload{
		Method:     "/x/y",
		DeadlineMs: 2,
		Metadata:   metadata,
	})
	if err != nil {
		t.Fatal(err)
	}
	dataPayload, err := grpcws.EncodeLPM([]byte{0, 0xff}, false)
	if err != nil {
		t.Fatal(err)
	}
	trailerPayload, err := grpcws.EncodeTrailersPayload(grpcws.TrailersPayload{
		Code:     grpcws.InvalidArgument,
		Message:  "bad",
		Trailers: metadata,
	})
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name  string
		frame grpcws.Frame
		wire  string
	}{
		{
			name:  "open with method deadline and metadata",
			frame: grpcws.Frame{StreamID: 1, Type: grpcws.FrameOpen, Payload: openPayload},
			wire:  "0000000101000000001e00042f782f79000000000000000200010005747261636500010003616263",
		},
		{
			name:  "data with uncompressed LPM",
			frame: grpcws.Frame{StreamID: 0x01020304, Type: grpcws.FrameData, Payload: dataPayload},
			wire:  "01020304020000000007000000000200ff",
		},
		{
			name:  "half close",
			frame: grpcws.Frame{StreamID: 7, Type: grpcws.FrameHalfClose},
			wire:  "00000007030000000000",
		},
		{
			name:  "trailers with status message and metadata",
			frame: grpcws.Frame{StreamID: 9, Type: grpcws.FrameTrailers, Payload: trailerPayload},
			wire:  "0000000904000000001900000003000362616400010005747261636500010003616263",
		},
		{
			name:  "reset",
			frame: grpcws.Frame{StreamID: 11, Type: grpcws.FrameReset, Payload: grpcws.EncodeResetPayload(grpcws.Canceled)},
			wire:  "0000000b05000000000400000001",
		},
		{
			name:  "ping",
			frame: grpcws.Frame{Type: grpcws.FramePing, Payload: []byte("hi")},
			wire:  "000000000600000000026869",
		},
		{
			name:  "pong",
			frame: grpcws.Frame{Type: grpcws.FramePong, Payload: []byte("hi")},
			wire:  "000000000700000000026869",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			want, err := hex.DecodeString(tt.wire)
			if err != nil {
				t.Fatal(err)
			}
			got, err := grpcws.EncodeFrame(tt.frame)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("got %x, want %x", got, want)
			}
			decoded, err := grpcws.DecodeFrame(want, 1024)
			if err != nil {
				t.Fatal(err)
			}
			if decoded.StreamID != tt.frame.StreamID || decoded.Type != tt.frame.Type || decoded.Flags != tt.frame.Flags || !bytes.Equal(decoded.Payload, tt.frame.Payload) {
				t.Fatalf("got %#v, want %#v", decoded, tt.frame)
			}
		})
	}
}

func TestPinnedGRPCWSMetadataKnownBytes(t *testing.T) {
	const want = "00010005747261636500010003616263"
	encoded, err := grpcws.EncodeOpenPayload(grpcws.OpenPayload{
		Method:   "/x/y",
		Metadata: grpcws.Metadata{"Trace": {"abc"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	// The method prefix and zero deadline precede the independently fixed metadata bytes.
	if got, wantPrefix := hex.EncodeToString(encoded[:14]), "00042f782f790000000000000000"; got != wantPrefix {
		t.Fatalf("got Open prefix %s, want %s", got, wantPrefix)
	}
	if got := hex.EncodeToString(encoded[14:]); got != want {
		t.Fatalf("got metadata bytes %s, want %s", got, want)
	}
	decoded, err := grpcws.DecodeOpenPayload(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if got := decoded.Metadata["trace"]; len(got) != 1 || got[0] != "abc" {
		t.Fatalf("got metadata %v, want trace=[abc]", decoded.Metadata)
	}
}

func TestPinnedGRPCWSFrameMalformedLengthsAndFlags(t *testing.T) {
	valid := []byte{0, 0, 0, 1, byte(grpcws.FrameData), 0, 0, 0, 0, 1, 0}
	tooLarge := []byte{0, 0, 0, 1, byte(grpcws.FrameData), 0, 0, 0, 0, 2, 0, 0}
	tests := []struct {
		name       string
		wire       []byte
		maxPayload int
		wantError  bool
	}{
		{name: "truncated header", wire: valid[:9], maxPayload: 16, wantError: true},
		{name: "declared payload truncated", wire: valid[:10], maxPayload: 16, wantError: true},
		{name: "trailing byte", wire: append(bytes.Clone(valid), 1), maxPayload: 16, wantError: true},
		{name: "over payload limit", wire: tooLarge, maxPayload: 1, wantError: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := grpcws.DecodeFrame(tt.wire, tt.maxPayload)
			if (err != nil) != tt.wantError {
				t.Fatalf("got error %v, wantError %t", err, tt.wantError)
			}
		})
	}
	if _, err := grpcws.DecodeFrame(valid, 0); err != nil {
		t.Fatalf("got default-limit decode error %v, want success", err)
	}
	if _, err := grpcws.DecodeFrame(valid, -1); err != nil {
		t.Fatalf("got non-positive-limit decode error %v, want default limit", err)
	}

	// Werks v1.13.1's public frame codec preserves flags; it does not define or
	// enforce a v1 flag policy at this layer.
	flagged := bytes.Clone(valid)
	flagged[5] = 0xff
	decoded, err := grpcws.DecodeFrame(flagged, 16)
	if err != nil {
		t.Fatalf("got flagged frame error %v, want public codec to preserve flags", err)
	}
	if decoded.Flags != 0xff {
		t.Fatalf("got flags %02x, want preserved ff", decoded.Flags)
	}
}

func TestPinnedGRPCWSPayloadMalformedLengthsAndFlags(t *testing.T) {
	open := []byte{0, 4, '/', 'x', '/', 'y', 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}
	trailer := []byte{0, 0, 0, 3, 0, 3, 'b', 'a', 'd', 0, 1, 0, 5, 't', 'r', 'a', 'c', 'e', 0, 1, 0, 3, 'a', 'b', 'c'}
	for _, tt := range []struct {
		name string
		call func() error
	}{
		{name: "truncated Open deadline", call: func() error { _, err := grpcws.DecodeOpenPayload(open[:10]); return err }},
		{name: "truncated Open metadata", call: func() error { _, err := grpcws.DecodeOpenPayload(append(bytes.Clone(open[:14]), 0)); return err }},
		{name: "truncated trailer message", call: func() error { _, err := grpcws.DecodeTrailersPayload(trailer[:8]); return err }},
		{name: "truncated trailer metadata", call: func() error { _, err := grpcws.DecodeTrailersPayload(trailer[:len(trailer)-1]); return err }},
		{name: "invalid LPM compression flag", call: func() error { _, _, _, err := grpcws.DecodeLPM([]byte{2, 0, 0, 0, 0}, 16); return err }},
		{name: "truncated LPM header", call: func() error { _, _, _, err := grpcws.DecodeLPM([]byte{0, 0, 0, 0}, 16); return err }},
		{name: "truncated LPM body", call: func() error { _, _, _, err := grpcws.DecodeLPM([]byte{0, 0, 0, 0, 1}, 16); return err }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.call(); err == nil {
				t.Fatal("got nil error, want malformed payload rejection")
			}
		})
	}
}

func FuzzPinnedGRPCWSFramePayloadDecoders(f *testing.F) {
	f.Add([]byte{0, 0, 0, 1, byte(grpcws.FrameHalfClose), 0, 0, 0, 0, 0})
	f.Add([]byte{0, 0, 0, 1, byte(grpcws.FrameData), 0, 0, 0, 0, 1, 0})
	f.Add([]byte{0, 0, 0, 1, byte(grpcws.FrameData), 0, 0, 0, 0, 1, 2})
	f.Add([]byte{0, 4, '/', 'x', '/', 'y', 0, 0, 0, 0, 0, 0, 0, 0, 0, 0})
	f.Add([]byte{0, 0, 0, 3, 0, 3, 'b', 'a', 'd', 0, 0})
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = grpcws.DecodeFrame(data, 1<<20)
		_, _ = grpcws.DecodeOpenPayload(data)
		_, _ = grpcws.DecodeTrailersPayload(data)
		_, _, _, _ = grpcws.DecodeLPM(data, 1<<20)
	})
}
