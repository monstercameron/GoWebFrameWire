package main

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
)

func TestReadFrame(t *testing.T) {
	tests := []struct {
		name    string
		frame   []byte
		wantOp  byte
		wantMsg string
		wantErr string
	}{
		{
			name:    "masked short text frame",
			frame:   []byte{0x81, 0x83, 1, 2, 3, 4, 'b' ^ 1, 'y' ^ 2, 'e' ^ 3},
			wantOp:  1,
			wantMsg: "bye",
		},
		{
			name:    "extended length frame",
			frame:   append([]byte{0x82, 126, 0, 3}, 'a', 'b', 'c'),
			wantOp:  2,
			wantMsg: "abc",
		},
		{
			name:    "reject 64-bit length",
			frame:   []byte{0x81, 127},
			wantErr: "64-bit WebSocket frames are outside this probe",
		},
		{
			name:    "short frame header",
			frame:   []byte{0x81},
			wantErr: "EOF",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opcode, payload, err := readFrame(bufio.NewReader(bytes.NewReader(tt.frame)))
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("got error %v, want containing %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("readFrame() error = %v", err)
			}
			if opcode != tt.wantOp {
				t.Errorf("got opcode %d, want %d", opcode, tt.wantOp)
			}
			if got := string(payload); got != tt.wantMsg {
				t.Errorf("got payload %q, want %q", got, tt.wantMsg)
			}
		})
	}
}

func TestWriteFrame(t *testing.T) {
	var got bytes.Buffer
	if err := writeFrame(&got, 1, []byte("ok")); err != nil {
		t.Fatalf("writeFrame() error = %v", err)
	}
	if want := []byte{0x81, 2, 'o', 'k'}; !bytes.Equal(got.Bytes(), want) {
		t.Errorf("got frame %v, want %v", got.Bytes(), want)
	}
	if err := writeFrame(io.Discard, 1, bytes.Repeat([]byte{'x'}, 126)); err == nil {
		t.Fatal("writeFrame() error = nil, want oversized payload error")
	}
}

func TestWriteAllRejectsEmptyWrite(t *testing.T) {
	err := writeAll(zeroWriter{}, []byte("x"))
	if !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("got error %v, want %v", err, io.ErrShortWrite)
	}
}

type zeroWriter struct{}

func (zeroWriter) Write([]byte) (int, error) { return 0, nil }
