package main

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
	"github.com/monstercameron/GoWebFrameWire/interop/ingress/shared"
)

func TestGRPCProbeHandlerHTTP2Trailers(t *testing.T) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(grpcProbeHandler))
	server.EnableHTTP2 = true
	server.StartTLS()
	t.Cleanup(server.Close)
	checkNativeUnary(t, server)
}

func checkNativeUnary(t *testing.T, server *httptest.Server) {
	t.Helper()
	codec := shared.Codec()
	request, err := codec.Marshal(&shared.Message{Text: "typed-browser-request"})
	if err != nil {
		t.Fatal(err)
	}
	framed, err := grpcws.EncodeLPM(request, false)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+shared.Path, bytes.NewReader(framed))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/grpc")
	req.Header.Set("Te", "trailers")
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := resp.Body.Close(); err != nil {
			t.Errorf("response body close error: %v", err)
		}
	})
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.ProtoMajor != 2 {
		t.Fatalf("got HTTP protocol %q, want HTTP/2", resp.Proto)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("got HTTP status %d, want %d", resp.StatusCode, http.StatusOK)
	}
	if got := resp.Trailer.Get("Grpc-Status"); got != strconv.Itoa(int(grpcws.OK)) {
		t.Fatalf("got grpc-status trailer %q, want %q", got, strconv.Itoa(int(grpcws.OK)))
	}
	if got := resp.Trailer.Get("Probe-Result"); got != "typed-unary-ok" {
		t.Fatalf("got Probe-Result trailer %q, want %q", got, "typed-unary-ok")
	}
	decoded, compressed, consumed, err := grpcws.DecodeLPM(body, grpcws.DefaultMaxMessageBytes)
	if err != nil {
		t.Fatal(err)
	}
	if compressed || consumed != len(body) {
		t.Fatalf("got compressed=%v consumed=%d body length=%d, want uncompressed complete message", compressed, consumed, len(body))
	}
	got, err := codec.Unmarshal(decoded)
	if err != nil {
		t.Fatal(err)
	}
	if got.Text != "typed-browser-response" {
		t.Fatalf("got typed response %q, want %q", got.Text, "typed-browser-response")
	}
}

func TestInvalidUpstreamStatusNeverCommitsBrowserData(t *testing.T) {
	for _, tc := range []struct {
		name     string
		statuses []string
	}{
		{"missing", nil}, {"empty", []string{""}}, {"duplicate", []string{"0", "0"}},
		{"malformed", []string{"OK"}}, {"noncanonical", []string{"00"}}, {"failed", []string{"7"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			encode := func(text string) []byte {
				raw, err := shared.Codec().Marshal(&shared.Message{Text: text})
				if err != nil {
					t.Fatal(err)
				}
				frame, err := grpcws.EncodeLPM(raw, false)
				if err != nil {
					t.Fatal(err)
				}
				return frame
			}
			body := encode("typed-browser-response")
			peer := probeServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/grpc")
				w.Header().Add("Trailer", "Grpc-Status")
				w.Header().Add("Trailer", "Probe-Result")
				if _, err := w.Write(body); err != nil {
					t.Error(err)
					return
				}
				w.Header().Set("Probe-Result", "typed-unary-ok")
				for _, status := range tc.statuses {
					w.Header().Add("Grpc-Status", status)
				}
			}), true)
			w := httptest.NewRecorder()
			err := invokeGRPCUnary(t.Context(), w, http.NewResponseController(w), peer.Client(), peer.URL, 1, shared.Path, encode("typed-browser-request"))
			if err == nil || w.Flushed || w.Body.Len() != 0 {
				t.Fatalf("status %q got err=%v, flushed=%t, body=%d bytes", tc.statuses, err, w.Flushed, w.Body.Len())
			}
		})
	}
}
