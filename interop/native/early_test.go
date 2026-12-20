package native

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
)

const (
	earlyReplyMethod = "/interop.Early/Reply"
	otherCallMethod  = "/interop.Early/Other"
)

func TestGRPCWSEarlyServerReplyPreservesStatusAndSocket(t *testing.T) {
	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	upstream := &http.Server{
		Protocols: &protocols,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/grpc")
			w.Header().Add("Trailer", "Grpc-Status")
			w.WriteHeader(http.StatusOK)
			response, err := grpcws.EncodeLPM([]byte("early response"), false)
			if err != nil {
				t.Errorf("encode response: %v", err)
				return
			}
			if _, err := w.Write(response); err != nil {
				t.Errorf("write response: %v", err)
				return
			}
			if r.URL.Path == earlyReplyMethod {
				w.Header().Set("Grpc-Status", "14")
				return
			}
			w.Header().Set("Grpc-Status", "0")
		}),
	}
	done := make(chan error, 1)
	go func() { done <- upstream.Serve(listener) }()
	t.Cleanup(func() {
		if err := upstream.Close(); err != nil {
			t.Error(err)
		}
		if err := <-done; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("serve returned %v, want server closed", err)
		}
	})

	proxy := grpcws.NewUpstreamProxy("http://"+listener.Addr().String(), nil)
	front := httptest.NewServer(proxy)
	t.Cleanup(front.Close)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, err := grpcws.Dial(ctx, "ws"+strings.TrimPrefix(front.URL, "http")+"/_fw/grpc-ws")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })

	// The bidirectional call sends no request and never half-closes. The HTTP/2
	// upstream answers as soon as it sees the request headers, so the response
	// and status arrive while the public client stream is still open for sends.
	stream, err := grpcws.OpenBidiStream(ctx, client, earlyReplyMethod, grpcws.RawBytesCodec{}, grpcws.StringCodec{})
	if err != nil {
		t.Fatalf("OpenBidiStream err = %v, want early response stream", err)
	}
	defer func() { _ = stream.Close() }()
	if got, err := stream.Recv(); err != nil || got != "early response" {
		t.Fatalf("first Recv = (%q, %v), want (early response, nil)", got, err)
	}
	_, err = stream.Recv()
	var terminal *grpcws.Status
	if !errors.As(err, &terminal) || terminal.Code != grpcws.Unavailable {
		t.Fatalf("terminal Recv err = %v, want gRPC Unavailable", err)
	}

	got, err := grpcws.Unary(ctx, client, otherCallMethod, []byte("other request"), grpcws.RawBytesCodec{}, grpcws.StringCodec{})
	if err != nil {
		t.Fatalf("unrelated call after early reply err = %v, want nil", err)
	}
	if got != "early response" {
		t.Fatalf("unrelated call response = %q, want %q", got, "early response")
	}
}
