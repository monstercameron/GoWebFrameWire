package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWire/interop/ingress/shared"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	grpctesting "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// Credentials accepted by the backend. The bridge delegates the first one;
// the native client sends the second directly.
const (
	delegatedCredential = "Bearer delegated-browser"
	nativeCredential    = "Bearer native-client"
)

// backend is an independent gRPC TestService served by grpc-go over TLS
// HTTP/2. It counts accepted connections, entered handlers and effects, and it
// can be stopped and restarted on the same address.
type backend struct {
	tlsConf  *tls.Config
	addr     string
	inFlight chan struct{}

	dials     atomic.Int64 // accepted TCP connections
	entries   atomic.Int64 // RPC handlers entered after the interceptor
	rejected  atomic.Int64 // calls refused for a credential other than the bridge's or native's
	effects   atomic.Int64 // hold handler entries (a side effect)
	floodSent atomic.Int64 // flood messages written to the transport

	revokeOpen  chan struct{} // signaled after the revoke stream's first message
	revokeSent  atomic.Int64  // revoke messages written to the transport
	revokeEnded atomic.Bool   // the revoke stream ended by a send error, not by finishing
	sentAtStop  atomic.Int64  // revokeSent when the test saw RevokeSession return

	mu      sync.Mutex
	srv     *grpc.Server
	calls   map[string]int // "caller method" -> handler entries
	stopped bool
}

type countingListener struct {
	net.Listener
	dials *atomic.Int64
}

func (l countingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err == nil {
		l.dials.Add(1)
	}
	return conn, err
}

// startBackend listens on loopback and serves until the test ends.
func startBackend(t *testing.T, cert tls.Certificate) *backend {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	b := &backend{
		tlsConf:    &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12},
		addr:       ln.Addr().String(),
		inFlight:   make(chan struct{}, 1),
		revokeOpen: make(chan struct{}, 1),
		calls:      make(map[string]int),
	}
	b.serve(t, ln)
	t.Cleanup(func() {
		b.mu.Lock()
		srv := b.srv
		b.stopped = true
		b.mu.Unlock()
		if srv != nil {
			srv.Stop()
		}
	})
	return b
}

func (b *backend) serve(t *testing.T, ln net.Listener) {
	t.Helper()
	srv := grpc.NewServer(
		grpc.Creds(credentials.NewTLS(b.tlsConf)),
		grpc.ChainUnaryInterceptor(b.unaryAuth),
		grpc.ChainStreamInterceptor(b.streamAuth),
	)
	grpctesting.RegisterTestServiceServer(srv, probeService{b: b})
	b.mu.Lock()
	b.srv = srv
	b.mu.Unlock()
	go func() {
		if err := srv.Serve(countingListener{Listener: ln, dials: &b.dials}); err != nil && !b.isStopped() {
			t.Errorf("backend serve: %v", err)
		}
	}()
}

func (b *backend) isStopped() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.stopped
}

// restart stops the running server, cancelling its handlers, and starts a new
// server on the same address. Connections from the bridge are gone afterwards.
func (b *backend) restart(t *testing.T) {
	t.Helper()
	b.mu.Lock()
	old := b.srv
	b.mu.Unlock()
	old.Stop()
	var ln net.Listener
	var err error
	for range 50 {
		ln, err = net.Listen("tcp", b.addr)
		if err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Errorf("relisten backend: %v", err)
		return
	}
	b.serve(t, ln)
}

func (b *backend) count(caller, method string) {
	b.mu.Lock()
	b.calls[caller+" "+method]++
	b.mu.Unlock()
}

// callCount returns handler entries for a caller class and method.
func (b *backend) callCount(caller, method string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.calls[caller+" "+method]
}

// authorize requires HTTP/2 transport and exactly one accepted credential.
// It reports the credential class and counts refusals.
func (b *backend) authorize(ctx context.Context) (string, error) {
	if proto := negotiatedProtocol(ctx); proto != "h2" {
		b.rejected.Add(1)
		return "", status.Errorf(codes.FailedPrecondition, "backend requires h2, got %q", proto)
	}
	md, _ := metadata.FromIncomingContext(ctx)
	values := md.Get("authorization")
	if len(values) == 1 {
		switch values[0] {
		case delegatedCredential:
			return "delegated", nil
		case nativeCredential:
			return "native", nil
		}
	}
	b.rejected.Add(1)
	return "", status.Error(codes.Unauthenticated, "unexpected credential")
}

func (b *backend) unaryAuth(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	caller, err := b.authorize(ctx)
	if err != nil {
		return nil, err
	}
	b.entries.Add(1)
	b.count(caller, info.FullMethod)
	return handler(ctx, req)
}

func (b *backend) streamAuth(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	caller, err := b.authorize(stream.Context())
	if err != nil {
		return err
	}
	b.entries.Add(1)
	b.count(caller, info.FullMethod)
	return handler(srv, stream)
}

// probeService implements the four RPC modes plus the hold method. Every
// method sets a trailer so that metadata can be compared across clients.
type probeService struct {
	grpctesting.UnimplementedTestServiceServer
	b *backend
}

func (s probeService) UnaryCall(ctx context.Context, req *grpctesting.SimpleRequest) (*grpctesting.SimpleResponse, error) {
	setTrailer(ctx, "x-probe-trailer", "unary", shared.SeenTagTrailer, seenTag(ctx))
	if st := req.GetResponseStatus(); st.GetCode() != 0 {
		stat, err := status.New(codes.Code(st.GetCode()), st.GetMessage()).WithDetails(&grpctesting.Payload{Body: []byte(shared.NonOKDetail)})
		if err != nil {
			return nil, err
		}
		return nil, stat.Err()
	}
	msg := shared.UnaryMessage(string(req.GetPayload().GetBody()), seenTag(ctx))
	return &grpctesting.SimpleResponse{Payload: &grpctesting.Payload{Body: []byte(msg)}}, nil
}

// CacheableUnaryCall is the hold method. A hold call increments the effect
// counter once and then waits until the backend restarts.
func (s probeService) CacheableUnaryCall(ctx context.Context, req *grpctesting.SimpleRequest) (*grpctesting.SimpleResponse, error) {
	if string(req.GetPayload().GetBody()) != shared.HoldTag {
		return s.UnaryCall(ctx, req)
	}
	s.b.effects.Add(1)
	select {
	case s.b.inFlight <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return nil, status.Error(codes.Aborted, "held call interrupted")
}

func (s probeService) EmptyCall(context.Context, *grpctesting.Empty) (*grpctesting.Empty, error) {
	return &grpctesting.Empty{}, nil
}

// seenTag returns the application metadata value the backend received, or
// "missing" when the key did not arrive.
func seenTag(ctx context.Context) string {
	md, _ := metadata.FromIncomingContext(ctx)
	if v := md.Get(shared.MetadataKey); len(v) == 1 {
		return v[0]
	}
	return "missing"
}

func (s probeService) StreamingOutputCall(req *grpctesting.StreamingOutputCallRequest, stream grpc.ServerStreamingServer[grpctesting.StreamingOutputCallResponse]) error {
	tag := string(req.GetPayload().GetBody())
	if tag == shared.RevokeTag {
		return s.revokeStream(stream)
	}
	for i, p := range req.GetResponseParameters() {
		body := []byte(fmt.Sprintf("%s:%d", tag, i))
		if pad := int(p.GetSize()) - len(body); pad > 0 {
			body = append(body, bytes.Repeat([]byte{'x'}, pad)...)
		}
		if err := stream.Send(&grpctesting.StreamingOutputCallResponse{Payload: &grpctesting.Payload{Body: body}}); err != nil {
			return err
		}
		if tag == shared.FloodTag {
			s.b.floodSent.Add(1)
		}
	}
	stream.SetTrailer(metadata.Pairs("x-probe-trailer", "server-stream:"+tag, shared.SeenTagTrailer, seenTag(stream.Context())))
	return nil
}

// revokeSignalAt is the message index after which the test revokes the grant.
const revokeSignalAt = 20

// revokeStream sends one message every few milliseconds until the bridge closes
// the call. It signals the test after the first message, so the revocation hits
// an open stream.
func (s probeService) revokeStream(stream grpc.ServerStreamingServer[grpctesting.StreamingOutputCallResponse]) error {
	for i := range 5000 {
		if err := stream.Send(&grpctesting.StreamingOutputCallResponse{Payload: &grpctesting.Payload{Body: []byte(fmt.Sprintf("rev:%d", i))}}); err != nil {
			s.b.revokeEnded.Store(true)
			return err
		}
		s.b.revokeSent.Add(1)
		// Signal after a few messages so the browser has received some before the
		// revocation. Signalling on the first message races the socket close.
		if i == revokeSignalAt {
			select {
			case s.b.revokeOpen <- struct{}{}:
			default:
			}
		}
		select {
		case <-stream.Context().Done():
			s.b.revokeEnded.Store(true)
			return stream.Context().Err()
		case <-time.After(2 * time.Millisecond):
		}
	}
	return nil
}

func (s probeService) StreamingInputCall(stream grpc.ClientStreamingServer[grpctesting.StreamingInputCallRequest, grpctesting.StreamingInputCallResponse]) error {
	var total int32
	for {
		req, err := stream.Recv()
		if err == io.EOF {
			stream.SetTrailer(metadata.Pairs("x-probe-trailer", "client-stream", shared.SeenTagTrailer, seenTag(stream.Context())))
			return stream.SendAndClose(&grpctesting.StreamingInputCallResponse{AggregatedPayloadSize: total})
		}
		if err != nil {
			return err
		}
		total += int32(len(req.GetPayload().GetBody()))
	}
}

func (s probeService) FullDuplexCall(stream grpc.BidiStreamingServer[grpctesting.StreamingOutputCallRequest, grpctesting.StreamingOutputCallResponse]) error {
	for {
		req, err := stream.Recv()
		if err == io.EOF {
			stream.SetTrailer(metadata.Pairs("x-probe-trailer", "bidi", shared.SeenTagTrailer, seenTag(stream.Context())))
			return nil
		}
		if err != nil {
			return err
		}
		body := "echo:" + string(req.GetPayload().GetBody())
		if err := stream.Send(&grpctesting.StreamingOutputCallResponse{Payload: &grpctesting.Payload{Body: []byte(body)}}); err != nil {
			return err
		}
	}
}

// setTrailer sets the trailer key/value pairs on the call in ctx. SetTrailer
// fails only outside a registered gRPC handler, so the error is discarded.
func setTrailer(ctx context.Context, kv ...string) {
	_ = grpc.SetTrailer(ctx, metadata.Pairs(kv...))
}

// negotiatedProtocol reports the ALPN protocol of the connection that carried
// the call. Every call that reaches the backend must report "h2".
func negotiatedProtocol(ctx context.Context) string {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return ""
	}
	info, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok {
		return ""
	}
	return info.State.NegotiatedProtocol
}
