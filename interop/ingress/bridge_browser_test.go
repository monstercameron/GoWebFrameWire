package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/interop/ingress/shared"
	"github.com/monstercameron/GoWebFrameWire/tunnel"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	grpctesting "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	hopBrowserIngress = "browser-ingress"
	hopIngressWire    = "ingress-wire"
	bridgePath        = "/_fw/grpc-ws"
	// bridgeTimeout bounds one browser run. The restart case polls for up to
	// 20 seconds after the backend comes back.
	bridgeTimeout = 60 * time.Second
)

// TestBridgeBrowser drives a Wasm client in Chromium through the reference
// ingress (hop 1, HTTP/2 Extended CONNECT) into a wire.Server whose tunnel.Bridge
// (hop 2, HTTP/2 Extended CONNECT) calls an independent grpc-go TestService over
// TLS HTTP/2. A native grpc-go client calls the same service for comparison.
// Set WIRE_INGRESS_BROWSER=1 to run it.
func TestBridgeBrowser(t *testing.T) {
	if os.Getenv("WIRE_INGRESS_BROWSER") != "1" {
		t.Skip("set WIRE_INGRESS_BROWSER=1 to run Playwright Chromium")
	}
	baseline := runtime.NumGoroutine()
	t.Cleanup(func() { waitForGoroutines(t, baseline) })

	wasm := buildBridgeWasm(t)
	cert, err := loopbackCertificate()
	if err != nil {
		t.Fatal(err)
	}
	be := startBackend(t, cert)
	native := dialNative(t, be.addr, cert)
	nativeReport := runNativeReport(t, native)

	t.Run("bridge-run", func(t *testing.T) {
		run := runBridgeBrowser(t, be, wasm, "", "h2")
		if run.err != nil {
			t.Fatalf("browser run: %v", run.err)
		}
		if err := verifyHops(run.hops); err != nil {
			t.Fatalf("capture: %v", err)
		}
		t.Logf("capture: %+v", run.hops)
		if run.sockets != 1 {
			t.Fatalf("browser opened %d WebSockets, want 1 shared by all calls", run.sockets)
		}
		r := run.report
		for _, o := range []*shared.Outcome{&r.Unary, &r.ServerStream, &r.ClientStream, &r.Bidi, &r.NonOK} {
			*o = browserOutcome(*o)
		}
		compareOutcome(t, "unary", r.Unary, nativeReport.Unary, false)
		compareOutcome(t, "server stream", r.ServerStream, nativeReport.ServerStream, true)
		compareOutcome(t, "client stream", r.ClientStream, nativeReport.ClientStream, true)
		compareOutcome(t, "bidi", r.Bidi, nativeReport.Bidi, true)
		compareOutcome(t, "non-OK status", r.NonOK, nativeReport.NonOK, true)
		if r.NonOK.Code != uint32(codes.FailedPrecondition) || len(r.NonOK.Details) != 1 {
			t.Errorf("browser non-OK status got code=%d details=%d, want FAILED_PRECONDITION with one detail", r.NonOK.Code, len(r.NonOK.Details))
		}
		if len(nativeReport.NonOK.Details) == 0 {
			t.Errorf("native non-OK status has no details; the comparison proves nothing")
		}
		t.Run("early-data", func(t *testing.T) {
			if !r.Bidi.EarlyBeforeCloseSend {
				t.Fatalf("browser received the first bidi echo after CloseSend")
			}
		})
		t.Run("slow-reader", func(t *testing.T) {
			if r.SlowReaderUnary.Code != 0 || r.SlowReaderUnary.Error != "" || !slices.Equal(r.SlowReaderUnary.Messages, []string{shared.UnaryMessage("slow-reader", shared.MetadataValue)}) {
				t.Fatalf("unary on the same socket got %+v, want OK", r.SlowReaderUnary)
			}
			if be.floodSent.Load() == 0 {
				t.Fatalf("backend sent no flood messages; the stalled stream applied no pressure")
			}
			t.Logf("slow reader: backend wrote %d of %d flood messages while the browser never read; unary on the same socket %q", be.floodSent.Load(), shared.FloodMessages, r.SlowReaderUnary.Messages)
		})
		t.Run("restart", func(t *testing.T) {
			if r.Restart.Code == 0 || r.Restart.Error != "" {
				t.Errorf("call in flight at restart got %+v, want a non-OK gRPC status", r.Restart)
			}
			if got := be.effects.Load(); got != 1 {
				t.Errorf("hold handler effects = %d, want exactly 1 (no replay)", got)
			}
			if r.RestartRecovered.Code != 0 || r.RestartRecovered.Error != "" || !slices.Equal(r.RestartRecovered.Messages, []string{shared.UnaryMessage(shared.AfterRestartTag, shared.MetadataValue)}) {
				t.Errorf("first call after restart got %+v after %d attempts, want OK", r.RestartRecovered, r.RestartAttempts)
			}
			t.Logf("restart: in-flight status code=%d message=%q; recovered after %d attempt(s)", r.Restart.Code, r.Restart.Message, r.RestartAttempts)
		})
		t.Run("delegated-credential", func(t *testing.T) {
			if got := be.callCount("delegated", shared.UnaryMethod); got == 0 {
				t.Errorf("backend saw no delegated browser calls")
			}
			if got := be.callCount("native", shared.UnaryMethod); got == 0 {
				t.Errorf("backend saw no native calls")
			}
			// Every browser call must have carried exactly the delegated
			// credential. Any other value is refused and counted here.
			if got := be.rejected.Load(); got != 0 {
				t.Errorf("backend refused %d call(s) for an unexpected credential, want 0", got)
			}
		})
		t.Run("metadata", func(t *testing.T) {
			// The backend echoes the application key it received in the unary
			// message and in the trailer of every streaming and failing call.
			want := []string{shared.MetadataValue}
			for name, o := range map[string]shared.Outcome{"server stream": r.ServerStream, "client stream": r.ClientStream, "bidi": r.Bidi, "non-OK": r.NonOK} {
				if got := o.Trailers[shared.SeenTagTrailer]; !slices.Equal(got, want) {
					t.Errorf("%s browser backend saw %q, want %q", name, got, want)
				}
			}
			if !slices.Equal(r.Unary.Messages, []string{shared.UnaryMessage("hello", shared.MetadataValue)}) {
				t.Errorf("unary browser backend saw %q, want the metadata value", r.Unary.Messages)
			}
		})
	})

	t.Run("metadata-refused", func(t *testing.T) {
		before := be.entries.Load()
		run := runBridgeBrowser(t, be, wasm, "#metadata-refused", "h2")
		if run.err != nil {
			t.Fatalf("browser run: %v", run.err)
		}
		if err := verifyHops(run.hops); err != nil {
			t.Fatalf("capture: %v", err)
		}
		for name, o := range map[string]shared.Outcome{"allowlist": run.report.MetadataDenied, "caller authorization": run.report.AuthorizationDenied} {
			if o.Code != uint32(codes.PermissionDenied) || o.Message != "metadata is not allowed" {
				t.Errorf("%s got code=%d message=%q, want PermissionDenied at OPEN", name, o.Code, o.Message)
			}
		}
		if got := be.entries.Load() - before; got != 0 {
			t.Errorf("refused calls entered the backend %d time(s), want 0", got)
		}
		if got := be.rejected.Load(); got != 0 {
			t.Errorf("backend saw %d credential refusal(s), want 0: refused calls must not arrive", got)
		}
		if logged := run.logs.String(); strings.Contains(logged, "outcome=admitted") {
			t.Errorf("bridge admitted a refused call; logs:\n%s", logged)
		}
	})

	t.Run("revoke-open-stream", func(t *testing.T) {
		run := runBridgeBrowser(t, be, wasm, "#revoke", "h2")
		if err := verifyHops(run.hops); err != nil {
			t.Fatalf("capture: %v", err)
		}
		if run.err != nil {
			t.Fatalf("browser run: %v", run.err)
		}
		o := run.report.Revoked
		if o.Code == 0 && o.Error == "" {
			t.Fatalf("revoked stream ended OK; got messages %d", len(o.Messages))
		}
		if len(o.Messages) == 0 {
			t.Fatalf("stream delivered nothing before revocation; the revoke was not on an open stream")
		}
		// The backend keeps producing messages until the bridge drops the call. A
		// browser message indexed at or past the count sent when RevokeSession
		// returned could only arrive after the socket was closed.
		sent := be.sentAtStop.Load()
		last := 0
		if _, err := fmt.Sscanf(o.Messages[len(o.Messages)-1], "rev:%d", &last); err != nil {
			t.Fatalf("last message %q is not a revoke message: %v", o.Messages[len(o.Messages)-1], err)
		}
		if sent == 0 || int64(last) >= sent {
			t.Errorf("last delivered message index %d, produced by revocation %d", last, sent)
		}
		if !be.revokeEnded.Load() {
			t.Errorf("backend stream was not ended by the bridge: it ran to completion")
		}
		t.Logf("revoked: browser received %d message(s), last rev:%d; backend had produced %d; status code=%d message=%q error=%q", len(o.Messages), last, sent, o.Code, o.Message, o.Error)
	})

	t.Run("permissions", func(t *testing.T) {
		before := be.dials.Load()
		entriesBefore := be.entries.Load()
		run := runBridgeBrowser(t, be, wasm, "#permissions", "h2")
		if run.err != nil {
			t.Fatalf("browser run: %v", run.err)
		}
		if err := verifyHops(run.hops); err != nil {
			t.Fatalf("capture: %v", err)
		}
		if got := be.dials.Load() - before; got != 0 {
			t.Errorf("refused calls caused %d backend connection(s), want 0", got)
		}
		if got := be.callCount("delegated", shared.DeniedMethod) + be.callCount("native", shared.DeniedMethod); got != 0 {
			t.Errorf("denied method entered the backend %d time(s), want 0", got)
		}
		if got := be.callCount("delegated", shared.UnregisteredMethod) + be.callCount("native", shared.UnregisteredMethod); got != 0 {
			t.Errorf("unregistered method entered the backend %d time(s), want 0", got)
		}
		if got := be.entries.Load() - entriesBefore; got != 0 {
			t.Errorf("refused calls entered the backend %d time(s), want 0", got)
		}
		if run.report.Denied.Code != uint32(codes.PermissionDenied) {
			t.Errorf("denied method got %+v, want PermissionDenied at OPEN", run.report.Denied)
		}
		if run.report.Unregistered.Code != uint32(codes.Unimplemented) {
			t.Errorf("unregistered method got %+v, want Unimplemented at OPEN", run.report.Unregistered)
		}
		if want := `method=` + shared.DeniedMethod + ` outcome=denied`; !strings.Contains(run.logs.String(), want) {
			t.Errorf("bridge log lacks %q; logs:\n%s", want, run.logs.String())
		}
	})

	t.Run("http1-fallback-fails", func(t *testing.T) {
		run := runBridgeBrowser(t, be, wasm, "#permissions", "h1")
		if err := verifyHops(run.hops); err == nil {
			t.Fatalf("HTTP/1.1 fallback on the bridge hop passed the capture check; hops %+v", run.hops)
		} else {
			t.Logf("fallback rejected as required: %v", err)
		}
	})
}

// buildBridgeWasm compiles the scenario client into the test's temporary directory.
func buildBridgeWasm(t *testing.T) string {
	t.Helper()
	wasm := filepath.Join(t.TempDir(), "bridge.wasm")
	ctx, cancel := context.WithTimeout(t.Context(), 180*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "build", "-o", wasm, "./browserbridge")
	cmd.Env = append(os.Environ(), "GOOS=js", "GOARCH=wasm")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build bridge Wasm: %v\n%s", err, out)
	}
	return wasm
}

// bridgeRun is the result of one browser session through the production path.
type bridgeRun struct {
	report  shared.Report
	hops    []hopRecord
	sockets int
	logs    *syncBuffer
	err     error
}

// runBridgeBrowser starts the reference ingress and the Wire bridge for one
// session, then runs the Wasm scenario in Chromium. hop2 selects the transport
// on the ingress-to-Wire hop: "h2" is the requirement, "h1" is a negative control.
//
// The bridge is built with tunnel.New rather than wire.WithTunnel because only
// the Bridge exposes RevokeSession in the pinned Wire version. Wire's Server still authenticates the
// credential, through Server.Authenticate, exactly as its own Wrap does.
func runBridgeBrowser(t *testing.T, be *backend, wasm, hash, hop2 string) bridgeRun {
	t.Helper()
	hops := &hopRecorder{}
	logs := &syncBuffer{}
	var forwarder atomic.Value
	ingress := probeServer(t, hops.wrap(hopBrowserIngress, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler, ok := forwarder.Load().(http.Handler)
		if !ok {
			http.Error(w, "ingress not ready", http.StatusServiceUnavailable)
			return
		}
		handler.ServeHTTP(w, r)
	})), true)

	server, err := wire.New(wire.WithAuthenticator("wire-test", browserAuthenticator{}))
	if err != nil {
		t.Fatal(err)
	}
	// The bridge routes DeniedMethod but never authorizes it. Unregistered
	// methods have no route at all.
	allowed := map[string]bool{
		shared.UnaryMethod: true, shared.ServerStreamMethod: true, shared.ClientStreamMethod: true,
		shared.BidiMethod: true, shared.HoldMethod: true,
	}
	routes := map[string]string{shared.DeniedMethod: "https://" + be.addr}
	for m := range allowed {
		routes[m] = "https://" + be.addr
	}
	bridge, err := tunnel.New(tunnel.Config{
		Routes:         routes,
		AllowedOrigins: []string{ingress.URL},
		MetadataKeys:   []string{shared.MetadataKey},
		TLSConfig:      &tls.Config{RootCAs: bridgeRoots(be), MinVersion: tls.VersionTLS12},
		Authorize: func(_ context.Context, p identity.Principal, got string, _ grpcws.Metadata) identity.Outcome {
			if p.Tenant == "tenant-a" && allowed[got] {
				return identity.Allow()
			}
			return identity.Deny("")
		},
		Delegate: func(_ context.Context, p identity.Principal, got string, deadline time.Time) (string, error) {
			if p.Tenant != "tenant-a" || deadline.IsZero() || !allowed[got] {
				return "", errors.New("invalid browser delegation")
			}
			return "delegated-browser", nil
		},
		Logger: slog.New(slog.NewTextHandler(logs, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx := context.Background()
		if err := bridge.Drain(ctx); err != nil {
			t.Errorf("drain bridge: %v", err)
		}
		if err := server.Shutdown(ctx); err != nil {
			t.Errorf("shutdown Wire server: %v", err)
		}
	})

	front := probeServer(t, hops.wrap(hopIngressWire, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Set("Authorization", "Bearer browser-ingress")
		credential, err := identity.NewCredential(r.Header)
		if err != nil {
			http.Error(w, "authentication required", http.StatusUnauthorized)
			return
		}
		ctx, err := server.Authenticate(r.Context(), credential, "wire-test")
		if err != nil {
			http.Error(w, "authentication required", http.StatusUnauthorized)
			return
		}
		bridge.ServeHTTP(w, r.WithContext(ctx))
	})), true)

	roots := x509.NewCertPool()
	roots.AddCert(front.Certificate())
	client := probeClient(roots)
	t.Cleanup(client.CloseIdleConnections)
	forwarder.Store(ingressHandler(front.URL+bridgePath, hop2, client))

	// The backend restarts when the hold handler starts, and the bridge's
	// sessions are revoked when the revoke stream opens. Each happens only in
	// its own run, so the goroutine ends when the browser run does.
	done := make(chan struct{})
	var hooks sync.WaitGroup
	hooks.Add(1)
	go func() {
		defer hooks.Done()
		select {
		case <-be.inFlight:
			be.restart(t)
		case <-be.revokeOpen:
			bridge.RevokeSession(bridgeGrantID, bridgeGrantRevision)
			be.sentAtStop.Store(be.revokeSent.Load())
		case <-done:
		}
	}()
	defer func() {
		close(done)
		hooks.Wait()
	}()

	ctx, cancel := context.WithTimeout(t.Context(), bridgeTimeout+30*time.Second)
	defer cancel()
	pin := sha256.Sum256(ingress.Certificate().RawSubjectPublicKeyInfo)
	node := exec.CommandContext(ctx, "node", "browser_probe.cjs", ingress.URL+"/ws")
	node.Env = append(os.Environ(),
		"WASM_PATH="+wasm,
		"WIRE_TEST_SPKI="+base64.StdEncoding.EncodeToString(pin[:]),
		"WIRE_PROBE_HASH="+hash,
		fmt.Sprintf("WIRE_PROBE_TIMEOUT_MS=%d", bridgeTimeout/time.Millisecond),
	)
	node.Env = append(node.Env, browserStabilityEnv(t)...)
	output, err := node.CombinedOutput()
	t.Logf("browser output (%s):\n%s", hash, output)
	run := bridgeRun{hops: hops.snapshot(), logs: logs, sockets: strings.Count(string(output), "BROWSER websocket url="), err: err}
	if err != nil {
		return run
	}
	run.report, run.err = parseReport(output)
	return run
}

// bridgeGrantID and bridgeGrantRevision identify the principal that
// browserAuthenticator returns, for RevokeSession.
const (
	bridgeGrantID       = "browser-grant"
	bridgeGrantRevision = 1
)

// browserStabilityEnv isolates each Chromium launch and lets its certificate
// verifier settle before navigation. Without this, Chromium closed the HTTP/2
// session to the ingress with ERR_CERT_VERIFIER_CHANGED, and the WebSocket fell
// back to HTTP/1.1 in roughly a third of runs on the reference machine.
func browserStabilityEnv(t *testing.T) []string {
	t.Helper()
	return []string{"WIRE_PROBE_HOME=" + t.TempDir(), "WIRE_PROBE_SETTLE_MS=2500"}
}

// bridgeRoots trusts the backend certificate for the bridge's outbound TLS.
func bridgeRoots(be *backend) *x509.CertPool {
	pool := x509.NewCertPool()
	leaf, err := x509.ParseCertificate(be.tlsConf.Certificates[0].Certificate[0])
	if err == nil {
		pool.AddCert(leaf)
	}
	return pool
}

// parseReport extracts the Wasm result the driver printed.
func parseReport(output []byte) (shared.Report, error) {
	var report shared.Report
	for line := range strings.SplitSeq(string(output), "\n") {
		payload, ok := strings.CutPrefix(line, "BROWSER result=")
		if !ok {
			continue
		}
		var result struct {
			Outcome  string `json:"outcome"`
			Response string `json:"response"`
		}
		if err := json.Unmarshal([]byte(payload), &result); err != nil {
			return report, fmt.Errorf("decode driver result: %w", err)
		}
		if result.Outcome != "ok" {
			return report, fmt.Errorf("wasm outcome %q: %s", result.Outcome, result.Response)
		}
		if err := json.Unmarshal([]byte(result.Response), &report); err != nil {
			return report, fmt.Errorf("decode report: %w", err)
		}
		return report, nil
	}
	return report, fmt.Errorf("no BROWSER result line in output")
}

// hopRecord is one captured request on a bridge hop.
type hopRecord struct {
	Hop      string `json:"hop"`
	Method   string `json:"method"`
	Proto    string `json:"proto"`
	Protocol string `json:"protocol"`
}

// hopRecorder captures CONNECT requests and upgrade attempts on each hop.
type hopRecorder struct {
	mu      sync.Mutex
	records []hopRecord
}

func (h *hopRecorder) wrap(hop string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodConnect || r.Header.Get("Upgrade") != "" {
			h.mu.Lock()
			h.records = append(h.records, hopRecord{Hop: hop, Method: r.Method, Proto: r.Proto, Protocol: r.Header.Get(":protocol")})
			h.mu.Unlock()
		}
		next.ServeHTTP(w, r)
	})
}

func (h *hopRecorder) snapshot() []hopRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.records)
}

// verifyHops requires every upgrade on both hops to be an HTTP/2 Extended
// CONNECT with :protocol websocket, and at least one on each hop.
func verifyHops(records []hopRecord) error {
	seen := map[string]bool{}
	for _, r := range records {
		if r.Method != http.MethodConnect || r.Proto != "HTTP/2.0" || r.Protocol != "websocket" {
			return fmt.Errorf("%s captured method=%s proto=%s :protocol=%q, want CONNECT HTTP/2.0 websocket", r.Hop, r.Method, r.Proto, r.Protocol)
		}
		seen[r.Hop] = true
	}
	for _, hop := range []string{hopBrowserIngress, hopIngressWire} {
		if !seen[hop] {
			return fmt.Errorf("no CONNECT captured on %s", hop)
		}
	}
	return nil
}

// syncBuffer is a log sink safe for the bridge's concurrent handlers.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// dialNative connects a grpc-go client to the backend with the same trust roots.
func dialNative(t *testing.T, addr string, cert tls.Certificate) *grpc.ClientConn {
	t.Helper()
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12})))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close native client: %v", err)
		}
	})
	return conn
}

// runNativeReport performs the four modes and the non-OK call directly with
// grpc-go, using the same messages as the browser.
func runNativeReport(t *testing.T, conn *grpc.ClientConn) shared.Report {
	t.Helper()
	client := grpctesting.NewTestServiceClient(conn)
	ctx := metadata.AppendToOutgoingContext(t.Context(), "authorization", nativeCredential, shared.MetadataKey, shared.MetadataValue)
	var r shared.Report

	var md metadata.MD
	resp, err := client.UnaryCall(ctx, &grpctesting.SimpleRequest{Payload: &grpctesting.Payload{Body: []byte("hello")}}, grpc.Trailer(&md))
	r.Unary = nativeOutcome(messagesOf(resp.GetPayload().GetBody(), err), err, md)

	md = nil
	ss, err := client.StreamingOutputCall(ctx, &grpctesting.StreamingOutputCallRequest{Payload: &grpctesting.Payload{Body: []byte("ss")}, ResponseParameters: nativeParams(3, 1)})
	var got []string
	if err == nil {
		for {
			msg, recvErr := ss.Recv()
			if errors.Is(recvErr, io.EOF) {
				err = nil
				break
			}
			if recvErr != nil {
				err = recvErr
				break
			}
			got = append(got, string(msg.GetPayload().GetBody()))
		}
		md = ss.Trailer()
	}
	r.ServerStream = nativeOutcome(got, err, md)

	cs, err := client.StreamingInputCall(ctx)
	if err == nil {
		for _, body := range []string{"a", "bb", "ccc"} {
			if err = cs.Send(&grpctesting.StreamingInputCallRequest{Payload: &grpctesting.Payload{Body: []byte(body)}}); err != nil {
				break
			}
		}
	}
	var summary *grpctesting.StreamingInputCallResponse
	if err == nil {
		summary, err = cs.CloseAndRecv()
	}
	var clientMsgs []string
	if err == nil {
		clientMsgs = []string{fmt.Sprintf("aggregated:%d", summary.GetAggregatedPayloadSize())}
	}
	r.ClientStream = nativeOutcome(clientMsgs, err, cs.Trailer())

	bs, err := client.FullDuplexCall(ctx)
	var echoes []string
	early := false
	if err == nil {
		err = bs.Send(&grpctesting.StreamingOutputCallRequest{Payload: &grpctesting.Payload{Body: []byte("one")}})
	}
	if err == nil {
		msg, recvErr := bs.Recv()
		err = recvErr
		if err == nil {
			echoes = append(echoes, string(msg.GetPayload().GetBody()))
			early = true
		}
	}
	if err == nil {
		err = bs.Send(&grpctesting.StreamingOutputCallRequest{Payload: &grpctesting.Payload{Body: []byte("two")}})
	}
	if err == nil {
		msg, recvErr := bs.Recv()
		err = recvErr
		if err == nil {
			echoes = append(echoes, string(msg.GetPayload().GetBody()))
		}
	}
	if err == nil {
		err = bs.CloseSend()
	}
	if err == nil {
		if _, recvErr := bs.Recv(); !errors.Is(recvErr, io.EOF) {
			err = recvErr
		} else {
			err = nil
		}
	}
	r.Bidi = nativeOutcome(echoes, err, bs.Trailer())
	r.Bidi.EarlyBeforeCloseSend = early

	md = nil
	_, err = client.UnaryCall(ctx, &grpctesting.SimpleRequest{
		Payload:        &grpctesting.Payload{Body: []byte("non-ok")},
		ResponseStatus: &grpctesting.EchoStatus{Code: shared.NonOKStatusCode, Message: shared.NonOKStatusMessage},
	}, grpc.Trailer(&md))
	r.NonOK = nativeOutcome(nil, err, md)
	return r
}

func messagesOf(body []byte, err error) []string {
	if err != nil {
		return nil
	}
	return []string{string(body)}
}

func nativeParams(n int, size int32) []*grpctesting.ResponseParameters {
	out := make([]*grpctesting.ResponseParameters, 0, n)
	for range n {
		out = append(out, &grpctesting.ResponseParameters{Size: size})
	}
	return out
}

// browserOutcome moves binary trailers that Werks returns in the trailer map
// into Details, matching the native view. Werks already gives these values in
// base64 form. The HTTP content type is a native response header, not a
// trailer, so it is dropped from the native view.
func browserOutcome(o shared.Outcome) shared.Outcome {
	out := o
	out.Trailers = nil
	for key, values := range o.Trailers {
		if strings.HasSuffix(key, "-bin") {
			out.Details = append(out.Details, values...)
			continue
		}
		if out.Trailers == nil {
			out.Trailers = map[string][]string{}
		}
		out.Trailers[key] = values
	}
	return out
}

// nativeOutcome maps a grpc-go result to the comparable Outcome. Binary
// trailers are moved to Details in base64 form, like the browser's view.
func nativeOutcome(messages []string, err error, md metadata.MD) shared.Outcome {
	out := shared.Outcome{Messages: messages}
	st, _ := status.FromError(err)
	out.Code = uint32(st.Code())
	out.Message = st.Message()
	for key, values := range md {
		if strings.HasSuffix(key, "-bin") {
			for _, v := range values {
				out.Details = append(out.Details, base64.StdEncoding.EncodeToString([]byte(v)))
			}
			continue
		}
		if key == "content-type" {
			continue
		}
		if out.Trailers == nil {
			out.Trailers = map[string][]string{}
		}
		out.Trailers[key] = slices.Clone(values)
	}
	return out
}

// compareOutcome requires the browser and native results to match. Trailers
// are compared only when compareTrailers is set, because the typed unary
// success path in Werks exposes no trailers.
func compareOutcome(t *testing.T, name string, browser, native shared.Outcome, compareTrailers bool) {
	t.Helper()
	t.Logf("%s: browser messages=%q code=%d details=%d; native messages=%q code=%d details=%d", name, browser.Messages, browser.Code, len(browser.Details), native.Messages, native.Code, len(native.Details))
	if browser.Error != "" {
		t.Errorf("%s: browser client error %q", name, browser.Error)
	}
	if !slices.Equal(browser.Messages, native.Messages) {
		t.Errorf("%s messages: browser %q, native %q", name, browser.Messages, native.Messages)
	}
	if browser.Code != native.Code || browser.Message != native.Message {
		t.Errorf("%s status: browser code=%d message=%q, native code=%d message=%q", name, browser.Code, browser.Message, native.Code, native.Message)
	}
	if compareTrailers && !reflect.DeepEqual(nilIfEmpty(browser.Trailers), nilIfEmpty(native.Trailers)) {
		t.Errorf("%s trailers: browser %v, native %v", name, browser.Trailers, native.Trailers)
	}
	if !slices.Equal(browser.Details, native.Details) {
		t.Errorf("%s status details: browser %q, native %q", name, browser.Details, native.Details)
	}
	if browser.Code == 0 && compareTrailers && len(browser.Trailers) == 0 {
		t.Errorf("%s: browser saw no trailers, expected the backend's x-probe-trailer", name)
	}
}

func nilIfEmpty(m map[string][]string) map[string][]string {
	if len(m) == 0 {
		return nil
	}
	return m
}

// waitForGoroutines polls until the goroutine count returns to baseline after
// every bridge, client and server has been drained and closed.
func waitForGoroutines(t *testing.T, baseline int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	defer func() { t.Logf("goroutines after drain: %d (baseline %d)", runtime.NumGoroutine(), baseline) }()
	for runtime.NumGoroutine() > baseline {
		if time.Now().After(deadline) {
			buf := make([]byte, 1<<20)
			n := runtime.Stack(buf, true)
			t.Errorf("goroutines = %d after drain, baseline %d:\n%s", runtime.NumGoroutine(), baseline, buf[:n])
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}
