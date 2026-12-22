//go:build !js || !wasm

// Command loadref runs a two-process Wire tunnel pressure fixture.
//
// The parent starts two instance processes. Each instance is a real Wire
// server (wire.Server with its authenticator and middleware) that serves a
// tunnel.Bridge at /_fw/grpc-ws. Each instance starts an echo gRPC backend over
// HTTP/2 TLS in a separate process, so its figures cover Wire alone.
// The bridge is mounted by this fixture rather than through wire.WithTunnel
// because Wire does not expose a public way to revoke tunnel sessions; the
// fixture uses tunnel.Bridge.RevokeSession directly.
//
// Results are evidence only when every budget check passes and the run is
// marked reference; see internal/loadref for the budget rules.
package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
	"github.com/monstercameron/GoWebFrameWire/identity"
	"github.com/monstercameron/GoWebFrameWire/internal/loadref"
	"github.com/monstercameron/GoWebFrameWire/tunnel"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

const (
	method          = "/loadref.Service/Exchange"
	standardBearer  = "Bearer fixture"
	revocableBearer = "Bearer fixture-revocable"
	revocableGrant  = "revocable"
	phasePrefix     = "LOADREF_PHASE "
	// drainDeadline bounds the stream drain phase. It sits below the 40 s
	// budget so that closing the sockets and joining the workers still
	// falls inside the measured drain phase.
	drainDeadline = 38 * time.Second
	joinDeadline  = 10 * time.Second
	settleLimit   = 150 * time.Second
	revokeObserve = 6 * time.Second
	revocableConn = 4
	// userHZ is the Linux USER_HZ clock tick rate used by /proc/<pid>/stat.
	userHZ = 100.0
	// allocVCPUs is the reference allocation the CPU percent is taken against.
	allocVCPUs = 8.0
)

type jsonCodec[T any] struct{}

func (jsonCodec[T]) Marshal(v T) ([]byte, error) { return json.Marshal(v) }
func (jsonCodec[T]) Unmarshal(data []byte) (T, error) {
	var v T
	err := json.Unmarshal(data, &v)
	return v, err
}

type rawCodec struct{}

func (rawCodec) Marshal(v []byte) ([]byte, error)   { return v, nil }
func (rawCodec) Unmarshal(d []byte) ([]byte, error) { return append([]byte(nil), d...), nil }

type message struct {
	Sent     int64
	Sequence uint64
	Data     []byte
}

// phaseReport is written by an instance on stdout when it exits after SIGTERM.
type phaseReport struct {
	WithdrawalMS         float64 `json:"withdrawal_ms"`
	DrainMS              float64 `json:"drain_ms"`
	DrainDeadlineReached bool    `json:"drain_deadline_reached"`
	JoinMS               float64 `json:"join_ms"`
	TotalMS              float64 `json:"total_ms"`
}

type auth struct{}

func (auth) Authenticate(_ context.Context, c identity.Credential, audience string) (identity.Principal, identity.Outcome) {
	if audience != "loadref" {
		return identity.Principal{}, identity.Unauthenticated()
	}
	p := identity.Principal{Subject: "loadref", Tenant: "loadref", Issuer: "fixture", Audience: audience, ExpiresAt: time.Now().Add(time.Hour)}
	switch c.Header().Get("Authorization") {
	case standardBearer:
		p.GrantID, p.Revision = "loadref", 1
	case revocableBearer:
		p.GrantID, p.Revision = revocableGrant, 1
	default:
		return identity.Principal{}, identity.Unauthenticated()
	}
	return p, identity.Allow()
}

func main() {
	instance := flag.Bool("instance", false, "run an instance process (internal)")
	backend := flag.Bool("backend", false, "run an echo backend process (internal)")
	wirePort := flag.Int("wire-port", 0, "instance tunnel listener port")
	metricsPort := flag.Int("metrics-port", 0, "instance metrics listener port")
	flag.Parse()
	if *backend {
		if err := runBackend(); err != nil {
			log.Fatal(err)
		}
		return
	}
	if *instance {
		if err := runInstance(*wirePort, *metricsPort); err != nil {
			log.Fatal(err)
		}
		return
	}
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

// backendInfo is what a backend process prints on stdout once it listens.
type backendInfo struct {
	URL         string `json:"url"`
	Certificate []byte `json:"certificate"`
}

type backendProcess struct {
	backendInfo
	cmd   *exec.Cmd
	stdin io.Closer
}

// startBackend runs the echo service in its own process, so that the instance's
// memory and CPU figures cover Wire alone.
func startBackend() (*backendProcess, error) {
	self, err := os.Executable()
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(self, "-backend")
	cmd.Stderr = os.Stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	b := &backendProcess{cmd: cmd, stdin: stdin}
	if err := json.NewDecoder(stdout).Decode(&b.backendInfo); err != nil {
		b.stop()
		return nil, fmt.Errorf("start backend: %w", err)
	}
	return b, nil
}

func (b *backendProcess) stop() {
	_ = b.stdin.Close()
	_ = b.cmd.Wait()
}

// runBackend serves the echo gRPC service until its parent closes stdin, which
// also happens when the parent dies.
func runBackend() error {
	backend := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 || r.URL.Path != method && r.URL.Path != blockMethod {
			http.Error(w, "invalid gRPC request", http.StatusBadRequest)
			return
		}
		if r.URL.Path == blockMethod {
			<-r.Context().Done()
			return
		}
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Add("Trailer", "Grpc-Status")
		w.Header().Add("Trailer", "Grpc-Message")
		w.WriteHeader(http.StatusOK)
		for {
			var header [5]byte
			if _, err := io.ReadFull(r.Body, header[:]); err != nil {
				if errors.Is(err, io.EOF) {
					break
				}
				w.Header().Set("Grpc-Status", "13")
				return
			}
			n := int(header[1])<<24 | int(header[2])<<16 | int(header[3])<<8 | int(header[4])
			if header[0] != 0 || n < 0 {
				w.Header().Set("Grpc-Status", "3")
				return
			}
			if n > loadref.FrameLimitBytes {
				w.Header().Set("Grpc-Status", "8")
				w.Header().Set("Grpc-Message", "upstream service: payload exceeds 16 KiB")
				return
			}
			payload := make([]byte, n)
			if _, err := io.ReadFull(r.Body, payload); err != nil {
				w.Header().Set("Grpc-Status", "13")
				return
			}
			encoded, err := grpcws.EncodeLPM(payload, false)
			if err != nil {
				w.Header().Set("Grpc-Status", "13")
				return
			}
			if _, err := w.Write(encoded); err != nil {
				return
			}
			if err := http.NewResponseController(w).Flush(); err != nil {
				return
			}
		}
		w.Header().Set("Grpc-Status", "0")
	})
	server := httptest.NewUnstartedServer(backend)
	server.EnableHTTP2 = true
	// Go's HTTP/2 client keeps a write buffer per open request as large as the
	// server's advertised frame limit, up to 512 KiB. net/http servers advertise
	// 1 MiB by default, which costs Wire 2 GiB at 4,000 streams. grpc-go
	// advertises 16 KiB, so the reference backend does the same.
	server.Config.HTTP2 = &http.HTTP2Config{MaxReadFrameSize: loadref.FrameLimitBytes}
	server.StartTLS()
	info := backendInfo{URL: server.URL, Certificate: server.Certificate().Raw}
	if err := json.NewEncoder(os.Stdout).Encode(info); err != nil {
		return err
	}
	// Exit without waiting for open streams: the parent is gone or finished.
	_, err := io.Copy(io.Discard, os.Stdin)
	return err
}

// runInstance is one Wire server process.
func runInstance(wirePort, metricsPort int) error {
	backend, err := startBackend()
	if err != nil {
		return err
	}
	defer backend.stop()
	roots := x509.NewCertPool()
	cert, err := x509.ParseCertificate(backend.Certificate)
	if err != nil {
		return err
	}
	roots.AddCert(cert)

	queue := grpcws.NewQueueBudget(loadref.AppQueueLimitBytes)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	bridge, err := tunnel.New(tunnel.Config{
		Routes:               map[string]string{method: backend.URL, blockMethod: backend.URL},
		TLSConfig:            &tls.Config{RootCAs: roots},
		MaxMessageBytes:      loadref.FrameLimitBytes,
		MaxConcurrentStreams: loadref.StreamsPerConnection,
		MaxStreamQueueBytes:  loadref.StreamQueueLimitBytes + loadref.FrameHeaderBytes,
		MaxSocketQueueBytes:  loadref.SocketQueueLimitBytes + loadref.StreamsPerConnection*loadref.FrameHeaderBytes,
		QueueBudget:          queue,
		CallTimeouts:         map[string]time.Duration{blockMethod: callTimeout},
		StreamIdleTimeout:    streamIdleTimeout,
		SocketIdleTimeout:    socketIdleTimeout,
		Authorize: func(context.Context, identity.Principal, string, grpcws.Metadata) identity.Outcome {
			return identity.Allow()
		},
		Delegate: func(context.Context, identity.Principal, string, time.Time) (string, error) {
			return "fixture", nil
		},
		Logger: logger,
	})
	if err != nil {
		return err
	}
	srv, err := wire.New(wire.WithAuthenticator("loadref", auth{}), wire.WithLogger(logger))
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/_fw/grpc-ws", func(w http.ResponseWriter, r *http.Request) {
		if _, ok := identity.From(r.Context()); !ok {
			http.Error(w, "authentication required", http.StatusUnauthorized)
			return
		}
		bridge.ServeHTTP(w, r)
	})
	mux.HandleFunc("/", http.NotFound)
	listener, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(wirePort)))
	if err != nil {
		return err
	}
	httpServer := &http.Server{Handler: srv.Wrap(mux)}

	metricsListener, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(metricsPort)))
	if err != nil {
		_ = listener.Close()
		return err
	}
	var ready atomic.Bool
	ready.Store(true)
	metrics := http.NewServeMux()
	metrics.HandleFunc("/ready", func(w http.ResponseWriter, _ *http.Request) {
		if !ready.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	metrics.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"goroutines": runtime.NumGoroutine(), "queue_bytes": queue.QueuedBytes(), "queue_peak_bytes": queue.PeakQueuedBytes(), "queue_rejections": queue.Rejections()})
	})
	metrics.HandleFunc("/admin/revoke", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		bridge.RevokeSession(revocableGrant, 1)
		w.WriteHeader(http.StatusNoContent)
	})
	metricServer := &http.Server{Handler: metrics}
	go func() { _ = metricServer.Serve(metricsListener) }()
	go func() { _ = httpServer.Serve(listener) }()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop
	signalAt := time.Now()
	ready.Store(false)
	withdrawal := time.Since(signalAt)
	// Stop admission at once. The Wire server has no drain delay configured.
	_ = srv.BeginDrain(context.Background())

	drainStart := time.Now()
	drainCtx, cancelDrain := context.WithTimeout(context.Background(), drainDeadline)
	drainErr := bridge.Drain(drainCtx)
	cancelDrain()
	drainMS := ms(time.Since(drainStart))

	joinStart := time.Now()
	joinCtx, cancelJoin := context.WithTimeout(context.Background(), joinDeadline)
	_ = httpServer.Shutdown(joinCtx)
	_ = srv.Shutdown(joinCtx)
	cancelJoin()
	_ = metricServer.Close()
	joinMS := ms(time.Since(joinStart))

	report := phaseReport{
		WithdrawalMS:         ms(withdrawal),
		DrainMS:              drainMS,
		DrainDeadlineReached: errors.Is(drainErr, context.DeadlineExceeded),
		JoinMS:               joinMS,
		TotalMS:              ms(time.Since(signalAt)),
	}
	raw, err := json.Marshal(report)
	if err != nil {
		return err
	}
	fmt.Printf("%s%s\n", phasePrefix, raw)
	return nil
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

// instance is one supervised Wire process and its ingress state.
type instance struct {
	name        string
	index       int
	prefix      string
	wirePort    int
	metricsPort int

	pid        atomic.Int64
	available  atomic.Bool
	restarting atomic.Bool
	phases     chan phaseReport

	mu       sync.Mutex
	cmd      *exec.Cmd
	exitCh   chan struct{}
	baseline int
}

func (in *instance) start(self string) error {
	cmd := exec.Command(self, "-instance", "-wire-port", strconv.Itoa(in.wirePort), "-metrics-port", strconv.Itoa(in.metricsPort))
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		return err
	}
	exit := make(chan struct{})
	in.mu.Lock()
	in.cmd = cmd
	in.exitCh = exit
	in.mu.Unlock()
	in.pid.Store(int64(cmd.Process.Pid))
	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			line := scanner.Text()
			if !strings.HasPrefix(line, phasePrefix) {
				fmt.Println(line)
				continue
			}
			var rep phaseReport
			if err := json.Unmarshal([]byte(strings.TrimPrefix(line, phasePrefix)), &rep); err == nil {
				in.phases <- rep
			}
		}
		if err := scanner.Err(); err != nil {
			log.Printf("%s: reading phase output: %v", in.name, err)
		}
		_ = cmd.Wait()
		close(exit)
	}()
	return nil
}

func (in *instance) exited() <-chan struct{} {
	in.mu.Lock()
	defer in.mu.Unlock()
	return in.exitCh
}

// wsURL returns the proxied tunnel URL for the standard or revocable grant.
func (in *instance) wsURL(proxyPort int, revocable bool) string {
	p := in.prefix
	if revocable {
		p += "r"
	}
	return fmt.Sprintf("ws://127.0.0.1:%d/%s/_fw/grpc-ws", proxyPort, p)
}

func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}

func waitReady(client *http.Client, port int) error {
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := client.Get("http://127.0.0.1:" + strconv.Itoa(port) + "/ready")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusNoContent {
				return nil
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	return errors.New("instance readiness timed out")
}

// metricsSnapshot is the instance-side counter set.
type metricsSnapshot struct {
	Goroutines     int    `json:"goroutines"`
	QueueBytes     int    `json:"queue_bytes"`
	QueuePeakBytes int    `json:"queue_peak_bytes"`
	Rejections     uint64 `json:"queue_rejections"`
}

func fetchMetrics(client *http.Client, port int) (metricsSnapshot, error) {
	var snap metricsSnapshot
	resp, err := client.Get("http://127.0.0.1:" + strconv.Itoa(port) + "/metrics")
	if err != nil {
		return snap, err
	}
	defer resp.Body.Close()
	return snap, json.NewDecoder(resp.Body).Decode(&snap)
}

// procSample is one /proc reading for a process.
type procSample struct {
	Ticks  uint64
	RSSKiB int64
	HWMKiB int64
}

func readProc(pid int) (procSample, error) {
	var out procSample
	status, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return out, err
	}
	for _, line := range strings.Split(string(status), "\n") {
		switch {
		case strings.HasPrefix(line, "VmRSS:"):
			_, _ = fmt.Sscanf(line, "VmRSS: %d kB", &out.RSSKiB)
		case strings.HasPrefix(line, "VmHWM:"):
			_, _ = fmt.Sscanf(line, "VmHWM: %d kB", &out.HWMKiB)
		}
	}
	stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return out, err
	}
	// The command name may contain spaces; fields after the closing paren.
	text := string(stat)
	idx := strings.LastIndex(text, ")")
	if idx < 0 {
		return out, errors.New("invalid proc stat")
	}
	fields := strings.Fields(text[idx+1:])
	// utime and stime are fields 14 and 15 of stat; after ")" they are at 11 and 12.
	if len(fields) < 13 {
		return out, errors.New("invalid proc stat")
	}
	ut, _ := strconv.ParseUint(fields[11], 10, 64)
	st, _ := strconv.ParseUint(fields[12], 10, 64)
	out.Ticks = ut + st
	return out, nil
}

func kernelRelease() string {
	raw, err := os.ReadFile("/proc/sys/kernel/osrelease")
	if err != nil {
		return "unknown"
	}
	return strings.TrimSpace(string(raw))
}

func cpuModel() string {
	raw, err := os.ReadFile("/proc/cpuinfo")
	if err != nil {
		return "unknown"
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.HasPrefix(line, "model name") {
			if parts := strings.SplitN(line, ":", 2); len(parts) == 2 {
				return strings.TrimSpace(parts[1])
			}
		}
	}
	return "unknown (no model name in /proc/cpuinfo)"
}

func memoryBytes() uint64 {
	raw, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.HasPrefix(line, "MemTotal:") {
			var kib uint64
			_, _ = fmt.Sscanf(line, "MemTotal: %d kB", &kib)
			return kib * 1024
		}
	}
	return 0
}

type hostInfo struct {
	OS          string `json:"os"`
	Arch        string `json:"arch"`
	Kernel      string `json:"kernel"`
	Go          string `json:"go"`
	LogicalCPUs int    `json:"logical_cpus"`
	CPUModel    string `json:"cpu_model"`
	MemoryBytes uint64 `json:"memory_bytes"`
	Commit      string `json:"commit"`
	CommitDirty bool   `json:"commit_dirty"`
}

func readHost(repo string) hostInfo {
	h := hostInfo{OS: runtime.GOOS, Arch: runtime.GOARCH, Kernel: kernelRelease(), Go: runtime.Version(), LogicalCPUs: runtime.NumCPU(), CPUModel: cpuModel(), MemoryBytes: memoryBytes(), Commit: "unknown"}
	if head, err := gitOutput(repo, "rev-parse", "HEAD"); err == nil {
		h.Commit = head
		status, _ := gitOutput(repo, "status", "--porcelain")
		h.CommitDirty = status != ""
	}
	return h
}

func gitOutput(dir string, args ...string) (string, error) {
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	out, err := cmd.Output()
	return strings.TrimSpace(string(out)), err
}

// collector gathers client-observed samples across all slots.
type collector struct {
	unplannedMu      sync.Mutex
	unplannedSamples []string
	measuring        atomic.Bool
	unplanned        atomic.Uint64
	failures         atomic.Uint64
	rejects          atomic.Uint64
	messages         atomic.Uint64
	mu               sync.Mutex
	unary            []time.Duration
	startup          []time.Duration
	startupSteady    []time.Duration
	startupReconnect []time.Duration
	stallDur         [2][]time.Duration
	stallAfter       [2][]time.Duration
}

type slotKind int

const (
	kindFast slotKind = iota
	kindStall
	kindRevocable
)

type recoveryEvent struct {
	failedAt, recoveredAt time.Time
}

// conn is one WebSocket connection shared by its slots.
type conn struct {
	inst      *instance
	url       string
	origin    string
	mu        sync.Mutex
	client    *grpcws.Client
	revocable bool
}

func (c *conn) get(ctx context.Context) (*grpcws.Client, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.client != nil {
		return c.client, nil
	}
	cl, err := grpcws.Dial(ctx, c.url, grpcws.WithOrigin(c.origin))
	if err != nil {
		return nil, err
	}
	c.client = cl
	return cl, nil
}

func (c *conn) drop(cl *grpcws.Client) {
	c.mu.Lock()
	if c.client == cl {
		c.client = nil
	}
	c.mu.Unlock()
	_ = cl.Close()
}

func (c *conn) active() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.client != nil
}

// slot is one logical stream: it reopens after failures and churns OPENs.
type slot struct {
	kind    slotKind
	conn    *conn
	inst    *instance
	rs      *runState
	stalled bool

	mu       sync.Mutex
	pending  time.Time
	events   []recoveryEvent
	open     atomic.Bool
	lastRecv atomic.Int64
	stopped  atomic.Bool
	opened   atomic.Bool

	// firstTry is when the slot first asked for its current stream. It survives
	// admission rejections, so startup latency includes the retries. replied
	// reports whether the current stream delivered a message. Only loop uses them.
	firstTry time.Time
	replied  bool
	// reconnect marks an OPEN that follows a failure, such as a restart.
	reconnect bool
}

type stallOutcome struct {
	reset bool
	err   string
}

type runState struct {
	ctx        context.Context
	wg         sync.WaitGroup
	col        *collector
	stallStart atomic.Int64
	stallEnd   atomic.Int64
	stallInfo  [2]stallOutcome
	stallMu    sync.Mutex
	revokeAt   atomic.Int64
	slots      []*slot
	opened     atomic.Int64
	churnEvery time.Duration
	interval   time.Duration
}

// window returns the stalled-reader window. It is zero until set.
func (rs *runState) window() (time.Time, time.Time) {
	return time.Unix(0, rs.stallStart.Load()), time.Unix(0, rs.stallEnd.Load())
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

var errChurn = errors.New("loadref: planned stream churn")
var errRevoked = errors.New("loadref: revoked")

func isAdmissionReject(err error) bool {
	st, ok := grpcws.FromError(err)
	return ok && st.Code == grpcws.ResourceExhausted
}

// markFailure records one failure event for the slot. Retries of an
// unrecovered event are not counted again.
func (s *slot) markFailure(err error) {
	// Downtime after a failure is measured as recovery, not as startup.
	s.firstTry = time.Time{}
	s.reconnect = true
	now := time.Now()
	s.mu.Lock()
	if !s.pending.IsZero() {
		s.mu.Unlock()
		return
	}
	s.pending = now
	s.mu.Unlock()
	planned := s.inst.restarting.Load() || s.kind == kindStall || (s.kind == kindRevocable && s.rs.revokeAt.Load() != 0)
	if !planned {
		s.rs.col.unplanned.Add(1)
		s.rs.col.noteUnplanned(now, s.inst.name, err)
	}
	if s.rs.col.measuring.Load() && s.kind != kindRevocable {
		s.rs.col.failures.Add(1)
	}
}

func (s *slot) loop() {
	defer s.rs.wg.Done()
	defer s.stopped.Store(true)
	rs := s.rs
	// Spread the slots over one message interval. Wait before the first OPEN:
	// waiting after it would count this pacing as startup latency.
	if !sleepCtx(rs.ctx, time.Duration(rand.Int64N(int64(rs.interval)))) {
		return
	}
	for rs.ctx.Err() == nil {
		if s.kind == kindRevocable && rs.revokeAt.Load() != 0 {
			return
		}
		cl, err := s.conn.get(rs.ctx)
		if err != nil {
			if rs.ctx.Err() != nil {
				return
			}
			s.markFailure(err)
			sleepCtx(rs.ctx, 100*time.Millisecond)
			continue
		}
		methodDesc, _ := grpcws.NewMethod(method, grpcws.BidiStreamMode, jsonCodec[message]{}, jsonCodec[message]{})
		if s.firstTry.IsZero() {
			s.firstTry = time.Now()
		}
		s.replied = false
		stream, err := grpcws.OpenBidiStreamMethod(rs.ctx, cl, methodDesc)
		if err != nil {
			if rs.ctx.Err() != nil {
				return
			}
			if isAdmissionReject(err) && s.conn.active() {
				rs.col.rejects.Add(1)
				sleepCtx(rs.ctx, 20*time.Millisecond)
				continue
			}
			s.conn.drop(cl)
			s.markFailure(err)
			sleepCtx(rs.ctx, 100*time.Millisecond)
			continue
		}
		if !s.opened.Swap(true) {
			rs.opened.Add(1)
		}
		s.open.Store(true)
		err = s.exchange(stream)
		s.open.Store(false)
		_ = stream.Close()
		if rs.ctx.Err() != nil {
			return
		}
		switch {
		case errors.Is(err, errChurn):
			s.firstTry = time.Time{}
			continue
		case errors.Is(err, errRevoked):
			return
		case isAdmissionReject(err) && !s.replied:
			// The proxy refuses an OPEN beyond the per-socket stream cap and
			// reports it on the stream. This is an admission rejection, not a
			// failure of an admitted stream. The same status after a reply is a
			// real failure and falls through to markFailure.
			rs.col.rejects.Add(1)
			sleepCtx(rs.ctx, 20*time.Millisecond)
			continue
		}
		if s.kind == kindRevocable && rs.revokeAt.Load() != 0 {
			return
		}
		s.markFailure(err)
		sleepCtx(rs.ctx, 50*time.Millisecond)
	}
}

// exchange runs send/receive pairs until churn, a stall outcome, or an error.
func (s *slot) exchange(stream *grpcws.BidiStream[message, message]) error {
	rs := s.rs
	if s.kind == kindStall && !s.stalled {
		s.stalled = true
		return s.stallExchange(stream)
	}
	interval := rs.interval
	if s.kind == kindRevocable {
		interval = 100 * time.Millisecond
	}
	ws, we := rs.window()
	// The first exchange on a new stream starts at once so that startup
	// latency measures OPEN to first response, not the pacing jitter.
	next := time.Now()
	// Spread reopens over ±25%, so that streams opened together after a restart
	// do not all reopen together later.
	churnAt := time.Now().Add(rs.churnEvery*3/4 + time.Duration(rand.Int64N(int64(rs.churnEvery)/2+1)))
	startupPending := true
	payload := make([]byte, 1024)
	var seq uint64
	for {
		if !sleepUntil(rs.ctx, next) {
			return nil
		}
		next = next.Add(interval)
		// Do not open new streams on an instance that is draining: it refuses
		// them, and the slot should keep its stream until the socket closes.
		if s.kind == kindFast && time.Now().After(churnAt) && !s.inst.restarting.Load() {
			return errChurn
		}
		seq++
		sent := time.Now()
		if err := stream.Send(message{Sent: sent.UnixNano(), Sequence: seq, Data: payload}); err != nil {
			return s.wrapStreamErr(err)
		}
		got, err := stream.Recv()
		if err != nil {
			return s.wrapStreamErr(err)
		}
		now := time.Now()
		s.lastRecv.Store(now.UnixNano())
		s.replied = true
		firstTry, reconnect := s.firstTry, s.reconnect
		s.reconnect = false
		s.firstTry = time.Time{}
		if s.kind == kindRevocable {
			continue
		}
		s.recordRecovery(now)
		rs.col.messages.Add(1)
		if !rs.col.measuring.Load() {
			startupPending = false
			continue
		}
		if startupPending {
			startupPending = false
			rs.col.mu.Lock()
			rs.col.startup = append(rs.col.startup, now.Sub(firstTry))
			if reconnect {
				rs.col.startupReconnect = append(rs.col.startupReconnect, now.Sub(firstTry))
			} else {
				rs.col.startupSteady = append(rs.col.startupSteady, now.Sub(firstTry))
			}
			rs.col.mu.Unlock()
		}
		lat := now.Sub(time.Unix(0, got.Sent))
		rs.col.mu.Lock()
		rs.col.unary = append(rs.col.unary, lat)
		idx := s.inst.index
		switch {
		case !now.Before(ws) && now.Before(we):
			rs.col.stallDur[idx] = append(rs.col.stallDur[idx], lat)
		case now.After(we):
			rs.col.stallAfter[idx] = append(rs.col.stallAfter[idx], lat)
		}
		rs.col.mu.Unlock()
	}
}

// stallExchange sends one message per second and does not read until the
// stall window ends. The server is expected to reset the stream once the
// per-stream queue is full.
func (s *slot) stallExchange(stream *grpcws.BidiStream[message, message]) error {
	rs := s.rs
	payload := make([]byte, 1024)
	var seq uint64
	_, we := rs.window()
	for time.Now().Before(we) {
		if !sleepCtx(rs.ctx, time.Second) {
			return nil
		}
		seq++
		if err := stream.Send(message{Sent: time.Now().UnixNano(), Sequence: seq, Data: payload}); err != nil {
			s.recordStall(err)
			return errChurn
		}
	}
	if _, err := stream.Recv(); err != nil {
		s.recordStall(err)
	} else {
		s.recordStall(nil)
	}
	return errChurn
}

func (s *slot) recordStall(err error) {
	rs := s.rs
	rs.stallMu.Lock()
	defer rs.stallMu.Unlock()
	out := stallOutcome{}
	if err != nil {
		out.reset = true
		out.err = err.Error()
	}
	rs.stallInfo[s.inst.index] = out
}

func (s *slot) wrapStreamErr(err error) error {
	if s.rs.ctx.Err() != nil {
		return errChurn
	}
	if s.kind == kindRevocable && s.rs.revokeAt.Load() != 0 {
		return errRevoked
	}
	return err
}

func (s *slot) recordRecovery(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pending.IsZero() {
		return
	}
	s.events = append(s.events, recoveryEvent{failedAt: s.pending, recoveredAt: now})
	s.pending = time.Time{}
}

func sleepUntil(ctx context.Context, at time.Time) bool {
	return sleepCtx(ctx, time.Until(at))
}

// noteUnplanned keeps the first unplanned failures for diagnosis.
func (c *collector) noteUnplanned(at time.Time, inst string, err error) {
	c.unplannedMu.Lock()
	defer c.unplannedMu.Unlock()
	if len(c.unplannedSamples) < 20 {
		msg := "nil"
		if err != nil {
			msg = err.Error()
		}
		c.unplannedSamples = append(c.unplannedSamples, fmt.Sprintf("%s %s: %s", at.Format("15:04:05.000"), inst, msg))
	}
}
