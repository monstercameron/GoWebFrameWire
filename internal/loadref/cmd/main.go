//go:build !js || !wasm

// Command loadref runs a two-process Wire tunnel pressure fixture.
package main

import (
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
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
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
	"github.com/monstercameron/GoWebFrameWire/tunnel"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

const method = "/loadref.Service/Exchange"

type jsonCodec[T any] struct{}

func (jsonCodec[T]) Marshal(v T) ([]byte, error) { return json.Marshal(v) }
func (jsonCodec[T]) Unmarshal(data []byte) (T, error) {
	var v T
	err := json.Unmarshal(data, &v)
	return v, err
}

type message struct {
	Sent     int64
	Sequence uint64
	Data     []byte
}
type sample struct {
	RSSKiB          int64         `json:"rss_kib"`
	CPU             time.Duration `json:"cpu"`
	Goroutines      int           `json:"goroutines"`
	QueueBytes      int           `json:"queue_bytes"`
	QueuePeakBytes  int           `json:"queue_peak_bytes"`
	QueueRejections uint64        `json:"queue_rejections"`
}
type result struct {
	Started                string           `json:"started"`
	Ended                  string           `json:"ended"`
	Duration               string           `json:"duration"`
	ConnectionsPerInstance int              `json:"connections_per_instance"`
	StreamsPerConnection   int              `json:"streams_per_connection"`
	Messages               uint64           `json:"messages"`
	Errors                 uint64           `json:"errors"`
	P50MS                  float64          `json:"p50_ms"`
	P95MS                  float64          `json:"p95_ms"`
	P99MS                  float64          `json:"p99_ms"`
	Instances              []instanceResult `json:"instances"`
	Recovery               recovery         `json:"recovery"`
	BudgetCheck            map[string]bool  `json:"budget_checks"`
	Host                   hostInfo         `json:"host"`
}
type hostInfo struct {
	OS           string `json:"os"`
	Arch         string `json:"arch"`
	Go           string `json:"go"`
	LogicalCPUs  int    `json:"logical_cpus"`
	CPUModel     string `json:"cpu_model"`
	MemoryBytes  uint64 `json:"memory_bytes"`
	SourceCommit string `json:"source_commit,omitempty"`
}
type instanceResult struct {
	Name    string   `json:"name"`
	PID     int      `json:"pid"`
	Samples []sample `json:"samples"`
}
type recovery struct {
	RestartDrain      string `json:"restart_drain"`
	FirstCall         string `json:"first_call"`
	SurvivorContinued bool   `json:"survivor_continued"`
}

type auth struct{}

func (auth) Authenticate(_ context.Context, c identity.Credential, audience string) (identity.Principal, identity.Outcome) {
	if audience != "loadref" || c.Header().Get("Authorization") != "Bearer fixture" {
		return identity.Principal{}, identity.Unauthenticated()
	}
	return identity.Principal{Subject: "loadref", Tenant: "loadref", Issuer: "fixture", Audience: audience, GrantID: "loadref", Revision: 1, ExpiresAt: time.Now().Add(time.Hour)}, identity.Allow()
}

func main() {
	instance := flag.String("instance", "", "run an instance process (internal)")
	wirePort := flag.Int("wire-port", 0, "instance tunnel listener port")
	metricsPort := flag.Int("metrics-port", 0, "instance metrics listener port")
	flag.Parse()
	if *instance != "" {
		if err := runInstance(*wirePort, *metricsPort); err != nil {
			log.Fatal(err)
		}
		return
	}
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func runInstance(wirePort, metricsPort int) error {
	backend := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 || r.URL.Path != method {
			http.Error(w, "invalid gRPC request", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Add("Trailer", "Grpc-Status")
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
			if header[0] != 0 || n < 0 || n > 16<<10 {
				w.Header().Set("Grpc-Status", "8")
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
	backendHTTP := httptest.NewUnstartedServer(backend)
	backendHTTP.EnableHTTP2 = true
	backendHTTP.StartTLS()
	defer backendHTTP.Close()
	roots := x509.NewCertPool()
	roots.AddCert(backendHTTP.Certificate())
	backendURL := backendHTTP.URL

	queue := grpcws.NewQueueBudget(64 << 20)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := tunnel.Config{Routes: map[string]string{method: backendURL}, TLSConfig: &tls.Config{RootCAs: roots}, Authorize: func(context.Context, identity.Principal, string, grpcws.Metadata) identity.Outcome {
		return identity.Allow()
	}, Delegate: func(context.Context, identity.Principal, string, time.Time) (string, error) {
		return "fixture", nil
	}, MaxConcurrentStreams: 8, MaxStreamQueueBytes: 16 << 10, MaxSocketQueueBytes: 128 << 10, QueueBudget: queue, Logger: logger}
	srv, err := wire.New(wire.WithAuthenticator("loadref", auth{}), wire.WithTunnel(cfg), wire.WithLogger(logger))
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(wirePort)))
	if err != nil {
		return err
	}
	httpServer := &http.Server{Handler: srv.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.NotFound(w, r) }))}
	metricsListener, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(metricsPort)))
	if err != nil {
		listener.Close()
		return err
	}
	var started atomic.Bool
	metrics := http.NewServeMux()
	metrics.HandleFunc("/ready", func(w http.ResponseWriter, _ *http.Request) { started.Store(true); w.WriteHeader(http.StatusNoContent) })
	metrics.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"goroutines": runtime.NumGoroutine(), "queue_bytes": queue.QueuedBytes(), "queue_peak_bytes": queue.PeakQueuedBytes(), "queue_rejections": queue.Rejections()})
	})
	metricServer := &http.Server{Handler: metrics}
	go func() { _ = metricServer.Serve(metricsListener) }()
	go func() { _ = httpServer.Serve(listener) }()
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = metricServer.Shutdown(ctx)
	_ = httpServer.Shutdown(ctx)
	_ = srv.Shutdown(ctx)
	return nil
}

func run() error {
	if runtime.GOOS != "linux" {
		return errors.New("loadref requires Linux /proc process counters")
	}
	duration := 2 * time.Minute
	if raw := os.Getenv("WIRE_LOADREF_DURATION"); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < time.Second {
			return fmt.Errorf("invalid WIRE_LOADREF_DURATION %q", raw)
		}
		duration = d
	}
	connections := 500
	if raw := os.Getenv("WIRE_LOADREF_CONNECTIONS"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			return fmt.Errorf("invalid WIRE_LOADREF_CONNECTIONS %q", raw)
		}
		connections = n
	}
	requireReference := os.Getenv("WIRE_LOADREF_REQUIRE_REFERENCE") == "1"
	if requireReference && (connections != 500 || duration < 30*time.Minute) {
		return errors.New("full reference run requires 500 connections per instance and at least 30 minutes")
	}
	self, err := os.Executable()
	if err != nil {
		return err
	}
	processes := make([]*exec.Cmd, 2)
	ports := make([][2]int, 2)
	for i := range processes {
		ports[i][0], err = freePort()
		if err != nil {
			return err
		}
		ports[i][1], err = freePort()
		if err != nil {
			return err
		}
		cmd := exec.Command(self, "-instance", strconv.Itoa(i), "-wire-port", strconv.Itoa(ports[i][0]), "-metrics-port", strconv.Itoa(ports[i][1]))
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		if err = cmd.Start(); err != nil {
			return err
		}
		processes[i] = cmd
	}
	defer func() {
		for _, p := range processes {
			if p.Process != nil {
				if p.Process.Signal(os.Interrupt) != nil {
					_ = p.Process.Kill()
				}
				_ = p.Wait()
			}
		}
	}()
	for i := range processes {
		if err = waitReady(ports[i][1]); err != nil {
			return err
		}
	}
	proxyPort, err := freePort()
	if err != nil {
		return err
	}
	targets := make([]*url.URL, 2)
	for i := range targets {
		targets[i], _ = url.Parse("http://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(ports[i][0])))
	}
	proxyMux := http.NewServeMux()
	for i, target := range targets {
		i, target := i, target
		proxyMux.Handle("/"+string(rune('a'+i))+"/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			r.URL.Path = strings.TrimPrefix(r.URL.Path, "/"+string(rune('a'+i)))
			r.Header.Set("Authorization", "Bearer fixture")
			httputil.NewSingleHostReverseProxy(target).ServeHTTP(w, r)
		}))
	}
	proxyListener, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(proxyPort)))
	if err != nil {
		return err
	}
	proxyServer := &http.Server{Handler: proxyMux}
	go func() { _ = proxyServer.Serve(proxyListener) }()
	defer proxyServer.Close()
	result := result{Started: time.Now().UTC().Format(time.RFC3339Nano), ConnectionsPerInstance: connections, StreamsPerConnection: 8, Host: readHostInfo()}
	methodDesc, err := grpcws.NewMethod(method, grpcws.BidiStreamMode, jsonCodec[message]{}, jsonCodec[message]{})
	if err != nil {
		return err
	}
	var histMu sync.Mutex
	latencies := make([]time.Duration, 0, connections*16)
	var messages, failures atomic.Uint64
	clients := make([]*grpcws.Client, 0, connections*2)
	streams := make([]*grpcws.BidiStream[message, message], 0, connections*16)
	ctx, cancel := context.WithTimeout(context.Background(), duration+2*time.Minute)
	defer cancel()
	stopSamples := make(chan struct{})
	var stopSamplesOnce sync.Once
	defer stopSamplesOnce.Do(func() { close(stopSamples) })
	sampleResults := make([][]sample, 2)
	var sampleWG sync.WaitGroup
	for i, p := range processes {
		sampleWG.Add(1)
		go func(i, pid, port int) {
			defer sampleWG.Done()
			sampleResults[i] = sampleProcess(pid, port, stopSamples)
		}(i, p.Process.Pid, ports[i][1])
	}
	for inst := range 2 {
		for c := 0; c < connections; c++ {
			wsURL := fmt.Sprintf("ws://127.0.0.1:%d/%c/_fw/grpc-ws", proxyPort, 'a'+inst)
			client, e := grpcws.Dial(ctx, wsURL, grpcws.WithOrigin("http://127.0.0.1:"+strconv.Itoa(proxyPort)))
			if e != nil {
				return fmt.Errorf("dial instance %d connection %d: %w", inst, c, e)
			}
			clients = append(clients, client)
			for j := 0; j < 8; j++ {
				stream, e := grpcws.OpenBidiStreamMethod(ctx, client, methodDesc)
				if e != nil {
					return e
				}
				streams = append(streams, stream)
				go func(s *grpcws.BidiStream[message, message], slow bool) {
					seq := uint64(0)
					ticker := time.NewTicker(time.Second)
					defer ticker.Stop()
					for {
						select {
						case <-ctx.Done():
							return
						case <-ticker.C:
							seq++
							sent := time.Now()
							if e := s.Send(message{Sent: sent.UnixNano(), Sequence: seq, Data: make([]byte, 1024)}); e != nil {
								failures.Add(1)
								return
							}
							if slow && seq%8 != 0 {
								continue
							}
							readCount := 1
							if slow {
								readCount = 8
							}
							for range readCount {
								got, e := s.Recv()
								if e != nil {
									failures.Add(1)
									return
								}
								messages.Add(1)
								histMu.Lock()
								latencies = append(latencies, time.Since(time.Unix(0, got.Sent)))
								histMu.Unlock()
							}
						}
					}
				}(stream, j == 0 && c%10 == 0)
			}
		}
	}
	if err = waitDuration(ctx, duration); err != nil {
		return err
	}
	stopSamplesOnce.Do(func() { close(stopSamples) })
	sampleWG.Wait()
	result.Ended = time.Now().UTC().Format(time.RFC3339Nano)
	result.Duration = duration.String()
	result.Messages = messages.Load()
	result.Errors = failures.Load()
	for _, client := range clients {
		_ = client.Close()
	}
	for _, stream := range streams {
		_ = stream.Close()
	}
	for i, p := range processes {
		final, e := sampleAfterDrain(p.Process.Pid, ports[i][1])
		if e != nil {
			return e
		}
		sampleResults[i] = append(sampleResults[i], final)
	}
	if len(latencies) > 0 {
		sortDurations(latencies)
		result.P50MS = percentile(latencies, .50).Seconds() * 1000
		result.P95MS = percentile(latencies, .95).Seconds() * 1000
		result.P99MS = percentile(latencies, .99).Seconds() * 1000
	}
	for i, p := range processes {
		result.Instances = append(result.Instances, instanceResult{Name: fmt.Sprintf("instance-%c", 'a'+i), PID: p.Process.Pid, Samples: sampleResults[i]})
	}
	result.BudgetCheck = map[string]bool{"connections": connections >= 1, "reference_scale": connections == 500, "streams": len(streams) == 2*connections*8, "no_errors": result.Errors == 0, "stream_p95": false, "stream_p99": false, "resource_samples": hasSamples(result.Instances), "rss_under_2g": allRSSBelow(result.Instances, 2*1024*1024), "cpu_under_70pct": false, "queue_under_64m": allQueueBelow(result.Instances, 64<<20), "credits_released": allQueuesEmpty(result.Instances), "frame_boundary": false, "recovery": false, "postgres_recovery": false}
	if err := writeResult(result); err != nil {
		return err
	}
	for name, ok := range result.BudgetCheck {
		if !ok && (requireReference || name != "recovery" && name != "postgres_recovery" && name != "cpu_under_70pct" && name != "reference_scale" && name != "stream_p95" && name != "stream_p99" && name != "frame_boundary") {
			return fmt.Errorf("reference budget exceeded: %s", name)
		}
	}
	return nil
}

func freePort() (int, error) {
	l, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		return 0, e
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}
func waitReady(port int) error {
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		resp, e := http.Get("http://127.0.0.1:" + strconv.Itoa(port) + "/ready")
		if e == nil {
			resp.Body.Close()
			if resp.StatusCode == 204 {
				return nil
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	return errors.New("instance readiness timed out")
}
func waitDuration(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
func sampleProcess(pid, port int, done <-chan struct{}) []sample {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	var out []sample
	for {
		s, e := readRuntimeSample(pid, port)
		if e != nil {
			return out
		}
		out = append(out, s)
		select {
		case <-ticker.C:
		case <-done:
			return out
		}
	}
}
func readRuntimeSample(pid, port int) (sample, error) {
	rss, cpu, err := readProc(pid)
	if err != nil {
		return sample{}, err
	}
	resp, err := http.Get("http://127.0.0.1:" + strconv.Itoa(port) + "/metrics")
	if err != nil {
		return sample{}, err
	}
	defer resp.Body.Close()
	var runtimeStats struct {
		Goroutines      int    `json:"goroutines"`
		QueueBytes      int    `json:"queue_bytes"`
		QueuePeakBytes  int    `json:"queue_peak_bytes"`
		QueueRejections uint64 `json:"queue_rejections"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&runtimeStats); err != nil {
		return sample{}, err
	}
	return sample{rss, runtimeStatsDuration(cpu), runtimeStats.Goroutines, runtimeStats.QueueBytes, runtimeStats.QueuePeakBytes, runtimeStats.QueueRejections}, nil
}
func sampleAfterDrain(pid, port int) (sample, error) {
	deadline := time.Now().Add(5 * time.Second)
	var latest sample
	for {
		current, err := readRuntimeSample(pid, port)
		if err != nil {
			return sample{}, err
		}
		latest = current
		if current.QueueBytes == 0 || time.Now().After(deadline) {
			return latest, nil
		}
		time.Sleep(100 * time.Millisecond)
	}
}
func readProc(pid int) (int64, uint64, error) {
	status, e := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if e != nil {
		return 0, 0, e
	}
	var rss int64
	for _, line := range strings.Split(string(status), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			_, _ = fmt.Sscanf(line, "VmRSS: %d kB", &rss)
		}
	}
	stat, e := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if e != nil {
		return 0, 0, e
	}
	fields := strings.Fields(string(stat))
	if len(fields) < 15 {
		return 0, 0, errors.New("invalid proc stat")
	}
	ut, _ := strconv.ParseUint(fields[13], 10, 64)
	st, _ := strconv.ParseUint(fields[14], 10, 64)
	return rss, ut + st, nil
}
func runtimeStatsDuration(ticks uint64) time.Duration {
	return time.Duration(ticks) * 10 * time.Millisecond
}

func readHostInfo() hostInfo {
	info := hostInfo{OS: runtime.GOOS, Arch: runtime.GOARCH, Go: runtime.Version(), LogicalCPUs: runtime.NumCPU(), SourceCommit: os.Getenv("GITHUB_SHA")}
	if cpu, err := os.ReadFile("/proc/cpuinfo"); err == nil {
		for _, line := range strings.Split(string(cpu), "\n") {
			if strings.HasPrefix(line, "model name") {
				parts := strings.SplitN(line, ":", 2)
				if len(parts) == 2 {
					info.CPUModel = strings.TrimSpace(parts[1])
				}
				break
			}
		}
	}
	if mem, err := os.ReadFile("/proc/meminfo"); err == nil {
		var kib uint64
		for _, line := range strings.Split(string(mem), "\n") {
			if strings.HasPrefix(line, "MemTotal:") {
				_, _ = fmt.Sscanf(line, "MemTotal: %d kB", &kib)
				break
			}
		}
		info.MemoryBytes = kib * 1024
	}
	return info
}
func percentile(x []time.Duration, p float64) time.Duration {
	if len(x) == 0 {
		return 0
	}
	i := int(float64(len(x)-1) * p)
	return x[i]
}
func sortDurations(x []time.Duration) {
	for i := 1; i < len(x); i++ {
		for j := i; j > 0 && x[j] < x[j-1]; j-- {
			x[j], x[j-1] = x[j-1], x[j]
		}
	}
}
func allRSSBelow(xs []instanceResult, n int64) bool {
	if !hasSamples(xs) {
		return false
	}
	for _, x := range xs {
		for _, s := range x.Samples {
			if s.RSSKiB > n {
				return false
			}
		}
	}
	return true
}
func allQueueBelow(xs []instanceResult, n int) bool {
	if !hasSamples(xs) {
		return false
	}
	for _, x := range xs {
		for _, s := range x.Samples {
			if s.QueuePeakBytes > n {
				return false
			}
		}
	}
	return true
}
func hasSamples(xs []instanceResult) bool {
	if len(xs) != 2 {
		return false
	}
	for _, x := range xs {
		if len(x.Samples) == 0 {
			return false
		}
	}
	return true
}
func allQueuesEmpty(xs []instanceResult) bool {
	if len(xs) == 0 {
		return false
	}
	for _, x := range xs {
		if len(x.Samples) == 0 || x.Samples[len(x.Samples)-1].QueueBytes != 0 {
			return false
		}
	}
	return true
}
func writeResult(r result) error {
	raw, e := json.MarshalIndent(r, "", "  ")
	if e != nil {
		return e
	}
	if p := os.Getenv("WIRE_LOADREF_RESULTS"); p != "" {
		if e = os.WriteFile(p, append(raw, '\n'), 0600); e != nil {
			return e
		}
	}
	fmt.Println(string(raw))
	return nil
}
