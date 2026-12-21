//go:build !js || !wasm

package wire_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/gateway"
	"github.com/monstercameron/GoWebFrameWire/identity"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

const pressureSSEName = "pressure.live"

type pressureSSERequest struct{ Active bool }
type pressureSSEEvent struct {
	Sequence uint64 `json:"sequence"`
	SentNS   int64  `json:"sent_ns"`
}

type pressureAuthenticator struct{}

func (pressureAuthenticator) Authenticate(context.Context, identity.Credential, string) (identity.Principal, identity.Outcome) {
	return identity.Principal{Issuer: "load.test", Subject: "load-user", Tenant: "load-tenant", Audience: "load-app", ExpiresAt: time.Now().Add(time.Hour)}, identity.Allow()
}

type pressureInstance struct {
	server *httptest.Server
	conns  atomic.Int64
	app    atomic.Pointer[pressureWire]
}

type pressureWire struct {
	server  *wire.Server
	handler http.Handler
}

func newPressureWire(t *testing.T) *pressureWire {
	t.Helper()
	reg := rpc.NewRegistry()
	stream := rpc.Stream[pressureSSERequest, pressureSSEEvent](reg, pressureSSEName)
	app, err := wire.New(
		wire.WithRegistry(reg),
		wire.WithAuthenticator("load-app", pressureAuthenticator{}),
		wire.WithStream(stream, func(ctx context.Context, req pressureSSERequest, out *rpc.StreamWriter[pressureSSEEvent]) error {
			if !req.Active {
				<-ctx.Done()
				return ctx.Err()
			}
			ticker := time.NewTicker(20 * time.Millisecond)
			defer ticker.Stop()
			var sequence uint64
			for {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-ticker.C:
					sequence++
					if err := out.Send(pressureSSEEvent{Sequence: sequence, SentNS: time.Now().UnixNano()}); err != nil {
						return err
					}
				}
			}
		}, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }),
	)
	if err != nil {
		t.Fatal(err)
	}
	return &pressureWire{server: app, handler: app.Wrap(app.Binding().HTTPHandler())}
}

func startPressureInstance(t *testing.T) *pressureInstance {
	t.Helper()
	instance := new(pressureInstance)
	instance.app.Store(newPressureWire(t))
	httpServer := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		instance.app.Load().handler.ServeHTTP(w, r)
	}))
	instance.server = httpServer
	httpServer.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			// ConnState transitions are balanced for the HTTP/2 connection too.
			instance.conns.Add(1)
		case http.StateClosed, http.StateHijacked:
			instance.conns.Add(-1)
		}
	}
	httpServer.Start()
	t.Cleanup(func() {
		httpServer.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if current := instance.app.Load(); current != nil {
			_ = current.server.Shutdown(ctx)
		}
	})
	return instance
}

func (i *pressureInstance) restart(t *testing.T) time.Duration {
	t.Helper()
	replacement := newPressureWire(t)
	old := i.app.Swap(replacement)
	started := time.Now()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := old.server.Shutdown(ctx); err != nil {
		t.Fatalf("drain previous Wire instance: %v", err)
	}
	return time.Since(started)
}

type pressureFront struct {
	server *httptest.Server
	conns  atomic.Int64
	client *http.Client
}

func startPressureFront(t *testing.T, a, b *pressureInstance) *pressureFront {
	t.Helper()
	urlA, err := url.Parse(a.server.URL)
	if err != nil {
		t.Fatal(err)
	}
	urlB, err := url.Parse(b.server.URL)
	if err != nil {
		t.Fatal(err)
	}
	route, err := gateway.New(
		gateway.WithUpstream("a.load.test", gateway.Upstream{Target: urlA, Ready: func(context.Context) error { return nil }}),
		gateway.WithUpstream("b.load.test", gateway.Upstream{Target: urlB, Ready: func(context.Context) error { return nil }}),
	)
	if err != nil {
		t.Fatal(err)
	}
	front := httptest.NewUnstartedServer(route.Handler())
	front.EnableHTTP2 = true
	f := &pressureFront{server: front}
	front.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			f.conns.Add(1)
		case http.StateClosed, http.StateHijacked:
			f.conns.Add(-1)
		}
	}
	front.StartTLS()
	f.client = front.Client()
	t.Cleanup(func() {
		front.Close()
		f.client.CloseIdleConnections()
		_ = route.Shutdown(context.Background())
	})
	return f
}

type pressureHistogram struct {
	mu    sync.Mutex
	count uint64
	bins  [13]uint64
}

var pressureBounds = [...]time.Duration{time.Millisecond, 2 * time.Millisecond, 5 * time.Millisecond, 10 * time.Millisecond, 20 * time.Millisecond, 50 * time.Millisecond, 100 * time.Millisecond, 200 * time.Millisecond, 500 * time.Millisecond, time.Second, 2 * time.Second, 5 * time.Second}

func (h *pressureHistogram) add(d time.Duration) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.count++
	for i, bound := range pressureBounds {
		if d <= bound {
			h.bins[i]++
			return
		}
	}
	h.bins[len(h.bins)-1]++
}

func (h *pressureHistogram) percentile(p uint64) string {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.count == 0 {
		return "n/a"
	}
	want := (h.count*p + 99) / 100
	var seen uint64
	for i, count := range h.bins {
		seen += count
		if seen >= want {
			if i == len(pressureBounds) {
				return ">5s"
			}
			return pressureBounds[i].String()
		}
	}
	return "n/a"
}

func (h *pressureHistogram) snapshot() []uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]uint64(nil), h.bins[:]...)
}

func openPressureSSE(ctx context.Context, client *http.Client, frontURL, host string, active bool) (*http.Response, error) {
	body, err := json.Marshal(pressureSSERequest{Active: active})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, frontURL+"/_fw/rpc/"+pressureSSEName, strings.NewReader(string(body)))
	if err != nil {
		return nil, err
	}
	req.Host = host
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer local-pressure")
	return client.Do(req)
}

func readPressureEvent(reader *bufio.Reader) (pressureSSEEvent, error) {
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return pressureSSEEvent{}, err
		}
		data, ok := strings.CutPrefix(strings.TrimSpace(line), "data: ")
		if !ok {
			continue
		}
		var event pressureSSEEvent
		if err := json.Unmarshal([]byte(data), &event); err != nil {
			return pressureSSEEvent{}, err
		}
		return event, nil
	}
}

// TestWireLocalPressureSoak is an opt-in local fixture. Set
// WIRE_PRESSURE_DURATION (for example 20m) to run it. It creates two HTTPS/2
// Wire instances behind the real local HTTP/2 gateway and runs SSE streams.
func TestWireLocalPressureSoak(t *testing.T) {
	duration, err := time.ParseDuration(os.Getenv("WIRE_PRESSURE_DURATION"))
	if err != nil || duration <= 0 {
		t.Skip("set WIRE_PRESSURE_DURATION to run the local pressure soak")
	}
	sizes := []int{1, 2, 4}
	if raw := os.Getenv("WIRE_PRESSURE_SIZES"); raw != "" {
		sizes = nil
		for _, item := range strings.Split(raw, ",") {
			n, parseErr := strconv.Atoi(strings.TrimSpace(item))
			if parseErr != nil || n < 1 || n > 64 {
				t.Fatalf("invalid WIRE_PRESSURE_SIZES value %q", item)
			}
			sizes = append(sizes, n)
		}
	}
	if len(sizes) == 0 {
		t.Fatal("no pressure sizes configured")
	}
	phase := duration / time.Duration(len(sizes))
	if phase < time.Second {
		t.Fatal("pressure duration is too short for configured size count")
	}

	instanceA, instanceB := startPressureInstance(t), startPressureInstance(t)
	front := startPressureFront(t, instanceA, instanceB)
	var output strings.Builder
	_, _ = fmt.Fprintf(&output, "{\"toolchain\":%q,\"goos\":%q,\"goarch\":%q,\"cpu_count\":%d,\"transport\":\"HTTP/2 client-to-Gateway SSE; HTTP/1.1 Gateway-to-Wire backends\",\"duration\":%q,\"latency_histogram_upper_bounds_ms\":[1,2,5,10,20,50,100,200,500,1000,2000,5000,\"overflow\"],\"sizes\":[", runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), duration.String())
	for phaseIndex, size := range sizes {
		if phaseIndex != 0 {
			output.WriteByte(',')
		}
		idleCount, activeCount := size*2, size*2
		ctx, cancel := context.WithCancel(t.Context())
		var idleBodies []*http.Response
		var activeWG sync.WaitGroup
		hist := new(pressureHistogram)
		var readErrors atomic.Uint64
		var memBefore, memAfter runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&memBefore)
		goroutinesBefore := runtime.NumGoroutine()
		start := time.Now()
		for i := 0; i < idleCount+activeCount; i++ {
			isActive := i >= idleCount
			host := "a.load.test"
			if i%2 != 0 {
				host = "b.load.test"
			}
			resp, doErr := openPressureSSE(ctx, front.client, front.server.URL, host, isActive)
			if doErr != nil {
				cancel()
				t.Fatalf("open %s subscription: %v", host, doErr)
			}
			if resp.ProtoMajor != 2 || resp.StatusCode != http.StatusOK {
				cancel()
				t.Fatalf("got %s status %d, want HTTP/2 200", resp.Proto, resp.StatusCode)
			}
			if !isActive {
				idleBodies = append(idleBodies, resp)
				continue
			}
			activeWG.Add(1)
			go func(resp *http.Response) {
				defer activeWG.Done()
				reader := bufio.NewReader(resp.Body)
				for {
					line, readErr := reader.ReadString('\n')
					if readErr != nil {
						if !errors.Is(readErr, context.Canceled) && ctx.Err() == nil {
							readErrors.Add(1)
						}
						return
					}
					data, ok := strings.CutPrefix(strings.TrimSpace(line), "data: ")
					if !ok {
						continue
					}
					var event pressureSSEEvent
					if json.Unmarshal([]byte(data), &event) != nil || event.SentNS == 0 {
						readErrors.Add(1)
						continue
					}
					hist.add(time.Since(time.Unix(0, event.SentNS)))
				}
			}(resp)
		}
		runtime.ReadMemStats(&memAfter)
		goroutinesDuring := runtime.NumGoroutine()
		socketsDuring := front.conns.Load() + instanceA.conns.Load() + instanceB.conns.Load()
		if socketsDuring < 1 {
			t.Fatalf("size %d has no live TCP sockets during measurement", size)
		}
		timer := time.NewTimer(phase)
		<-timer.C
		elapsed := time.Since(start)
		cancel()
		for _, resp := range idleBodies {
			_ = resp.Body.Close()
		}
		activeWG.Wait()
		front.client.CloseIdleConnections()
		runtime.GC()
		cleanupDeadline := time.Now().Add(2 * time.Second)
		for runtime.NumGoroutine() > goroutinesBefore+8 && time.Now().Before(cleanupDeadline) {
			runtime.Gosched()
		}
		goroutineGrowth := runtime.NumGoroutine() - goroutinesBefore
		if goroutineGrowth > 8 {
			t.Fatalf("size %d left %d extra goroutines after all streams closed", size, goroutineGrowth)
		}
		perSocket := int64(memAfter.HeapAlloc) - int64(memBefore.HeapAlloc)
		if perSocket < 0 {
			perSocket = 0
		}
		perSocket /= socketsDuring
		bins, _ := json.Marshal(hist.snapshot())
		_, _ = fmt.Fprintf(&output, "{\"size_per_instance\":%d,\"idle_streams\":%d,\"active_streams\":%d,\"elapsed\":%q,\"events\":%d,\"errors\":%d,\"p50_upper_bound\":%q,\"p95_upper_bound\":%q,\"p99_upper_bound\":%q,\"latency_histogram\":%s,\"heap_delta_bytes\":%d,\"heap_delta_bytes_per_live_tcp_socket\":%d,\"live_goroutine_delta\":%d,\"goroutines_per_live_tcp_socket\":%.3f,\"goroutine_growth_after_close\":%d,\"live_tcp_sockets\":%d}", size, idleCount, activeCount, elapsed.String(), hist.count, readErrors.Load(), hist.percentile(50), hist.percentile(95), hist.percentile(99), bins, int64(memAfter.HeapAlloc)-int64(memBefore.HeapAlloc), perSocket, goroutinesDuring-goroutinesBefore, float64(goroutinesDuring-goroutinesBefore)/float64(socketsDuring), goroutineGrowth, socketsDuring)
		if hist.count == 0 || readErrors.Load() != 0 {
			t.Fatalf("phase size %d got %d events and %d read errors", size, hist.count, readErrors.Load())
		}
	}
	// Keep B active while replacing A's Wire.Server behind the same proxy route.
	restartCtx, stopRestartProbe := context.WithCancel(t.Context())
	probeB, err := openPressureSSE(restartCtx, front.client, front.server.URL, "b.load.test", true)
	if err != nil || probeB.ProtoMajor != 2 || probeB.StatusCode != http.StatusOK {
		stopRestartProbe()
		t.Fatalf("open B restart-survival probe: response=%v error=%v", probeB, err)
	}
	probeBReader := bufio.NewReader(probeB.Body)
	beforeRestart, err := readPressureEvent(probeBReader)
	if err != nil {
		stopRestartProbe()
		t.Fatalf("read B before restart: %v", err)
	}
	restartDuration := instanceA.restart(t)
	recoveryStarted := time.Now()
	recoveredA, err := openPressureSSE(restartCtx, front.client, front.server.URL, "a.load.test", true)
	if err != nil || recoveredA.ProtoMajor != 2 || recoveredA.StatusCode != http.StatusOK {
		stopRestartProbe()
		t.Fatalf("open A after restart: response=%v error=%v", recoveredA, err)
	}
	afterRestart, err := readPressureEvent(bufio.NewReader(recoveredA.Body))
	if err != nil {
		stopRestartProbe()
		t.Fatalf("read A after restart: %v", err)
	}
	if _, err := readPressureEvent(probeBReader); err != nil {
		stopRestartProbe()
		t.Fatalf("B did not continue during A restart: %v", err)
	}
	recoveryDuration := time.Since(recoveryStarted)
	stopRestartProbe()
	_ = probeB.Body.Close()
	_ = recoveredA.Body.Close()
	output.WriteString("],\"rolling_restart\":{")
	_, _ = fmt.Fprintf(&output, "\"wire_server_drain\":%q,\"recovery_to_first_event\":%q,\"surviving_instance_event_before\":%d,\"restarted_instance_event_after\":%d,\"surviving_instance_continued\":true}}", restartDuration.String(), recoveryDuration.String(), beforeRestart.Sequence, afterRestart.Sequence)
	result := output.String()
	t.Log(result)
	if path := os.Getenv("WIRE_PRESSURE_RESULTS"); path != "" {
		if err := os.WriteFile(path, []byte(result+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
}
