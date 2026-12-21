package native

import (
	"context"
	"errors"
	"io"
	"net/http/httptest"
	"runtime"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
)

const (
	pressureSlowMethod = "/interop.Pressure/Slow"
	pressureFastMethod = "/interop.Pressure/Fast"
	pressureFeedMethod = "/interop.Pressure/Feed"
)

type pressureCursor struct{ After uint64 }

type pressureEvent struct{ Cursor uint64 }

func TestGRPCWSSubscriptionIdleActiveAndRestartRecovery(t *testing.T) {
	started := make(chan uint64, 4)
	stopped := make(chan uint64, 4)
	newServer := func() *httptest.Server {
		srv := grpcws.NewServer()
		grpcws.RegisterServerStream(srv, pressureFeedMethod, typedJSONCodec[pressureCursor]{}, typedJSONCodec[pressureEvent]{}, func(ctx context.Context, req pressureCursor, w *grpcws.ServerStreamWriter[pressureEvent]) error {
			started <- req.After
			defer func() { stopped <- req.After }()
			if req.After != 0 {
				if err := w.Send(pressureEvent{Cursor: req.After + 1}); err != nil {
					return err
				}
			}
			<-ctx.Done()
			return ctx.Err()
		})
		return httptest.NewServer(srv)
	}
	dial := func(ctx context.Context, front *httptest.Server) *grpcws.Client {
		t.Helper()
		client, err := grpcws.Dial(ctx, "ws"+front.URL[len("http"):]+"/_fw/grpc-ws")
		if err != nil {
			t.Fatal(err)
		}
		return client
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	front := newServer()
	client := dial(ctx, front)
	idleCtx, stopIdle := context.WithCancel(ctx)
	_, err := grpcws.OpenServerStream(idleCtx, client, pressureFeedMethod, pressureCursor{}, typedJSONCodec[pressureCursor]{}, typedJSONCodec[pressureEvent]{})
	if err != nil {
		t.Fatal(err)
	}
	activeCtx, stopActive := context.WithCancel(ctx)
	active, err := grpcws.OpenServerStream(activeCtx, client, pressureFeedMethod, pressureCursor{After: 40}, typedJSONCodec[pressureCursor]{}, typedJSONCodec[pressureEvent]{})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("subscriptions did not start")
		}
	}
	event, err := active.Recv()
	if err != nil || event.Cursor != 41 {
		t.Fatalf("got event %#v, %v; want cursor 41", event, err)
	}
	select {
	case stoppedCursor := <-stopped:
		if stoppedCursor == 0 {
			t.Fatal("idle subscription stopped before cancellation")
		}
	default:
	}

	// A restart drops the socket. Reconnect and resume with the last
	// application-acknowledged cursor; the replacement backend returns 42.
	front.Close()
	_ = client.Close()
	stopIdle()
	stopActive()
	for range 2 {
		select {
		case <-stopped:
		case <-ctx.Done():
			t.Fatal("handlers did not stop after backend restart")
		}
	}

	front = newServer()
	t.Cleanup(front.Close)
	client = dial(ctx, front)
	t.Cleanup(func() { _ = client.Close() })
	resumed, err := grpcws.OpenServerStream(ctx, client, pressureFeedMethod, pressureCursor{After: event.Cursor}, typedJSONCodec[pressureCursor]{}, typedJSONCodec[pressureEvent]{})
	if err != nil {
		t.Fatal(err)
	}
	recovered, err := resumed.Recv()
	if err != nil || recovered.Cursor != 42 {
		t.Fatalf("recovered event = %#v, %v; want cursor 42", recovered, err)
	}
	_ = resumed.Close()
}

func FuzzGRPCWSLifecycleSequence(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0, 0, 0, 1, 2, 3})
	f.Add([]byte{1, 1, 3, 0, 2})
	f.Fuzz(func(t *testing.T, ops []byte) {
		if len(ops) > 32 {
			t.Skip()
		}
		budget := grpcws.NewQueueBudget(128)
		srv := grpcws.NewServer(
			grpcws.WithMaxStreamQueueBytes(64),
			grpcws.WithMaxSocketQueueBytes(128),
			grpcws.WithQueueBudget(budget),
		)
		done := make(chan struct{})
		grpcws.RegisterClientStream(srv, pressureFastMethod, grpcws.RawBytesCodec{}, grpcws.StringCodec{}, func(_ context.Context, reader *grpcws.ClientStreamReader[[]byte]) (string, error) {
			defer close(done)
			for {
				if _, err := reader.Recv(); err != nil {
					if errors.Is(err, io.EOF) || errors.Is(err, context.Canceled) {
						return "done", nil
					}
					return "", err
				}
			}
		})
		front := httptest.NewServer(srv)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		client, err := grpcws.Dial(ctx, "ws"+front.URL[len("http"):]+"/_fw/grpc-ws")
		if err != nil {
			cancel()
			front.Close()
			t.Fatal(err)
		}
		streamCtx, cancelStream := context.WithCancel(ctx)
		stream, err := grpcws.OpenClientStream(streamCtx, client, pressureFastMethod, grpcws.RawBytesCodec{}, grpcws.StringCodec{})
		if err != nil {
			cancelStream()
			cancel()
			_ = client.Close()
			front.Close()
			t.Fatal(err)
		}
		payload := []byte("x")
		for _, op := range ops {
			switch op % 4 {
			case 0:
				_ = stream.Send(payload)
			case 1:
				_ = stream.Close()
			case 2:
				cancelStream()
			case 3:
				_ = client.Close()
			}
		}
		cancelStream()
		_ = stream.Close()
		_ = client.Close()
		for budget.QueuedBytes() != 0 {
			select {
			case <-ctx.Done():
				cancel()
				front.Close()
				t.Fatalf("lifecycle sequence %x retained %d queue bytes", ops, budget.QueuedBytes())
			default:
				runtime.Gosched()
			}
		}
		select {
		case <-done:
		case <-ctx.Done():
			cancel()
			front.Close()
			t.Fatalf("lifecycle sequence %x left handler running", ops)
		}
		cancel()
		front.Close()
	})
}

// TestGRPCWSPressureUsesCreditsAndIsolatesStreams exercises real v1.14.2
// tunnel dispatch and queue accounting with two calls on one WebSocket.
func TestGRPCWSPressureUsesCreditsAndIsolatesStreams(t *testing.T) {
	const (
		streamLimit = 256
		socketLimit = 128
		appLimit    = 100
		messageSize = 32
	)
	budget := grpcws.NewQueueBudget(appLimit)
	srv := grpcws.NewServer(
		grpcws.WithMaxStreamQueueBytes(streamLimit),
		grpcws.WithMaxSocketQueueBytes(socketLimit),
		grpcws.WithQueueBudget(budget),
	)

	var slowStarted = make(chan struct{}, 1)
	var slowDone = make(chan struct{}, 3)
	grpcws.RegisterClientStream(srv, pressureSlowMethod, grpcws.RawBytesCodec{}, grpcws.StringCodec{}, func(ctx context.Context, _ *grpcws.ClientStreamReader[[]byte]) (string, error) {
		slowStarted <- struct{}{}
		defer func() { slowDone <- struct{}{} }()
		<-ctx.Done()
		return "cancelled", ctx.Err()
	})
	fastRequests := make(chan struct{}, 2)
	grpcws.RegisterClientStream(srv, pressureFastMethod, grpcws.RawBytesCodec{}, grpcws.StringCodec{}, func(_ context.Context, r *grpcws.ClientStreamReader[[]byte]) (string, error) {
		for {
			if _, err := r.Recv(); err != nil {
				if errors.Is(err, context.Canceled) {
					return "", err
				}
				if errors.Is(err, io.EOF) {
					return "fast", nil
				}
				return "", err
			}
			fastRequests <- struct{}{}
		}
	})

	front := httptest.NewServer(srv)
	t.Cleanup(front.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	client, err := grpcws.Dial(ctx, "ws"+front.URL[len("http"):]+"/_fw/grpc-ws")
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = client.Close() }) // Also release the socket on an early assertion failure.
	slow, err := grpcws.OpenClientStream(ctx, client, pressureSlowMethod, grpcws.RawBytesCodec{}, grpcws.StringCodec{})
	if err != nil {
		t.Fatal(err)
	}
	fast, err := grpcws.OpenClientStream(ctx, client, pressureFastMethod, grpcws.RawBytesCodec{}, grpcws.StringCodec{})
	if err != nil {
		_ = client.Close()
		t.Fatal(err)
	}
	defer func() { _ = fast.Close() }()

	select {
	case <-slowStarted:
	case <-ctx.Done():
		t.Fatal("slow handler did not start before deadline")
	}
	message := make([]byte, messageSize)
	if err := slow.Send(message); err != nil {
		t.Fatal(err)
	}
	waitPressure(t, ctx, func() bool { return budget.QueuedBytes() >= messageSize+5 })
	if err := fast.Send(message); err != nil {
		t.Fatalf("fast call send failed while slow call held credits: %v", err)
	}
	select {
	case <-fastRequests:
	case <-ctx.Done():
		t.Fatal("fast call did not make progress while slow call held credits")
	}
	if got := budget.QueuedBytes(); got > socketLimit || got > appLimit {
		t.Fatalf("got %d retained bytes, want within socket %d and app %d limits", got, socketLimit, appLimit)
	}
	if got := budget.PeakQueuedBytes(); got > appLimit {
		t.Fatalf("got peak %d retained bytes, want <= app limit %d", got, appLimit)
	}
	t.Logf("pressure sample: app_budget_bytes=%d peak_queued_bytes=%d rejected_payloads=%d", budget.QueuedBytes(), budget.PeakQueuedBytes(), budget.Rejections())

	// The slow call keeps one payload charged. The small application budget
	// rejects a later payload and closing the call returns its retained credits.
	for i := 0; i < 8 && budget.Rejections() == 0; i++ {
		if err := slow.Send(message); err != nil {
			break
		}
	}
	waitPressure(t, ctx, func() bool { return budget.Rejections() != 0 })
	if err := slow.Close(); err != nil {
		t.Fatalf("close slow stream: %v", err)
	}
	waitPressure(t, ctx, func() bool { return budget.QueuedBytes() <= messageSize+5 })
	if err := fast.Send(message); err != nil {
		t.Fatalf("fast call stopped after slow stream reset: %v", err)
	}
	select {
	case <-fastRequests:
	case <-ctx.Done():
		t.Fatal("fast call stopped progressing after slow stream reset")
	}
	select {
	case <-slowDone:
	case <-ctx.Done():
		t.Fatal("reset handler did not exit before the next case")
	}

	// Canceling an individual call context also resets only that stream and
	// releases its retained payload while the multiplexed socket stays open.
	cancelCtx, cancelCall := context.WithCancel(ctx)
	defer cancelCall()
	cancelled, err := grpcws.OpenClientStream(cancelCtx, client, pressureSlowMethod, grpcws.RawBytesCodec{}, grpcws.StringCodec{})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-slowStarted:
	case <-ctx.Done():
		t.Fatal("cancelled handler did not start before deadline")
	}
	if err := cancelled.Send(message); err != nil {
		t.Fatal(err)
	}
	waitPressure(t, ctx, func() bool { return budget.QueuedBytes() >= messageSize+5 })
	cancelCall()
	waitPressure(t, ctx, func() bool { return budget.QueuedBytes() == 0 })
	select {
	case <-slowDone:
	case <-ctx.Done():
		t.Fatal("handler did not exit after call cancellation")
	}

	// Start another stalled stream with retained input, then disconnect the
	// socket to exercise connection-wide cancellation and accounting cleanup.
	disconnected, err := grpcws.OpenClientStream(ctx, client, pressureSlowMethod, grpcws.RawBytesCodec{}, grpcws.StringCodec{})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-slowStarted:
	case <-ctx.Done():
		t.Fatal("second slow handler did not start before deadline")
	}
	if err := disconnected.Send(message); err != nil {
		t.Fatal(err)
	}
	waitPressure(t, ctx, func() bool { return budget.QueuedBytes() >= messageSize+5 })
	// Disconnecting the socket cancels outstanding handlers and releases any
	// queued request bytes. The public budget is the observable cleanup hook.
	if err := client.Close(); err != nil {
		t.Fatalf("close tunnel: %v", err)
	}
	waitPressure(t, ctx, func() bool { return budget.QueuedBytes() == 0 })
	select {
	case <-slowDone:
	case <-ctx.Done():
		t.Fatal("slow handler did not exit after socket disconnect")
	}
}

func waitPressure(t *testing.T, ctx context.Context, ready func() bool) {
	t.Helper()
	for !ready() {
		select {
		case <-ctx.Done():
			t.Fatalf("condition not reached before deadline: %v", ctx.Err())
		default:
			runtime.Gosched()
		}
	}
}
