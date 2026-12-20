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
)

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
