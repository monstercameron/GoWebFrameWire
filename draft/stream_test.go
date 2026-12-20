package draft

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"testing/synctest"
)

func TestStreamBindsSequenceRevisionAndBackpressure(t *testing.T) {
	var values []Event[string]
	producerStep := 0
	stream, err := New("run-7", 41, Limits{MaxChunks: 2, MaxBytes: 8}, func(_ context.Context, emit func(string, int) error) error {
		producerStep = 1
		if err := emit("one", 3); err != nil {
			return err
		}
		producerStep = 2
		if err := emit("two", 3); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	err = stream.Run(context.Background(), func(event Event[string]) error {
		if int(event.Sequence) != producerStep {
			t.Fatalf("producer step = %d during event %d, want synchronous delivery", producerStep, event.Sequence)
		}
		values = append(values, event)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []Event[string]{
		{RunID: "run-7", Revision: 41, Sequence: 1, Bytes: 3, Value: "one"},
		{RunID: "run-7", Revision: 41, Sequence: 2, Bytes: 3, Value: "two"},
	}
	if !reflect.DeepEqual(values, want) {
		t.Fatalf("events = %#v, want %#v", values, want)
	}
}

func TestStreamRejectsBudgetOverrunEvenWhenProducerIgnoresError(t *testing.T) {
	tests := []struct {
		name   string
		limits Limits
		values []struct {
			value string
			bytes int
		}
	}{
		{name: "chunks", limits: Limits{MaxChunks: 1, MaxBytes: 10}, values: []struct {
			value string
			bytes int
		}{{"one", 1}, {"two", 1}}},
		{name: "bytes", limits: Limits{MaxChunks: 3, MaxBytes: 3}, values: []struct {
			value string
			bytes int
		}{{"one", 2}, {"two", 2}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			stream, err := New("run", 1, test.limits, func(_ context.Context, emit func(string, int) error) error {
				for _, item := range test.values {
					_ = emit(item.value, item.bytes) // Continue to prove Run retains the first stream error.
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			err = stream.Run(context.Background(), func(Event[string]) error { return nil })
			if !errors.Is(err, ErrBudgetExceeded) {
				t.Fatalf("Run error = %v, want %v", err, ErrBudgetExceeded)
			}
		})
	}
}

func TestStreamStopsOnConsumerError(t *testing.T) {
	wantErr := errors.New("consumer stopped")
	secondEmitCalled := false
	stream, err := New("run", 2, Limits{MaxChunks: 4, MaxBytes: 20}, func(_ context.Context, emit func(string, int) error) error {
		if err := emit("first", 5); err != nil {
			return err
		}
		secondEmitCalled = true
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	err = stream.Run(context.Background(), func(Event[string]) error { return wantErr })
	if !errors.Is(err, wantErr) {
		t.Fatalf("Run error = %v, want %v", err, wantErr)
	}
	if secondEmitCalled {
		t.Fatal("producer continued after consumer error")
	}
}

func TestStreamCancellationStopsProducer(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	secondEmitCalled := false
	stream, err := New("run", 9, Limits{MaxChunks: 4, MaxBytes: 20}, func(_ context.Context, emit func(string, int) error) error {
		if err := emit("first", 5); err != nil {
			return err
		}
		secondEmitCalled = true
		return emit("second", 6)
	})
	if err != nil {
		t.Fatal(err)
	}
	err = stream.Run(ctx, func(Event[string]) error {
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context.Canceled", err)
	}
	if secondEmitCalled {
		t.Fatal("producer continued after cancellation")
	}
}

func TestStreamRejectsLateEmitAndSecondRun(t *testing.T) {
	var late func(string, int) error
	stream, err := New("run", 3, Limits{MaxChunks: 2, MaxBytes: 8}, func(_ context.Context, emit func(string, int) error) error {
		late = emit
		return emit("first", 5)
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Run(context.Background(), func(Event[string]) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := late("late", 4); !errors.Is(err, ErrStreamClosed) {
		t.Fatalf("late emit error = %v, want %v", err, ErrStreamClosed)
	}
	if err := stream.Run(context.Background(), func(Event[string]) error { return nil }); !errors.Is(err, ErrStreamUsed) {
		t.Fatalf("second Run error = %v, want %v", err, ErrStreamUsed)
	}
}

func TestStreamRejectsConcurrentEmit(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	stream, err := New("run", 4, Limits{MaxChunks: 3, MaxBytes: 10}, func(_ context.Context, emit func(string, int) error) error {
		firstDone := make(chan error, 1)
		go func() { firstDone <- emit("first", 5) }()
		<-entered
		if err := emit("second", 6); !errors.Is(err, ErrConcurrentEmit) {
			return errors.New("concurrent emit was not rejected")
		}
		close(release)
		return <-firstDone
	})
	if err != nil {
		t.Fatal(err)
	}
	err = stream.Run(context.Background(), func(Event[string]) error {
		close(entered)
		<-release
		return nil
	})
	if !errors.Is(err, ErrConcurrentEmit) {
		t.Fatalf("Run error = %v, want %v", err, ErrConcurrentEmit)
	}
}

func TestStreamWaitsForInFlightDelivery(t *testing.T) {
	consumerErr := errors.New("consumer stopped")
	producerErr := errors.New("producer stopped")
	tests := []struct {
		name       string
		produceErr error
		consumeErr error
		panicValue any
		want       error
	}{
		{name: "success"},
		{name: "consumer fails after producer returns", consumeErr: consumerErr, want: consumerErr},
		{name: "producer fails first", produceErr: producerErr, consumeErr: consumerErr, want: producerErr},
		{name: "producer panics", panicValue: "producer panic"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				type result struct {
					err        error
					panicValue any
				}
				entered := make(chan struct{})
				release := make(chan struct{})
				emitted := make(chan error, 1)
				var retained func(string, int) error
				stream, err := New("run", 1, Limits{MaxChunks: 4, MaxBytes: 20}, func(_ context.Context, emit func(string, int) error) error {
					retained = emit
					go func() { emitted <- emit("first", 5) }()
					<-entered
					if test.panicValue != nil {
						panic(test.panicValue)
					}
					return test.produceErr
				})
				if err != nil {
					t.Fatal(err)
				}
				done := make(chan result, 1)
				go func() {
					var got result
					defer func() {
						got.panicValue = recover()
						done <- got
					}()
					got.err = stream.Run(context.Background(), func(Event[string]) error {
						close(entered)
						<-release
						return test.consumeErr
					})
				}()

				synctest.Wait() // The producer is gone and only the delivery is blocked.
				select {
				case got := <-done:
					t.Errorf("Run finished with %+v during a delivery", got)
					done <- got
				default:
				}
				if err := retained("late", 1); !errors.Is(err, ErrStreamClosed) {
					t.Errorf("late emit error = %v, want %v", err, ErrStreamClosed)
				}
				close(release)

				got := <-done
				if !errors.Is(got.err, test.want) || got.panicValue != test.panicValue {
					t.Errorf("Run = (%v, panic %v), want (%v, panic %v)", got.err, got.panicValue, test.want, test.panicValue)
				}
				if err := <-emitted; !errors.Is(err, test.want) {
					t.Errorf("in-flight emit error = %v, want %v", err, test.want)
				}
			})
		})
	}
}

func TestStreamStopsDeliveryAfterFirstFailure(t *testing.T) {
	consumerErr := errors.New("consumer stopped")
	tests := []struct {
		name       string
		size       int
		cancel     bool
		reenter    bool
		consumeErr error
		deliveries int
		want       error
	}{
		{name: "consumer error", size: 1, consumeErr: consumerErr, deliveries: 1, want: consumerErr},
		{name: "byte budget", size: 11, want: ErrBudgetExceeded},
		{name: "negative size", size: -1, want: ErrInvalidStream},
		{name: "cancellation", size: 1, cancel: true, want: context.Canceled},
		{name: "reentrant emit", size: 1, reenter: true, deliveries: 1, want: ErrConcurrentEmit},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			var retained func(string, int) error
			var first, second error
			stream, err := New("run", 1, Limits{MaxChunks: 4, MaxBytes: 10}, func(_ context.Context, emit func(string, int) error) error {
				retained = emit
				if test.cancel {
					cancel()
				}
				first = emit("first", test.size)
				second = emit("second", 1) // Ignore the failure and keep producing.
				return errors.New("later producer error")
			})
			if err != nil {
				t.Fatal(err)
			}
			deliveries := 0
			got := stream.Run(ctx, func(Event[string]) error {
				deliveries++
				if test.reenter && deliveries == 1 {
					_ = retained("nested", 1) // The outer emit and Run report the failure.
				}
				return test.consumeErr
			})
			if !errors.Is(got, test.want) {
				t.Errorf("Run error = %v, want %v", got, test.want)
			}
			if !errors.Is(first, test.want) || !errors.Is(second, test.want) {
				t.Errorf("emit errors = (%v, %v), want %v", first, second, test.want)
			}
			if deliveries != test.deliveries {
				t.Errorf("deliveries = %d, want %d", deliveries, test.deliveries)
			}
		})
	}
}

func TestStreamFailsWhenProducerRecoversConsumerPanic(t *testing.T) {
	var second error
	stream, err := New("run", 1, Limits{MaxChunks: 4, MaxBytes: 10}, func(_ context.Context, emit func(string, int) error) error {
		func() {
			defer func() { _ = recover() }() // Model a producer that swallows the panic.
			_ = emit("first", 1)
		}()
		second = emit("second", 1)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	deliveries := 0
	got := stream.Run(context.Background(), func(Event[string]) error {
		deliveries++
		if deliveries == 1 {
			panic("consumer panic")
		}
		return nil
	})
	if got == nil || !errors.Is(second, got) {
		t.Errorf("Run error = %v, second emit error = %v, want the same failure", got, second)
	}
	if deliveries != 1 {
		t.Errorf("deliveries = %d, want 1", deliveries)
	}
}

func TestStreamCanceledBeforeRunStartsNoWork(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	produced := false
	stream, err := New("run", 1, Limits{MaxChunks: 1, MaxBytes: 1}, func(context.Context, func(string, int) error) error {
		produced = true
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	consume := func(Event[string]) error { return nil }
	if err := stream.Run(ctx, consume); !errors.Is(err, context.Canceled) {
		t.Errorf("Run error = %v, want %v", err, context.Canceled)
	}
	if produced {
		t.Error("producer started with a canceled context")
	}
	if err := stream.Run(context.Background(), consume); !errors.Is(err, ErrStreamUsed) {
		t.Errorf("second Run error = %v, want %v", err, ErrStreamUsed)
	}
}

// The interleaving varies between iterations. The invariant must hold in all of
// them, and the race detector checks admission against Run's wait.
func TestStreamEmitRacingProducerReturn(t *testing.T) {
	for range 200 {
		emitted := make(chan error, 1)
		delivered := false
		stream, err := New("run", 1, Limits{MaxChunks: 1, MaxBytes: 1}, func(_ context.Context, emit func(string, int) error) error {
			go func() { emitted <- emit("first", 1) }()
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := stream.Run(context.Background(), func(Event[string]) error {
			delivered = true
			return nil
		}); err != nil {
			t.Fatalf("Run error = %v, want nil", err)
		}
		deliveredAtReturn := delivered
		err = <-emitted
		if err != nil && !errors.Is(err, ErrStreamClosed) {
			t.Fatalf("emit error = %v, want nil or %v", err, ErrStreamClosed)
		}
		if deliveredAtReturn != (err == nil) {
			t.Fatalf("delivered at return = %t, emit error = %v", deliveredAtReturn, err)
		}
	}
}

func TestNewRejectsInvalidConfiguration(t *testing.T) {
	producer := func(context.Context, func(string, int) error) error { return nil }
	tests := []struct {
		name   string
		runID  string
		limits Limits
		fn     Producer[string]
	}{
		{name: "missing run ID", limits: Limits{MaxChunks: 1, MaxBytes: 1}, fn: producer},
		{name: "missing chunk budget", runID: "run", limits: Limits{MaxBytes: 1}, fn: producer},
		{name: "missing byte budget", runID: "run", limits: Limits{MaxChunks: 1}, fn: producer},
		{name: "missing producer", runID: "run", limits: Limits{MaxChunks: 1, MaxBytes: 1}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := New(test.runID, 1, test.limits, test.fn); !errors.Is(err, ErrInvalidStream) {
				t.Fatalf("New error = %v, want %v", err, ErrInvalidStream)
			}
		})
	}
}
