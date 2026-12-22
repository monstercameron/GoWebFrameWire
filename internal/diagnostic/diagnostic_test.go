package diagnostic

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
)

func TestQueuePreservesAttrsGroupsAndDynamicLevels(t *testing.T) {
	var output bytes.Buffer
	level := new(slog.LevelVar)
	level.Set(slog.LevelInfo)
	q := New(slog.New(slog.NewJSONHandler(&output, &slog.HandlerOptions{Level: level})), 4)
	logger := q.Logger().With("app", "alpha").WithGroup("request")
	logger.Info("ready", "id", "req-1")
	level.Set(slog.LevelDebug)
	logger.Debug("detail", "id", "req-2")
	if err := q.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}

	got := output.String()
	if strings.Count(got, "\n") != 2 {
		t.Fatalf("log lines = %q, want two records", got)
	}
	for _, want := range []string{`"msg":"ready"`, `"msg":"detail"`, `"app":"alpha"`, `"request":{"id":"req-1"}`, `"request":{"id":"req-2"}`} {
		if !strings.Contains(got, want) {
			t.Errorf("logs %q missing %s", got, want)
		}
	}
}

func TestQueueDropsWithoutBlockingAndDrains(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	sink := recordHandler{handle: func(slog.Record) error {
		once.Do(func() { close(entered) })
		<-release
		return nil
	}}
	q := New(slog.New(sink), 1)
	q.Logger().Info("in flight")
	<-entered
	q.Logger().Info("queued")
	q.Logger().Info("dropped")
	if got := q.Dropped(); got != 1 {
		t.Fatalf("dropped = %d, want 1", got)
	}
	close(release)
	if err := q.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	q.Logger().Info("after shutdown")
	if got := q.Dropped(); got != 2 {
		t.Errorf("dropped after shutdown = %d, want 2", got)
	}
}

func TestShutdownReturnsSinkFailuresAndIsRepeatSafe(t *testing.T) {
	wantErr := errors.New("sink failed")
	q := New(slog.New(recordHandler{handle: func(slog.Record) error { return wantErr }}), 2)
	q.Logger().Info("failure")

	const callers = 5
	got := make(chan error, callers)
	var wg sync.WaitGroup
	for range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got <- q.Shutdown(context.Background())
		}()
	}
	wg.Wait()
	close(got)
	for err := range got {
		if !errors.Is(err, wantErr) {
			t.Errorf("shutdown error = %v, want wrapped sink error", err)
		}
	}
}

func TestShutdownHonorsContextWhileWorkerDrains(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	q := New(slog.New(recordHandler{handle: func(slog.Record) error {
		close(entered)
		<-release
		return nil
	}}), 1)
	q.Logger().Info("blocked")
	<-entered
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := q.Shutdown(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("shutdown error = %v, want context canceled", err)
	}
	close(release)
	if err := q.Shutdown(context.Background()); err != nil {
		t.Fatalf("second shutdown error = %v, want nil", err)
	}
}

func TestQueuePassesRecordContextValuesWithoutCancellation(t *testing.T) {
	type key struct{}
	gotValue := make(chan any, 1)
	gotErr := make(chan error, 1)
	q := New(slog.New(recordHandler{ctxHandle: func(ctx context.Context) {
		gotValue <- ctx.Value(key{})
		gotErr <- ctx.Err()
	}}), 2)
	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), key{}, "req-1"))
	q.Logger().InfoContext(ctx, "traced")
	cancel()
	if err := q.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := <-gotValue; got != "req-1" {
		t.Errorf("context value = %v, want req-1", got)
	}
	if err := <-gotErr; err != nil {
		t.Errorf("context err = %v, want nil after the record's context was canceled", err)
	}
}

type recordHandler struct {
	level     *slog.LevelVar
	handle    func(slog.Record) error
	ctxHandle func(context.Context)
}

func (h recordHandler) Enabled(_ context.Context, level slog.Level) bool {
	return h.level == nil || level >= h.level.Level()
}

func (h recordHandler) Handle(ctx context.Context, record slog.Record) error {
	if h.ctxHandle != nil {
		h.ctxHandle(ctx)
	}
	if h.handle == nil {
		return nil
	}
	return h.handle(record)
}

func (h recordHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h recordHandler) WithGroup(string) slog.Handler { return h }

var _ slog.Handler = recordHandler{}
