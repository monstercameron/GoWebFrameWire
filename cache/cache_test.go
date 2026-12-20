package cache

import (
	"context"
	"errors"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestLoaderFailureReleasesSlot(t *testing.T) {
	c, err := New(Limits[int]{Size: func(n int) int64 { return int64(n) }})
	if err != nil {
		t.Fatal(err)
	}
	key := Key{Scope: "reader", Name: "post"}
	for _, fn := range []func(context.Context) (int, error){
		func(context.Context) (int, error) { panic("private loader detail") },
		func(context.Context) (int, error) { return -1, nil },
	} {
		if _, err := c.Load(t.Context(), key, time.Minute, fn); err == nil {
			t.Fatal("failed loader succeeded")
		}
		if _, hit, err := c.Lookup(t.Context(), key); hit || err != nil {
			t.Fatalf("got hit %v, error %v, want miss", hit, err)
		}
	}
	got, err := c.Load(t.Context(), key, time.Minute, func(context.Context) (int, error) { return 2, nil })
	if err != nil || got != 2 {
		t.Fatalf("retry got %v, %v, want 2, nil", got, err)
	}
}

func TestLoadCachesZeroAndSeparatesScopes(t *testing.T) {
	c, err := New(Limits[int]{Entries: 8, Bytes: 1024, Pending: 4})
	if err != nil {
		t.Fatal(err)
	}
	key := Key{Scope: "tenant-a/user-1/read", Name: "zero"}
	var calls atomic.Int32
	fetch := func(context.Context) (int, error) {
		calls.Add(1)
		return 0, nil
	}
	got, err := c.Load(context.Background(), key, time.Minute, fetch)
	if err != nil || got != 0 {
		t.Fatalf("got (%v, %v), want (0, nil)", got, err)
	}
	got, hit, err := c.Lookup(context.Background(), key)
	if err != nil || !hit || got != 0 {
		t.Fatalf("got (%v, %v, %v), want (0, true, nil)", got, hit, err)
	}
	other := Key{Scope: "tenant-b/user-1/read", Name: key.Name}
	_, err = c.Load(context.Background(), other, time.Minute, func(context.Context) (int, error) { return 7, nil })
	if err != nil {
		t.Fatal(err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("got %v fetches, want 1", got)
	}
	got, hit, err = c.Lookup(context.Background(), other)
	if err != nil || !hit || got != 7 {
		t.Fatalf("got (%v, %v, %v), want (7, true, nil)", got, hit, err)
	}
}

func TestConcurrentLoadsDoNotJoinAcrossScopes(t *testing.T) {
	c := newTestCache(t)
	started := make(chan string, 2)
	releaseA, releaseB := make(chan struct{}), make(chan struct{})
	release := map[string]chan struct{}{
		"user-a": releaseA,
		"user-b": releaseB,
	}
	finish := map[string]func(){
		"user-a": sync.OnceFunc(func() { close(releaseA) }),
		"user-b": sync.OnceFunc(func() { close(releaseB) }),
	}
	t.Cleanup(func() { finish["user-a"](); finish["user-b"]() })
	results := make(chan string, 2)

	for _, scope := range []string{"user-a", "user-b"} {
		scope := scope
		go func() {
			value, err := c.Load(context.Background(), Key{Scope: scope, Name: "post"}, time.Minute, func(context.Context) (string, error) {
				started <- scope
				<-release[scope]
				return scope, nil
			})
			if err != nil {
				results <- "error: " + err.Error()
				return
			}
			results <- value
		}()
	}

	seen := map[string]bool{}
	for range 2 {
		select {
		case scope := <-started:
			seen[scope] = true
		case <-time.After(time.Second):
			t.Fatal("both scoped fetches did not start independently")
		}
	}
	if !seen["user-a"] || !seen["user-b"] {
		t.Fatalf("started scopes got %v, want user-a and user-b", seen)
	}
	finish["user-a"]()
	finish["user-b"]()
	got := map[string]bool{<-results: true, <-results: true}
	if !got["user-a"] || !got["user-b"] {
		t.Fatalf("load results got %v, want separate user-a and user-b values", got)
	}
}

func TestLoadSharesOneFetch(t *testing.T) {
	c := newTestCache(t)
	started := make(chan struct{})
	finish := make(chan struct{})
	var calls atomic.Int32
	var once sync.Once
	fetch := func(ctx context.Context) (string, error) {
		calls.Add(1)
		once.Do(func() { close(started) })
		select {
		case <-finish:
			return "value", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	results := make(chan string, 2)
	for range 2 {
		go func() {
			v, err := c.Load(context.Background(), Key{Scope: "s", Name: "k"}, time.Minute, fetch)
			if err != nil {
				results <- "error: " + err.Error()
				return
			}
			results <- v
		}()
	}
	<-started
	waitForWaiters(t, c, 2)
	close(finish)
	for range 2 {
		if got := <-results; got != "value" {
			t.Fatalf("got %q, want value", got)
		}
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("got %v fetches, want 1", got)
	}
}

func TestWaiterCancellationIsIndependent(t *testing.T) {
	c := newTestCache(t)
	key := Key{Scope: "s", Name: "k"}
	started := make(chan struct{})
	finish := make(chan struct{})
	fetch := func(ctx context.Context) (string, error) {
		close(started)
		select {
		case <-finish:
			return "ok", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	first := make(chan error, 1)
	go func() { _, err := c.Load(ctx, key, time.Minute, fetch); first <- err }()
	<-started
	second := make(chan error, 1)
	go func() {
		v, err := c.Load(context.Background(), key, time.Minute, fetch)
		if err == nil && v != "ok" {
			err = errors.New("wrong value")
		}
		second <- err
	}()
	waitForWaiters(t, c, 2)
	cancel()
	if err := <-first; !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context canceled", err)
	}
	close(finish)
	if err := <-second; err != nil {
		t.Fatal(err)
	}
}

func TestCanceledCallerDoesNotReceiveCompletedFlight(t *testing.T) {
	c := newTestCache(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	f := &flight[string]{done: make(chan struct{}), value: "loaded"}
	close(f.done)
	var key flightKey
	got, err := c.await(ctx, key, f)
	if !errors.Is(err, context.Canceled) || got != "" {
		t.Fatalf("got (%q, %v), want (empty, context canceled)", got, err)
	}
}

func TestPostInvalidationLoadDoesNotJoinOldFlight(t *testing.T) {
	c, err := New(Limits[string]{Entries: 4, Bytes: 1024, Pending: 2})
	if err != nil {
		t.Fatal(err)
	}
	key := Key{Scope: "tenant/user/read", Name: "post"}
	oldStarted := make(chan struct{})
	oldFinish := make(chan struct{})
	finish := sync.OnceFunc(func() { close(oldFinish) })
	defer finish()
	oldResult := make(chan string, 1)
	go func() {
		value, err := c.Load(context.Background(), key, time.Minute, func(context.Context) (string, error) {
			close(oldStarted)
			<-oldFinish
			return "old", nil
		})
		if err != nil {
			oldResult <- "error: " + err.Error()
			return
		}
		oldResult <- value
	}()
	<-oldStarted
	if err := c.Invalidate(context.Background(), key); err != nil {
		t.Fatal(err)
	}
	var newCalls atomic.Int32
	got, err := c.Load(context.Background(), key, time.Minute, func(context.Context) (string, error) {
		newCalls.Add(1)
		return "new", nil
	})
	if err != nil || got != "new" {
		t.Fatalf("got (%q, %v), want (new, nil)", got, err)
	}
	finish()
	if got := <-oldResult; got != "old" {
		t.Fatalf("old caller got %q, want old", got)
	}
	if got := newCalls.Load(); got != 1 {
		t.Fatalf("got %v new fetches, want 1", got)
	}
	got, hit, err := c.Lookup(context.Background(), key)
	if err != nil || !hit || got != "new" {
		t.Fatalf("lookup got (%q, %v, %v), want (new, true, nil)", got, hit, err)
	}
}

func TestAbsentInvalidationsUseFixedMetadata(t *testing.T) {
	c := newTestCache(t)
	for i := range 10000 {
		key := Key{Scope: "scope", Name: strconv.Itoa(i)}
		if err := c.Invalidate(context.Background(), key); err != nil {
			t.Fatal(err)
		}
	}
	c.mu.Lock()
	entries, flights := len(c.entries), len(c.flights)
	epochs := len(c.epochs)
	c.mu.Unlock()
	if entries != 0 || flights != 0 || epochs != shardCount {
		t.Fatalf("got entries=%d flights=%d epochs=%d, want 0, 0, %d", entries, flights, epochs, shardCount)
	}
}

func TestInvalidationAndClearRejectOldFill(t *testing.T) {
	for _, operation := range []string{"invalidate", "clear"} {
		t.Run(operation, func(t *testing.T) {
			c := newTestCache(t)
			key := Key{Scope: "s", Name: "k"}
			started := make(chan struct{})
			finish := make(chan struct{})
			result := make(chan string, 1)
			go func() {
				v, err := c.Load(context.Background(), key, time.Minute, func(context.Context) (string, error) {
					close(started)
					<-finish
					return "old", nil
				})
				if err != nil {
					result <- "error: " + err.Error()
					return
				}
				result <- v
			}()
			<-started
			var err error
			if operation == "invalidate" {
				err = c.Invalidate(context.Background(), key)
			} else {
				err = c.Clear(context.Background())
			}
			if err != nil {
				t.Fatal(err)
			}
			close(finish)
			if got := <-result; got != "old" {
				t.Fatalf("got %q, want old fetch result", got)
			}
			if _, hit, err := c.Lookup(context.Background(), key); err != nil || hit {
				t.Fatalf("got hit=%v, err=%v after invalidation, want miss", hit, err)
			}
		})
	}
}

func TestExpiryAndFailedFetch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newTestCache(t)
		key := Key{Scope: "s", Name: "k"}
		if _, err := c.Load(context.Background(), key, time.Second, func(context.Context) (string, error) { return "x", nil }); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Second)
		if _, hit, err := c.Lookup(context.Background(), key); err != nil || hit {
			t.Fatalf("got hit=%v, err=%v after expiry, want miss", hit, err)
		}
		wantErr := errors.New("provider down")
		if _, err := c.Load(context.Background(), key, time.Second, func(context.Context) (string, error) { return "", wantErr }); !errors.Is(err, wantErr) {
			t.Fatalf("got %v, want provider error", err)
		}
		if _, hit, err := c.Lookup(context.Background(), key); err != nil || hit {
			t.Fatalf("got hit=%v, err=%v after failed fetch, want miss", hit, err)
		}
	})
}

func TestPendingBoundFallsBackToDirectFetch(t *testing.T) {
	c, err := New(Limits[int]{Entries: 2, Bytes: 1024, Pending: 1})
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	finish := make(chan struct{})
	go func() {
		_, _ = c.Load(context.Background(), Key{Scope: "s", Name: "slow"}, time.Minute, func(context.Context) (int, error) {
			close(started)
			<-finish
			return 1, nil
		})
	}()
	<-started
	got, err := c.Load(context.Background(), Key{Scope: "s", Name: "other"}, time.Minute, func(context.Context) (int, error) { return 2, nil })
	if err != nil || got != 2 {
		t.Fatalf("got (%v, %v), want (2, nil)", got, err)
	}
	close(finish)
}

func newTestCache(t *testing.T) *Cache[string] {
	t.Helper()
	c, err := New(Limits[string]{Entries: 8, Bytes: 4096, Pending: 4})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func waitForWaiters(t *testing.T, c *Cache[string], want int) {
	t.Helper()
	for {
		c.mu.Lock()
		ready := false
		for _, f := range c.flights {
			if f.waiters == want {
				ready = true
				break
			}
		}
		c.mu.Unlock()
		if ready {
			return
		}
		runtime.Gosched()
	}
}
