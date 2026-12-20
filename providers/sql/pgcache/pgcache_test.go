package pgcache

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/monstercameron/GoWebFrameWire/cache"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgevent"
)

type memoryTopic struct {
	mu      sync.Mutex
	streams map[string][]pgevent.Event[Invalidation]
}

func newMemoryTopic() *memoryTopic {
	return &memoryTopic{streams: make(map[string][]pgevent.Event[Invalidation])}
}

func (m *memoryTopic) Publish(_ context.Context, _ *sql.Tx, stream string, value Invalidation) (pgevent.Event[Invalidation], error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	sequence := uint64(len(m.streams[stream]) + 1)
	event := pgevent.Event[Invalidation]{ID: stream, Sequence: sequence, Value: value}
	m.streams[stream] = append(m.streams[stream], event)
	return event, nil
}

func (m *memoryTopic) Read(_ context.Context, stream string, after uint64, limit int) ([]pgevent.Event[Invalidation], error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	events := m.streams[stream]
	if after > uint64(len(events)) {
		return nil, errors.New("cursor exceeds stream")
	}
	end := int(after) + limit
	if end > len(events) {
		end = len(events)
	}
	return append([]pgevent.Event[Invalidation](nil), events[int(after):end]...), nil
}

func (m *memoryTopic) append(stream string, key cache.Key) {
	m.mu.Lock()
	defer m.mu.Unlock()
	sequence := uint64(len(m.streams[stream]) + 1)
	m.streams[stream] = append(m.streams[stream], pgevent.Event[Invalidation]{
		ID: stream, Sequence: sequence, Value: Invalidation{Keys: []cache.Key{key}},
	})
}

func TestCatchUpFindsInvalidationWithoutWake(t *testing.T) {
	ctx := context.Background()
	key := cache.Key{Scope: "tenant-a/user-a", Name: "list"}
	backend, err := cache.New(cache.Limits[string]{Entries: 8, Bytes: 4096, Pending: 4})
	if err != nil {
		t.Fatal(err)
	}
	topic := newMemoryTopic()
	replica, err := New("test-app", backend, topic)
	if err != nil {
		t.Fatal(err)
	}
	var watermark [ShardCount]uint64
	if err := replica.Reset(ctx, watermark); err != nil {
		t.Fatal(err)
	}
	if err := replica.CatchUp(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := replica.Load(ctx, key, time.Minute, func(context.Context) (string, error) { return "old", nil }); err != nil {
		t.Fatal(err)
	}

	// Append without a wake signal. Periodic durable catch-up still evicts B.
	topic.append(streamName("test-app", shardFor(key)), key)
	if err := replica.CatchUp(ctx); err != nil {
		t.Fatal(err)
	}
	if _, hit, err := replica.Lookup(ctx, key); err != nil || hit {
		t.Fatalf("Lookup() = (hit %v, err %v), want miss", hit, err)
	}
}

func TestCatchUpIsolatesSlowFill(t *testing.T) {
	ctx := context.Background()
	key := cache.Key{Scope: "tenant-a/user-a", Name: "object"}
	backend, err := cache.New(cache.Limits[string]{Entries: 8, Bytes: 4096, Pending: 4})
	if err != nil {
		t.Fatal(err)
	}
	topic := newMemoryTopic()
	replica, err := New("test-app", backend, topic)
	if err != nil {
		t.Fatal(err)
	}
	if err := replica.Reset(ctx, [ShardCount]uint64{}); err != nil {
		t.Fatal(err)
	}
	if err := replica.CatchUp(ctx); err != nil {
		t.Fatal(err)
	}

	started := make(chan struct{})
	finish := make(chan struct{})
	loaded := make(chan error, 1)
	go func() {
		_, loadErr := replica.Load(ctx, key, time.Minute, func(context.Context) (string, error) {
			close(started)
			<-finish
			return "stale", nil
		})
		loaded <- loadErr
	}()
	<-started
	topic.append(streamName("test-app", shardFor(key)), key)
	if err := replica.CatchUp(ctx); err != nil {
		t.Fatal(err)
	}
	close(finish)
	if err := <-loaded; err != nil {
		t.Fatal(err)
	}
	if _, hit, err := replica.Lookup(ctx, key); err != nil || hit {
		t.Fatalf("Lookup() after invalidation = (hit %v, err %v), want miss", hit, err)
	}
}

func TestDisconnectAndRecoveryFenceSlowFill(t *testing.T) {
	ctx := context.Background()
	key := cache.Key{Scope: "tenant-a/user-a", Name: "object"}
	backend, err := cache.New(cache.Limits[string]{Entries: 8, Bytes: 4096, Pending: 4})
	if err != nil {
		t.Fatal(err)
	}
	replica, err := New("test-app", backend, newMemoryTopic())
	if err != nil {
		t.Fatal(err)
	}
	if err := replica.Reset(ctx, [ShardCount]uint64{}); err != nil {
		t.Fatal(err)
	}
	if err := replica.CatchUp(ctx); err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	finish := make(chan struct{})
	loaded := make(chan error, 1)
	go func() {
		_, loadErr := replica.Load(ctx, key, time.Minute, func(context.Context) (string, error) {
			close(started)
			<-finish
			return "stale", nil
		})
		loaded <- loadErr
	}()
	<-started
	replica.Disconnect()
	if err := replica.CatchUp(ctx); err != nil {
		t.Fatal(err)
	}
	close(finish)
	if err := <-loaded; err != nil {
		t.Fatal(err)
	}
	if _, hit, err := replica.Lookup(ctx, key); err != nil || hit {
		t.Fatalf("Lookup after recovery = (hit %v, err %v), want miss", hit, err)
	}
}

// hookTopic runs read in place of the memory read, without holding any lock.
type hookTopic struct {
	*memoryTopic
	read func(ctx context.Context, stream string, after uint64, limit int) ([]pgevent.Event[Invalidation], error)
}

func (h *hookTopic) Read(ctx context.Context, stream string, after uint64, limit int) ([]pgevent.Event[Invalidation], error) {
	if h.read != nil {
		return h.read(ctx, stream, after, limit)
	}
	return h.memoryTopic.Read(ctx, stream, after, limit)
}

// blockRead parks the next Read, ignoring its context, until release is closed.
// The parked call then returns result, or the memory page when result is nil.
func (h *hookTopic) blockRead(result error) (started, release chan struct{}) {
	started, release = make(chan struct{}), make(chan struct{})
	var once sync.Once
	h.read = func(ctx context.Context, stream string, after uint64, limit int) ([]pgevent.Event[Invalidation], error) {
		page, err := h.memoryTopic.Read(ctx, stream, after, limit)
		first := false
		once.Do(func() { first = true })
		if !first {
			return page, err
		}
		close(started)
		<-release
		if result != nil {
			return nil, result
		}
		return page, err
	}
	return started, release
}

// hookContext runs a hook at a fixed point inside a call that takes a context.
type hookContext struct {
	context.Context
	errCalls int
	onErr    func(call int)
	onDone   func()
}

func (h *hookContext) Err() error {
	h.errCalls++
	if h.onErr != nil {
		h.onErr(h.errCalls)
	}
	return h.Context.Err()
}

func (h *hookContext) Done() <-chan struct{} {
	if h.onDone != nil {
		h.onDone()
	}
	return h.Context.Done()
}

// registrationCall is the Err call that backend.Load makes after Cache.Load has
// checked trust and before it registers the fill.
const registrationCall = 2

func newReplica(t *testing.T) (*Cache[string], *hookTopic) {
	t.Helper()
	backend, err := cache.New(cache.Limits[string]{Entries: 8, Bytes: 4096, Pending: 4})
	if err != nil {
		t.Fatal(err)
	}
	topic := &hookTopic{memoryTopic: newMemoryTopic()}
	replica, err := New("test-app", backend, topic)
	if err != nil {
		t.Fatal(err)
	}
	return replica, topic
}

func catchUp(t *testing.T, replica *Cache[string]) {
	t.Helper()
	if err := replica.CatchUp(context.Background()); err != nil {
		t.Fatalf("CatchUp() got %v, want nil", err)
	}
}

func load(t *testing.T, ctx context.Context, replica *Cache[string], key cache.Key, value string) {
	t.Helper()
	got, err := replica.Load(ctx, key, time.Minute, func(context.Context) (string, error) { return value, nil })
	if err != nil || got != value {
		t.Fatalf("Load() got (%q, %v), want (%q, nil)", got, err, value)
	}
}

func wantLookup(t *testing.T, replica *Cache[string], key cache.Key, value string, hit bool) {
	t.Helper()
	got, gotHit, err := replica.Lookup(context.Background(), key)
	if err != nil || gotHit != hit || got != value {
		t.Fatalf("Lookup() got (%q, %v, %v), want (%q, %v, nil)", got, gotHit, err, value, hit)
	}
}

func TestTransitionsDoNotWaitForBlockedRead(t *testing.T) {
	ctx := context.Background()
	key := cache.Key{Scope: "tenant", Name: "item"}
	// Shard 0 is read first, so a key there is trusted before shard 1 blocks.
	for i := 0; shardFor(key) != 0; i++ {
		key.Name = fmt.Sprintf("item-%d", i)
	}
	var watermarks [ShardCount]uint64
	watermarks[1] = 7
	for _, tc := range []struct {
		name    string
		reset   bool
		readErr error
		cursor  uint64
	}{
		{name: "disconnect then page", cursor: 0},
		{name: "disconnect then gap", readErr: pgevent.ErrGap, cursor: 0},
		{name: "reset then page", reset: true, cursor: 7},
		{name: "reset then error", reset: true, readErr: errors.New("read failed"), cursor: 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			replica, topic := newReplica(t)
			catchUp(t, replica)
			load(t, ctx, replica, key, "old")
			topic.append(streamName("test-app", 1), cache.Key{Scope: "tenant", Name: keyNameIn(1)})

			started, release := make(chan struct{}), make(chan struct{})
			topic.read = func(ctx context.Context, stream string, after uint64, limit int) ([]pgevent.Event[Invalidation], error) {
				if stream != streamName("test-app", 1) {
					return nil, nil
				}
				page, err := topic.memoryTopic.Read(ctx, stream, after, limit)
				close(started)
				<-release
				if tc.readErr != nil {
					return nil, tc.readErr
				}
				return page, err
			}
			done := make(chan error, 1)
			go func() { done <- replica.CatchUp(ctx) }()
			<-started
			wantLookup(t, replica, key, "old", true)

			if tc.reset {
				if err := replica.Reset(ctx, watermarks); err != nil {
					t.Fatal(err)
				}
			} else {
				replica.Disconnect()
			}
			wantLookup(t, replica, key, "", false)

			close(release)
			err := <-done
			want := tc.readErr
			if want == nil {
				want = errSuperseded
			}
			if !errors.Is(err, want) {
				t.Fatalf("overtaken CatchUp() got %v, want %v", err, want)
			}
			wantLookup(t, replica, key, "", false)
			if got := replica.cursors[1]; got != tc.cursor {
				t.Fatalf("cursor got %d, want %d", got, tc.cursor)
			}
		})
	}
}

// keyNameIn returns a key name in the "tenant" scope that maps to shard.
func keyNameIn(shard uint8) string {
	for i := 0; ; i++ {
		name := fmt.Sprintf("in-%d", i)
		if shardFor(cache.Key{Scope: "tenant", Name: name}) == shard {
			return name
		}
	}
}

func TestOvertakenFailureKeepsNewerTrust(t *testing.T) {
	ctx := context.Background()
	key := cache.Key{Scope: "tenant", Name: "item"}
	for _, readErr := range []error{errors.New("read failed"), pgevent.ErrGap} {
		t.Run(readErr.Error(), func(t *testing.T) {
			replica, topic := newReplica(t)
			started, release := topic.blockRead(readErr)
			done := make(chan error, 1)
			go func() { done <- replica.CatchUp(ctx) }()
			<-started

			replica.Disconnect()
			catchUp(t, replica)
			load(t, ctx, replica, key, "new")

			close(release)
			if err := <-done; !errors.Is(err, readErr) {
				t.Fatalf("overtaken CatchUp() got %v, want %v", err, readErr)
			}
			wantLookup(t, replica, key, "new", true)
		})
	}
}

func TestReadMayCallDisconnect(t *testing.T) {
	replica, topic := newReplica(t)
	topic.read = func(context.Context, string, uint64, int) ([]pgevent.Event[Invalidation], error) {
		replica.Disconnect()
		return nil, nil
	}
	if err := replica.CatchUp(context.Background()); !errors.Is(err, errSuperseded) {
		t.Fatalf("CatchUp() got %v, want %v", err, errSuperseded)
	}
	wantLookup(t, replica, cache.Key{Scope: "tenant", Name: "item"}, "", false)
}

func TestOverlappingCatchUpKeepsCursorForward(t *testing.T) {
	replica, topic := newReplica(t)
	key := cache.Key{Scope: "tenant", Name: "item"}
	stream := streamName("test-app", shardFor(key))
	topic.append(stream, key)
	nested := false
	topic.read = func(ctx context.Context, name string, after uint64, limit int) ([]pgevent.Event[Invalidation], error) {
		page, err := topic.memoryTopic.Read(ctx, name, after, limit)
		if name == stream && !nested {
			// A second CatchUp overtakes this page with a longer one.
			nested = true
			topic.append(stream, key)
			catchUp(t, replica)
		}
		return page, err
	}
	catchUp(t, replica)
	if got := replica.cursors[shardFor(key)]; got != 2 {
		t.Fatalf("cursor got %d, want 2", got)
	}
}

func TestCatchUpDrainsFullPages(t *testing.T) {
	replica, topic := newReplica(t)
	key := cache.Key{Scope: "tenant", Name: "item"}
	const events = 2*pageSize + 1
	for range events {
		topic.append(streamName("test-app", shardFor(key)), key)
	}
	catchUp(t, replica)
	if got := replica.cursors[shardFor(key)]; got != events {
		t.Fatalf("cursor got %d, want %d", got, events)
	}
	load(t, context.Background(), replica, key, "new")
	wantLookup(t, replica, key, "new", true)
}

func TestOutdatedFillKeepsNewerEntry(t *testing.T) {
	ctx := context.Background()
	key := cache.Key{Scope: "tenant", Name: "item"}
	replica, _ := newReplica(t)
	catchUp(t, replica)

	started, release := make(chan struct{}), make(chan struct{})
	done := make(chan string, 1)
	go func() {
		got, err := replica.Load(ctx, key, time.Minute, func(context.Context) (string, error) {
			close(started)
			<-release
			return "old", nil
		})
		if err != nil {
			t.Errorf("outdated Load() got %v, want nil", err)
		}
		done <- got
	}()
	<-started
	replica.Disconnect()
	catchUp(t, replica)
	load(t, ctx, replica, key, "new")

	close(release)
	if got := <-done; got != "old" {
		t.Fatalf("outdated Load() got %q, want %q", got, "old")
	}
	wantLookup(t, replica, key, "new", true)
}

func TestLateRegisteredFillIsNotStored(t *testing.T) {
	key := cache.Key{Scope: "tenant", Name: "item"}
	replica, _ := newReplica(t)
	catchUp(t, replica)

	ctx := &hookContext{Context: context.Background()}
	ctx.onErr = func(call int) {
		if call == registrationCall {
			replica.Disconnect()
			catchUp(t, replica)
		}
	}
	load(t, ctx, replica, key, "old")
	if ctx.errCalls < registrationCall {
		t.Fatalf("Err calls got %d, want at least %d", ctx.errCalls, registrationCall)
	}
	wantLookup(t, replica, key, "", false)
}

func TestJoinerOfOutdatedFillFetchesAgain(t *testing.T) {
	key := cache.Key{Scope: "tenant", Name: "item"}
	replica, _ := newReplica(t)
	catchUp(t, replica)

	// The first caller checks trust, loses it, and only then registers a fill.
	first := &hookContext{Context: context.Background()}
	first.onErr = func(call int) {
		if call == registrationCall {
			replica.Disconnect()
			catchUp(t, replica)
		}
	}
	started, release := make(chan struct{}), make(chan struct{})
	firstDone := make(chan string, 1)
	go func() {
		got, err := replica.Load(first, key, time.Minute, func(context.Context) (string, error) {
			close(started)
			<-release
			return "old", nil
		})
		if err != nil {
			t.Errorf("first Load() got %v, want nil", err)
		}
		firstDone <- got
	}()
	<-started

	// Done is consulted only once the second caller waits on the shared fill.
	joined := make(chan struct{})
	second := &hookContext{Context: context.Background()}
	second.onDone = sync.OnceFunc(func() { close(joined) })
	secondDone := make(chan string, 1)
	go func() {
		got, err := replica.Load(second, key, time.Minute, func(context.Context) (string, error) { return "new", nil })
		if err != nil {
			t.Errorf("second Load() got %v, want nil", err)
		}
		secondDone <- got
	}()
	<-joined
	close(release)
	if got := <-firstDone; got != "old" {
		t.Fatalf("first Load() got %q, want %q", got, "old")
	}
	if got := <-secondDone; got != "new" {
		t.Fatalf("second Load() got %q, want %q", got, "new")
	}
	wantLookup(t, replica, key, "", false)
}

func TestConcurrentUse(t *testing.T) {
	ctx := context.Background()
	key := cache.Key{Scope: "tenant", Name: "item"}
	replica, topic := newReplica(t)
	var wg sync.WaitGroup
	for _, step := range []func(){
		func() { topic.append(streamName("test-app", shardFor(key)), key) },
		func() { replica.Disconnect() },
		func() {
			if err := replica.Reset(ctx, [ShardCount]uint64{}); err != nil {
				t.Errorf("Reset() got %v, want nil", err)
			}
		},
		func() {
			if err := replica.CatchUp(ctx); err != nil && !errors.Is(err, errSuperseded) {
				t.Errorf("CatchUp() got %v, want nil or superseded", err)
			}
		},
		func() {
			if err := replica.CatchUp(ctx); err != nil && !errors.Is(err, errSuperseded) {
				t.Errorf("CatchUp() got %v, want nil or superseded", err)
			}
		},
		func() {
			got, err := replica.Load(ctx, key, time.Minute, func(context.Context) (string, error) { return "value", nil })
			if err != nil || got != "value" {
				t.Errorf("Load() got (%q, %v), want (%q, nil)", got, err, "value")
			}
		},
		func() {
			if _, _, err := replica.Lookup(ctx, key); err != nil {
				t.Errorf("Lookup() got %v, want nil", err)
			}
		},
	} {
		wg.Go(func() {
			for range 100 {
				step()
			}
		})
	}
	wg.Wait()
}

func TestRejectsInvalidUTF8AndOversizedInputs(t *testing.T) {
	invalid := string([]byte{0xff})
	if utf8.ValidString(invalid) {
		t.Fatal("test input unexpectedly valid UTF-8")
	}
	for _, app := range []string{invalid, string(make([]byte, maxAppBytes+1))} {
		if _, err := New(app, &cache.Cache[string]{}, newMemoryTopic()); err == nil {
			t.Errorf("New(%q) got nil error, want invalid app", app)
		}
	}
	for _, key := range []cache.Key{
		{Scope: invalid, Name: "item"},
		{Scope: "tenant", Name: invalid},
		{Scope: string(make([]byte, maxKeyPartBytes+1)), Name: "item"},
	} {
		if err := validateKey(key); err == nil {
			t.Errorf("validateKey(%q) got nil error, want invalid key", key)
		}
	}
}
