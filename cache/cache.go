// Package cache provides a bounded, process-local cache for typed values.
//
// Keys include an authorization scope so values and shared loads cannot cross
// tenants or principals. The cache is an optimization only: callers must
// authorize independently and use the authoritative store for permission
// checks and strong read-after-write behavior.
//
// Each instance owns an independent memory backend. Cross-instance
// invalidation is intentionally separate: a production deployment must
// publish committed invalidations through a durable fixed-shard feed, have
// every instance consume every shard, and bypass the cache while behind or
// recovering a retention gap. This package does not provide that feed. Until
// it is connected, entries on another instance remain stale until their TTL
// expires. No cross-instance freshness guarantee is made.
package cache

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"
)

const shardCount = 64

type incarnationToken struct{ marker byte }

var (
	// ErrInvalidKey reports a key without both scope and name.
	ErrInvalidKey = errors.New("cache key requires scope and name")
	// ErrInvalidTTL reports a non-positive entry lifetime.
	ErrInvalidTTL = errors.New("cache ttl must be positive")
	// ErrInvalidLimits reports an invalid cache capacity or size estimate.
	ErrInvalidLimits = errors.New("cache limits must be positive")
)

// Key identifies a cached value inside an authorization scope. Scope should
// include every verified dimension that affects access, such as app, tenant,
// subject and operation. Name identifies the record or query within it.
type Key struct {
	Scope string
	Name  string
}

// Limits bounds entries, estimated storage bytes and active shared loads.
// Size estimates each value's retained bytes; key and fixed bookkeeping
// overhead are also included. Estimates are admission bounds, not exact Go
// heap measurements. If Size is nil, each value is charged one byte.
type Limits[T any] struct {
	Entries int
	Bytes   int64
	Pending int
	Size    func(T) int64
}

type entry[T any] struct {
	value   T
	expires time.Time
	bytes   int64
	rev     revision
}

type revision struct {
	incarnation *incarnationToken
	epoch       uint64
}

type flightKey struct {
	key Key
	rev revision
}

type flight[T any] struct {
	done      chan struct{}
	cancel    context.CancelFunc
	waiters   int
	abandoned bool
	value     T
	err       error
}

// Cache is a bounded typed cache. Its zero value is ready to use with default
// limits. A Cache must not be copied after first use.
type Cache[T any] struct {
	mu          sync.Mutex
	initialized bool
	entries     map[Key]entry[T]
	flights     map[flightKey]*flight[T]
	usedBytes   int64
	incarnation *incarnationToken
	epochs      [shardCount]uint64
	limits      Limits[T]
}

// New returns an empty cache with the supplied positive limits. The zero
// value uses 1024 entries, 8 MiB of estimated storage and 128 shared loads.
func New[T any](limits Limits[T]) (*Cache[T], error) {
	if err := validateLimits(limits); err != nil {
		return nil, err
	}
	c := &Cache[T]{limits: limits}
	c.initLocked()
	return c, nil
}

func validateLimits[T any](limits Limits[T]) error {
	if limits.Entries < 0 || limits.Bytes < 0 || limits.Pending < 0 {
		return ErrInvalidLimits
	}
	if (limits.Entries == 0) != (limits.Bytes == 0) || (limits.Entries == 0) != (limits.Pending == 0) {
		return ErrInvalidLimits
	}
	return nil
}

func (c *Cache[T]) initLocked() {
	if c.initialized {
		return
	}
	if c.limits.Entries == 0 {
		c.limits = Limits[T]{Entries: 1024, Bytes: 8 << 20, Pending: 128, Size: c.limits.Size}
	}
	c.entries = make(map[Key]entry[T])
	c.flights = make(map[flightKey]*flight[T])
	c.incarnation = &incarnationToken{}
	c.initialized = true
}

// Lookup returns a cached value, hit flag and error. A cached zero value is a
// hit. Context cancellation is checked before reading the local backend.
func (c *Cache[T]) Lookup(ctx context.Context, key Key) (T, bool, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, false, err
	}
	if !key.valid() {
		return zero, false, ErrInvalidKey
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.initLocked()
	item, ok := c.entries[key]
	if !ok {
		return zero, false, nil
	}
	if !time.Now().Before(item.expires) || item.rev != c.currentRevision(key) {
		c.removeLocked(key)
		return zero, false, nil
	}
	return item.value, true, nil
}

// Invalidate removes a value and advances its fixed-shard epoch. Even an
// absent key advances the epoch, preventing an older load from publishing.
func (c *Cache[T]) Invalidate(ctx context.Context, key Key) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !key.valid() {
		return ErrInvalidKey
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.initLocked()
	c.removeLocked(key)
	shard := shardFor(key)
	if c.epochs[shard] == ^uint64(0) {
		c.resetLocked()
		return nil
	}
	c.epochs[shard]++
	return nil
}

// Clear discards all entries and advances the backend incarnation, making all
// revisions captured before the reset unusable. It is safe during active loads.
func (c *Cache[T]) Clear(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.initLocked()
	c.resetLocked()
	return nil
}

// Load returns a hit or fetches the value. Concurrent callers with the same
// scoped key and revision share one fetch. Each caller can cancel independently;
// the fetch is canceled when its last waiter leaves. A failed fetch is never
// cached. If pending-load capacity is full, Load fetches directly for that
// caller without joining or publishing a shared result. A caller already
// waiting when invalidation occurs may receive its fetch result, but that
// result cannot be published and later callers use the new revision.
func (c *Cache[T]) Load(ctx context.Context, key Key, ttl time.Duration, fetch func(context.Context) (T, error)) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if !key.valid() {
		return zero, ErrInvalidKey
	}
	if ttl <= 0 {
		return zero, ErrInvalidTTL
	}
	if fetch == nil {
		return zero, errors.New("cache fetch is nil")
	}
	c.mu.Lock()
	c.initLocked()
	rev := c.currentRevision(key)
	// Lookup and registration must share the lock. A load that publishes
	// between these steps would otherwise be immediately fetched again.
	if item, ok := c.entries[key]; ok {
		if item.rev == rev && time.Now().Before(item.expires) {
			c.mu.Unlock()
			return item.value, nil
		}
		c.removeLocked(key)
	}
	fk := flightKey{key: key, rev: rev}
	f := c.flights[fk]
	if f != nil && !f.abandoned {
		f.waiters++
		c.mu.Unlock()
		return c.await(ctx, fk, f)
	}
	if f != nil || len(c.flights) >= c.limits.Pending {
		c.mu.Unlock()
		return fetch(ctx)
	}
	workCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	f = &flight[T]{done: make(chan struct{}), cancel: cancel, waiters: 1}
	c.flights[fk] = f
	c.mu.Unlock()

	go c.runFetch(workCtx, fk, f, ttl, fetch)
	return c.await(ctx, fk, f)
}

func (c *Cache[T]) await(ctx context.Context, key flightKey, f *flight[T]) (T, error) {
	select {
	case <-ctx.Done():
		c.leave(key, f)
		var zero T
		return zero, ctx.Err()
	case <-f.done:
		if err := ctx.Err(); err != nil {
			var zero T
			return zero, err
		}
		return f.value, f.err
	}
}

func (c *Cache[T]) leave(key flightKey, f *flight[T]) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.flights[key] != f {
		return
	}
	f.waiters--
	if f.waiters == 0 {
		f.abandoned = true
		f.cancel()
	}
}

func (c *Cache[T]) runFetch(ctx context.Context, key flightKey, f *flight[T], ttl time.Duration, fetch func(context.Context) (T, error)) {
	value, size, err := c.fetchValue(ctx, key.key, fetch)
	c.mu.Lock()
	if c.flights[key] == f {
		if err == nil && ctx.Err() == nil && c.currentRevision(key.key) == key.rev && size <= c.limits.Bytes {
			c.storeLocked(key.key, entry[T]{value: value, expires: time.Now().Add(ttl), bytes: size, rev: key.rev})
		}
		f.value, f.err = value, err
		delete(c.flights, key)
		close(f.done)
	}
	c.mu.Unlock()
	f.cancel()
}

// A shared fetch runs on a worker, outside HTTP recovery. Complete all
// waiters even if an application callback panics.
func (c *Cache[T]) fetchValue(ctx context.Context, key Key, fetch func(context.Context) (T, error)) (value T, size int64, err error) {
	defer func() {
		if recover() != nil {
			var zero T
			value, err = zero, errors.New("cache loader failed")
		}
	}()
	value, err = fetch(ctx)
	if err != nil {
		return value, 0, err
	}
	valueSize := int64(1)
	if c.limits.Size != nil {
		valueSize = c.limits.Size(value)
	}
	overhead := int64(len(key.Scope) + len(key.Name) + 64)
	if valueSize < 0 || valueSize > math.MaxInt64-overhead {
		return value, 0, ErrInvalidLimits
	}
	return value, overhead + valueSize, nil
}

func (c *Cache[T]) storeLocked(key Key, item entry[T]) {
	c.removeLocked(key)
	for len(c.entries) >= c.limits.Entries || item.bytes > c.limits.Bytes-c.usedBytes {
		var victim Key
		found := false
		for candidate := range c.entries {
			victim, found = candidate, true
			break
		}
		if !found {
			return
		}
		c.removeLocked(victim)
	}
	c.entries[key] = item
	c.usedBytes += item.bytes
}

func (c *Cache[T]) removeLocked(key Key) {
	if item, ok := c.entries[key]; ok {
		delete(c.entries, key)
		c.usedBytes -= item.bytes
	}
}

func (c *Cache[T]) currentRevision(key Key) revision {
	return revision{incarnation: c.incarnation, epoch: c.epochs[shardFor(key)]}
}

func (c *Cache[T]) resetLocked() {
	c.entries = make(map[Key]entry[T])
	c.usedBytes = 0
	for i := range c.epochs {
		c.epochs[i] = 0
	}
	c.incarnation = &incarnationToken{}
}

func (k Key) valid() bool { return k.Scope != "" && k.Name != "" }

func shardFor(key Key) uint8 {
	var hash uint64 = 14695981039346656037
	for i := 0; i < len(key.Scope); i++ {
		hash = (hash ^ uint64(key.Scope[i])) * 1099511628211
	}
	hash = (hash ^ 0xff) * 1099511628211
	for i := 0; i < len(key.Name); i++ {
		hash = (hash ^ uint64(key.Name[i])) * 1099511628211
	}
	return uint8(hash % shardCount)
}
