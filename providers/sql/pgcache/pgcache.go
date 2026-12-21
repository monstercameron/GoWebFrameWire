// Package pgcache publishes committed cache invalidations and applies durable
// invalidation streams on each replica.
package pgcache

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/monstercameron/GoWebFrameWire/cache"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/pgevent"
)

const (
	// ShardCount is the fixed number of independent invalidation streams.
	ShardCount        = 64
	pageSize          = pgevent.MaxPageSize
	maxAppBytes       = 128
	maxKeyPartBytes   = 4096
	maxKeysPerPublish = 4096
	maxKeyBytes       = pgevent.MaxPayloadBytes / 8
)

// Invalidation lists the scoped cache keys affected by one committed write.
// Keys are sorted and unique when published.
type Invalidation struct {
	Keys []cache.Key
}

// Topic is the transaction-aware subset of pgevent.Topic required by Cache.
// Publish must append into tx without committing it. Read must return durable,
// sequence-ordered pages and report pgevent.ErrGap after retention loss.
type Topic interface {
	Publish(ctx context.Context, tx *sql.Tx, stream string, value Invalidation) (pgevent.Event[Invalidation], error)
	Read(ctx context.Context, stream string, after uint64, limit int) ([]pgevent.Event[Invalidation], error)
}

// Watermarks reads every invalidation stream head inside tx. Call it in the
// same repeatable-read transaction as the snapshot used to rebuild cache
// entries. The caller owns tx; this function neither commits nor rolls it back.
func Watermarks(ctx context.Context, tx *sql.Tx, topic *pgevent.Topic[Invalidation], app string) ([ShardCount]uint64, error) {
	var watermarks [ShardCount]uint64
	if ctx == nil || tx == nil || topic == nil {
		return watermarks, errors.New("pgcache: context, transaction, and topic are required")
	}
	if err := validateApp(app); err != nil {
		return watermarks, err
	}
	for shard := range watermarks {
		head, err := topic.Head(ctx, tx, streamName(app, uint8(shard)))
		if err != nil {
			return [ShardCount]uint64{}, fmt.Errorf("pgcache: read shard %d watermark: %w", shard, err)
		}
		watermarks[shard] = head
	}
	return watermarks, nil
}

// Fencing errors stay internal: callers retry CatchUp, and Load never returns
// errFenced.
var (
	errSuperseded = errors.New("pgcache: catch-up superseded by a loss of trust")
	errFenced     = errors.New("pgcache: fill outlived its trust generation")
)

// Cache publishes invalidations to fixed streams and consumes all streams for
// one process-local cache. Its cache is private so untrusted replicas can
// bypass it while disconnected or recovering. It is safe for concurrent use.
type Cache[T any] struct {
	backend *cache.Cache[T]
	topic   Topic
	app     string

	// mu guards the fields below and orders backend reads and evictions with
	// them. It is never held while calling Topic or fetch.
	mu      sync.RWMutex
	cursors [ShardCount]uint64
	trusted [ShardCount]bool
	// generation changes whenever trust is lost. Work that captured an older
	// value must not advance a cursor, restore trust, or store a fill.
	generation uint64
}

// New creates a replica cache. It begins untrusted; call Reset with a
// consistent snapshot watermark and then CatchUp before serving cache hits.
func New[T any](app string, backend *cache.Cache[T], topic Topic) (*Cache[T], error) {
	if validateApp(app) != nil || backend == nil || topic == nil {
		return nil, errors.New("pgcache: app, cache, and topic are required")
	}
	return &Cache[T]{app: app, backend: backend, topic: topic}, nil
}

// Run catches up every invalidation stream immediately and then at interval
// until ctx is canceled. Call it for each replica; notifications may trigger
// additional CatchUp calls but do not replace this polling bound. A catch-up
// error ends Run and leaves the replica untrusted until recovery succeeds.
// interval must be positive.
func (c *Cache[T]) Run(ctx context.Context, interval time.Duration) error {
	if c == nil || ctx == nil || interval <= 0 {
		return errors.New("pgcache: cache, context, and positive interval are required")
	}
	if err := c.CatchUp(ctx); err != nil {
		return err
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := c.CatchUp(ctx); err != nil {
				return err
			}
		}
	}
}

// Publish appends one event per affected fixed shard to tx. The caller must
// lock its feed row before calling Publish. Shard order is ascending, then
// keys are sorted by scope and name. The caller owns commit and rollback.
func Publish(ctx context.Context, tx *sql.Tx, topic Topic, app string, keys []cache.Key) error {
	if ctx == nil || tx == nil || topic == nil {
		return errors.New("pgcache: context, transaction, topic, and app are required")
	}
	if err := validateApp(app); err != nil {
		return err
	}
	if len(keys) > maxKeysPerPublish {
		return errors.New("pgcache: too many invalidation keys")
	}
	if len(keys) == 0 {
		return nil
	}
	byShard := make(map[uint8][]cache.Key, len(keys))
	keyBytes := 0
	for _, key := range keys {
		if err := validateKey(key); err != nil {
			return err
		}
		keyBytes += len(key.Scope) + len(key.Name)
		if keyBytes > maxKeyBytes {
			return errors.New("pgcache: invalidation keys exceed byte limit")
		}
		shard := shardFor(key)
		byShard[shard] = append(byShard[shard], key)
	}
	shards := make([]int, 0, len(byShard))
	for shard := range byShard {
		shards = append(shards, int(shard))
	}
	sort.Ints(shards)
	for _, shard := range shards {
		group := byShard[uint8(shard)]
		sort.Slice(group, func(i, j int) bool {
			if group[i].Scope != group[j].Scope {
				return group[i].Scope < group[j].Scope
			}
			return group[i].Name < group[j].Name
		})
		group = uniqueKeys(group)
		if _, err := topic.Publish(ctx, tx, streamName(app, uint8(shard)), Invalidation{Keys: group}); err != nil {
			return fmt.Errorf("pgcache: publish shard %d invalidation: %w", shard, err)
		}
	}
	return nil
}

// Lookup returns a hit only when this replica has a trusted checkpoint for
// the key's shard. While disconnected or recovering it always reports a miss.
func (c *Cache[T]) Lookup(ctx context.Context, key cache.Key) (T, bool, error) {
	var zero T
	if c == nil || c.backend == nil {
		return zero, false, errors.New("pgcache: cache is unavailable")
	}
	if ctx == nil {
		return zero, false, errors.New("pgcache: context is required")
	}
	if err := validateKey(key); err != nil {
		return zero, false, err
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	if !c.trusted[shardFor(key)] {
		return zero, false, nil
	}
	return c.backend.Lookup(ctx, key)
}

// Load uses the local cache only while its shard is trusted. During recovery
// it invokes fetch directly and never shares or stores the result. A fill that
// is still running when trust is lost returns its value without storing it.
func (c *Cache[T]) Load(ctx context.Context, key cache.Key, ttl time.Duration, fetch func(context.Context) (T, error)) (T, error) {
	if c == nil || c.backend == nil {
		var zero T
		return zero, errors.New("pgcache: cache is unavailable")
	}
	if ctx == nil {
		var zero T
		return zero, errors.New("pgcache: context is required")
	}
	if err := validateKey(key); err != nil {
		var zero T
		return zero, err
	}
	if ttl <= 0 {
		var zero T
		return zero, cache.ErrInvalidTTL
	}
	if fetch == nil {
		var zero T
		return zero, errors.New("pgcache: fetch is required")
	}
	if err := ctx.Err(); err != nil {
		var zero T
		return zero, err
	}
	shard := shardFor(key)
	c.mu.RLock()
	trusted, generation := c.trusted[shard], c.generation
	c.mu.RUnlock()
	if !trusted {
		return fetch(ctx)
	}
	// The backend may register this fill after trust was lost, where an earlier
	// Clear cannot fence it. The fill checks the generation itself, because the
	// backend never stores a failed fetch.
	var fenced bool
	value, err := c.backend.Load(ctx, key, ttl, func(ctx context.Context) (T, error) {
		value, err := fetch(ctx)
		if err == nil && !c.current(generation) {
			fenced = true
			return value, errFenced
		}
		return value, err
	})
	if !errors.Is(err, errFenced) {
		return value, err
	}
	if fenced {
		return value, nil
	}
	// This caller joined another caller's outdated fill, which may be older
	// than the state this caller observed.
	return fetch(ctx)
}

// Reset clears all cached entries and starts replay after consistent snapshot
// watermarks. A shard becomes trusted only after CatchUp has drained its log.
// The caller must obtain watermarks from the same snapshot used to rebuild any
// cache entries; passing arbitrary cursors can hide invalidations. Reset does
// not wait for a running CatchUp, which can no longer change this replica.
func (c *Cache[T]) Reset(ctx context.Context, watermarks [ShardCount]uint64) error {
	if c == nil || c.backend == nil {
		return errors.New("pgcache: cache is unavailable")
	}
	if ctx == nil {
		return errors.New("pgcache: context is required")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.generation++
	clear(c.trusted[:])
	if err := c.backend.Clear(ctx); err != nil {
		return err
	}
	c.cursors = watermarks
	return nil
}

// CatchUp reads every fixed stream and advances each checkpoint only after
// every invalidation in that event has been applied. Calling it periodically
// provides missed-wake recovery; notifications may only shorten the delay.
// Concurrent calls are safe. A call overtaken by Reset, Disconnect, or another
// failed CatchUp returns an error and leaves recovery to a later call.
func (c *Cache[T]) CatchUp(ctx context.Context) error {
	if c == nil || c.backend == nil || c.topic == nil {
		return errors.New("pgcache: cache is unavailable")
	}
	if ctx == nil {
		return errors.New("pgcache: context is required")
	}
	c.mu.RLock()
	generation := c.generation
	c.mu.RUnlock()
	for shard := 0; shard < ShardCount; shard++ {
		if err := c.catchUpShard(ctx, uint8(shard), generation); err != nil {
			c.distrust(generation, err)
			return err
		}
	}
	return nil
}

func (c *Cache[T]) catchUpShard(ctx context.Context, shard uint8, generation uint64) error {
	for {
		c.mu.RLock()
		after, superseded := c.cursors[shard], c.generation != generation
		c.mu.RUnlock()
		if superseded {
			return errSuperseded
		}
		page, err := c.topic.Read(ctx, streamName(c.app, shard), after, pageSize)
		if err != nil {
			return fmt.Errorf("pgcache: read shard %d invalidations: %w", shard, err)
		}
		if len(page) > pageSize {
			return errors.New("pgcache: invalidation page exceeds limit")
		}
		for _, event := range page {
			if event.Sequence != after+1 {
				return fmt.Errorf("pgcache: shard %d sequence gap after %d", shard, after)
			}
			for _, key := range event.Value.Keys {
				if validateKey(key) != nil || shardFor(key) != shard {
					return errors.New("pgcache: invalid key in invalidation event")
				}
			}
			if err := c.apply(ctx, shard, generation, event); err != nil {
				return err
			}
			after = event.Sequence
		}
		if len(page) < pageSize {
			return c.trust(shard, generation)
		}
	}
}

// apply evicts the keys of one validated event and then advances the cursor.
func (c *Cache[T]) apply(ctx context.Context, shard uint8, generation uint64, event pgevent.Event[Invalidation]) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.generation != generation {
		return errSuperseded
	}
	if event.Sequence <= c.cursors[shard] {
		return nil // A concurrent CatchUp already applied it.
	}
	for _, key := range event.Value.Keys {
		if err := c.backend.Invalidate(ctx, key); err != nil {
			return fmt.Errorf("pgcache: evict shard %d key: %w", shard, err)
		}
	}
	c.cursors[shard] = event.Sequence
	return nil
}

func (c *Cache[T]) trust(shard uint8, generation uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.generation != generation {
		return errSuperseded
	}
	c.trusted[shard] = true
	return nil
}

// Disconnect makes every shard untrusted and clears the cache until a later
// CatchUp drains each log again. It does not wait for a running CatchUp, and
// Topic.Read may call it.
func (c *Cache[T]) Disconnect() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.generation++
	clear(c.trusted[:])
	// Clear cannot fail with a background context.
	_ = c.backend.Clear(context.Background())
}

func (c *Cache[T]) current(generation uint64) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.generation == generation
}

// distrust records a failed CatchUp. A failure from an older generation says
// nothing about the current one and is ignored.
func (c *Cache[T]) distrust(generation uint64, cause error) {
	gap := errors.Is(cause, pgevent.ErrGap) // May call Topic error methods.
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.generation != generation {
		return
	}
	c.generation++
	clear(c.trusted[:])
	if gap {
		// Clear cannot fail with a background context.
		_ = c.backend.Clear(context.Background())
	}
}

func streamName(app string, shard uint8) string {
	return fmt.Sprintf("cache/%s/%02d", app, shard)
}

func shardFor(key cache.Key) uint8 {
	var hash uint64 = 14695981039346656037
	for i := 0; i < len(key.Scope); i++ {
		hash = (hash ^ uint64(key.Scope[i])) * 1099511628211
	}
	hash = (hash ^ 0xff) * 1099511628211
	for i := 0; i < len(key.Name); i++ {
		hash = (hash ^ uint64(key.Name[i])) * 1099511628211
	}
	return uint8(hash % ShardCount)
}

func uniqueKeys(keys []cache.Key) []cache.Key {
	if len(keys) < 2 {
		return keys
	}
	out := keys[:1]
	for _, key := range keys[1:] {
		last := out[len(out)-1]
		if key.Scope != last.Scope || key.Name != last.Name {
			out = append(out, key)
		}
	}
	return out
}

func validateApp(app string) error {
	if app == "" || len(app) > maxAppBytes || !utf8.ValidString(app) {
		return errors.New("pgcache: invalid app")
	}
	return nil
}

func validateKey(key cache.Key) error {
	if key.Scope == "" || key.Name == "" || len(key.Scope) > maxKeyPartBytes || len(key.Name) > maxKeyPartBytes || !utf8.ValidString(key.Scope) || !utf8.ValidString(key.Name) {
		return cache.ErrInvalidKey
	}
	return nil
}
