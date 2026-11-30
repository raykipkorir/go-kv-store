// Package store implements a concurrency-safe, sharded, in-memory key-value
// store with optional per-key expiry.
package store

import (
	"hash/fnv"
	"sort"
	"sync"
	"time"
)

const defaultShards = 32

type entry struct {
	value     []byte
	expiresAt time.Time // zero means no expiry
}

func (e entry) expired(now time.Time) bool {
	return !e.expiresAt.IsZero() && !now.Before(e.expiresAt)
}

type shard struct {
	mu   sync.RWMutex
	data map[string]entry
}

// Store is a sharded in-memory key-value store. The zero value is not usable;
// create one with New.
type Store struct {
	shards []*shard
	now    func() time.Time

	stop      chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup
}

// Option configures a Store.
type Option func(*config)

type config struct {
	shards        int
	sweepInterval time.Duration
	now           func() time.Time
}

// WithShards sets the number of shards (default 32). Values < 1 are ignored.
func WithShards(n int) Option {
	return func(c *config) {
		if n > 0 {
			c.shards = n
		}
	}
}

// WithSweepInterval sets how often expired keys are actively removed
// (default 1s). A value <= 0 disables the background sweeper; expired keys
// are then only removed lazily when accessed.
func WithSweepInterval(d time.Duration) Option {
	return func(c *config) { c.sweepInterval = d }
}

// WithClock overrides the time source. Intended for tests.
func WithClock(now func() time.Time) Option {
	return func(c *config) { c.now = now }
}

// New creates a Store. Call Close to stop the background sweeper.
func New(opts ...Option) *Store {
	cfg := config{shards: defaultShards, sweepInterval: time.Second, now: time.Now}
	for _, o := range opts {
		o(&cfg)
	}

	s := &Store{
		shards: make([]*shard, cfg.shards),
		now:    cfg.now,
		stop:   make(chan struct{}),
	}
	for i := range s.shards {
		s.shards[i] = &shard{data: make(map[string]entry)}
	}

	if cfg.sweepInterval > 0 {
		s.wg.Add(1)
		go s.sweepLoop(cfg.sweepInterval)
	}
	return s
}

func (s *Store) shardFor(key string) *shard {
	h := fnv.New32a()
	h.Write([]byte(key))
	return s.shards[h.Sum32()%uint32(len(s.shards))]
}

// Set stores value under key with no expiry, replacing any existing value.
func (s *Store) Set(key string, value []byte) {
	s.SetWithTTL(key, value, 0)
}

// SetWithTTL stores value under key. If ttl > 0 the key expires after ttl.
// The value is copied, so callers may reuse the slice.
func (s *Store) SetWithTTL(key string, value []byte, ttl time.Duration) {
	e := entry{value: clone(value)}
	if ttl > 0 {
		e.expiresAt = s.now().Add(ttl)
	}
	sh := s.shardFor(key)
	sh.mu.Lock()
	sh.data[key] = e
	sh.mu.Unlock()
}

// Get returns a copy of the value for key and whether it was present.
func (s *Store) Get(key string) ([]byte, bool) {
	sh := s.shardFor(key)
	now := s.now()

	sh.mu.RLock()
	e, ok := sh.data[key]
	sh.mu.RUnlock()

	if !ok {
		return nil, false
	}
	if e.expired(now) {
		s.deleteIfExpired(sh, key, now)
		return nil, false
	}
	return clone(e.value), true
}

// Delete removes key and reports whether it was present (and unexpired).
func (s *Store) Delete(key string) bool {
	sh := s.shardFor(key)
	now := s.now()
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, ok := sh.data[key]
	if !ok {
		return false
	}
	delete(sh.data, key)
	return !e.expired(now)
}

// Exists reports whether key is present and unexpired.
func (s *Store) Exists(key string) bool {
	_, ok := s.TTL(key)
	return ok
}

// TTL returns the remaining time to live for key. It returns (0, true) for a
// key with no expiry and (0, false) if the key is missing or expired.
func (s *Store) TTL(key string) (time.Duration, bool) {
	sh := s.shardFor(key)
	now := s.now()
	sh.mu.RLock()
	e, ok := sh.data[key]
	sh.mu.RUnlock()
	if !ok || e.expired(now) {
		return 0, false
	}
	if e.expiresAt.IsZero() {
		return 0, true
	}
	return e.expiresAt.Sub(now), true
}

// Expire sets a TTL on an existing key. A ttl <= 0 removes any expiry
// (persists the key). It reports whether the key existed.
func (s *Store) Expire(key string, ttl time.Duration) bool {
	sh := s.shardFor(key)
	now := s.now()
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, ok := sh.data[key]
	if !ok || e.expired(now) {
		return false
	}
	if ttl > 0 {
		e.expiresAt = now.Add(ttl)
	} else {
		e.expiresAt = time.Time{}
	}
	sh.data[key] = e
	return true
}

// Keys returns all unexpired keys in sorted order.
func (s *Store) Keys() []string {
	now := s.now()
	var keys []string
	for _, sh := range s.shards {
		sh.mu.RLock()
		for k, e := range sh.data {
			if !e.expired(now) {
				keys = append(keys, k)
			}
		}
		sh.mu.RUnlock()
	}
	sort.Strings(keys)
	return keys
}

// Len returns the number of unexpired keys.
func (s *Store) Len() int {
	now := s.now()
	n := 0
	for _, sh := range s.shards {
		sh.mu.RLock()
		for _, e := range sh.data {
			if !e.expired(now) {
				n++
			}
		}
		sh.mu.RUnlock()
	}
	return n
}

// Flush removes all keys.
func (s *Store) Flush() {
	for _, sh := range s.shards {
		sh.mu.Lock()
		sh.data = make(map[string]entry)
		sh.mu.Unlock()
	}
}

// Close stops the background sweeper. It is safe to call more than once.
// The store remains usable after Close; expiry just becomes lazy-only.
func (s *Store) Close() {
	s.closeOnce.Do(func() { close(s.stop) })
	s.wg.Wait()
}

func (s *Store) sweepLoop(interval time.Duration) {
	defer s.wg.Done()
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-t.C:
			s.sweep()
		}
	}
}

// sweep removes all expired keys, locking one shard at a time.
func (s *Store) sweep() {
	now := s.now()
	for _, sh := range s.shards {
		sh.mu.Lock()
		for k, e := range sh.data {
			if e.expired(now) {
				delete(sh.data, k)
			}
		}
		sh.mu.Unlock()
	}
}

// deleteIfExpired re-checks under the write lock so a concurrent Set of a
// fresh value is never clobbered.
func (s *Store) deleteIfExpired(sh *shard, key string, now time.Time) {
	sh.mu.Lock()
	if e, ok := sh.data[key]; ok && e.expired(now) {
		delete(sh.data, key)
	}
	sh.mu.Unlock()
}

func clone(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}
