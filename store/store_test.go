package store

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeClock is a manually advanced clock for deterministic TTL tests.
type fakeClock struct{ ns atomic.Int64 }

func newFakeClock() *fakeClock {
	c := &fakeClock{}
	c.ns.Store(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	return c
}
func (c *fakeClock) Now() time.Time          { return time.Unix(0, c.ns.Load()) }
func (c *fakeClock) Advance(d time.Duration) { c.ns.Add(int64(d)) }

func newTestStore(t *testing.T, clk *fakeClock) *Store {
	t.Helper()
	s := New(WithClock(clk.Now), WithSweepInterval(0))
	t.Cleanup(s.Close)
	return s
}

func TestSetGetDelete(t *testing.T) {
	s := newTestStore(t, newFakeClock())

	if _, ok := s.Get("a"); ok {
		t.Fatal("expected missing key")
	}
	s.Set("a", []byte("1"))
	if v, ok := s.Get("a"); !ok || string(v) != "1" {
		t.Fatalf("Get(a) = %q, %v", v, ok)
	}
	s.Set("a", []byte("2"))
	if v, _ := s.Get("a"); string(v) != "2" {
		t.Fatalf("overwrite failed: %q", v)
	}
	if !s.Delete("a") {
		t.Fatal("Delete(a) = false, want true")
	}
	if s.Delete("a") {
		t.Fatal("second Delete(a) = true, want false")
	}
}

func TestValuesAreCopied(t *testing.T) {
	s := newTestStore(t, newFakeClock())
	buf := []byte("hello")
	s.Set("k", buf)
	buf[0] = 'J'
	got, _ := s.Get("k")
	if string(got) != "hello" {
		t.Fatalf("store aliased caller's slice: %q", got)
	}
	got[0] = 'Y'
	again, _ := s.Get("k")
	if string(again) != "hello" {
		t.Fatalf("Get returned aliased slice: %q", again)
	}
}

func TestTTL(t *testing.T) {
	clk := newFakeClock()
	s := newTestStore(t, clk)

	s.SetWithTTL("k", []byte("v"), 10*time.Second)
	if ttl, ok := s.TTL("k"); !ok || ttl != 10*time.Second {
		t.Fatalf("TTL = %v, %v", ttl, ok)
	}
	clk.Advance(9 * time.Second)
	if !s.Exists("k") {
		t.Fatal("key expired too early")
	}
	clk.Advance(time.Second)
	if _, ok := s.Get("k"); ok {
		t.Fatal("key should have expired")
	}
	if s.Len() != 0 {
		t.Fatalf("Len = %d, want 0", s.Len())
	}
}

func TestExpireAndPersist(t *testing.T) {
	clk := newFakeClock()
	s := newTestStore(t, clk)

	if s.Expire("missing", time.Second) {
		t.Fatal("Expire on missing key returned true")
	}
	s.Set("k", []byte("v"))
	if ttl, ok := s.TTL("k"); !ok || ttl != 0 {
		t.Fatalf("persistent key TTL = %v, %v", ttl, ok)
	}
	s.Expire("k", 5*time.Second)
	if ttl, _ := s.TTL("k"); ttl != 5*time.Second {
		t.Fatalf("TTL after Expire = %v", ttl)
	}
	s.Expire("k", 0) // persist
	clk.Advance(time.Hour)
	if !s.Exists("k") {
		t.Fatal("persisted key expired")
	}
}

func TestKeysLenFlush(t *testing.T) {
	clk := newFakeClock()
	s := newTestStore(t, clk)
	s.Set("b", nil)
	s.Set("a", nil)
	s.SetWithTTL("c", nil, time.Second)
	clk.Advance(2 * time.Second)

	keys := s.Keys()
	if fmt.Sprint(keys) != "[a b]" {
		t.Fatalf("Keys = %v", keys)
	}
	if s.Len() != 2 {
		t.Fatalf("Len = %d", s.Len())
	}
	s.Flush()
	if s.Len() != 0 {
		t.Fatalf("Len after Flush = %d", s.Len())
	}
}

func TestSweeperRemovesExpired(t *testing.T) {
	clk := newFakeClock()
	s := New(WithClock(clk.Now), WithSweepInterval(0))
	defer s.Close()

	s.SetWithTTL("k", []byte("v"), time.Second)
	clk.Advance(2 * time.Second)
	s.sweep()

	sh := s.shardFor("k")
	sh.mu.RLock()
	_, present := sh.data["k"]
	sh.mu.RUnlock()
	if present {
		t.Fatal("sweep did not remove expired key")
	}
}

func TestCloseIdempotent(t *testing.T) {
	s := New(WithSweepInterval(time.Millisecond))
	s.Close()
	s.Close()
}

func TestConcurrentAccess(t *testing.T) {
	s := New(WithSweepInterval(time.Millisecond))
	defer s.Close()

	var wg sync.WaitGroup
	for g := range 16 {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := range 1000 {
				k := fmt.Sprintf("k%d", i%50)
				switch i % 5 {
				case 0:
					s.Set(k, []byte("v"))
				case 1:
					s.SetWithTTL(k, []byte("v"), time.Millisecond)
				case 2:
					s.Get(k)
				case 3:
					s.Delete(k)
				case 4:
					s.Keys()
				}
			}
		}(g)
	}
	wg.Wait()
}

func BenchmarkSetGetParallel(b *testing.B) {
	s := New(WithSweepInterval(0))
	defer s.Close()
	val := []byte("value")
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			k := fmt.Sprintf("k%d", i%1024)
			if i%4 == 0 {
				s.Set(k, val)
			} else {
				s.Get(k)
			}
			i++
		}
	})
}
