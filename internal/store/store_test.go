package store

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func newStore(maxMemory int64, p Policy) *Store {
	return New(Config{MaxMemory: maxMemory, MaxItemSize: maxMemory / 4, Policy: p, LeaseTTL: 10 * time.Second})
}

// checkAccounting recomputes the used bytes and checks the internal indexes.
func checkAccounting(t *testing.T, s *Store) {
	t.Helper()
	var sum int64
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		if len(sh.items) != len(sh.order) {
			t.Errorf("shard %d: %d items, %d in order", i, len(sh.items), len(sh.order))
		}
		for j, e := range sh.order {
			if e.idx != j || sh.items[e.key] != e {
				t.Errorf("shard %d: entry %q is misplaced", i, e.key)
			}
			sum += e.cost()
		}
		sh.mu.Unlock()
	}
	if used := s.used.Load(); used != sum {
		t.Errorf("used = %d, entries add up to %d", used, sum)
	}
}

func TestTTL(t *testing.T) {
	s := newStore(1<<20, LFU)
	s.Set("short", []byte("v"), 30*time.Millisecond)
	s.Set("forever", []byte("v"), 0)
	if _, ok := s.Get("short"); !ok {
		t.Fatal("missing before expiry")
	}
	time.Sleep(50 * time.Millisecond)
	if _, ok := s.Get("short"); ok {
		t.Fatal("still there after expiry")
	}
	if left, ok := s.TTL("forever"); !ok || left != 0 {
		t.Fatalf("TTL(forever) = %v, %v", left, ok)
	}
	s.Set("forever", []byte("v"), time.Minute)
	s.Set("forever", []byte("v"), 0) // a plain set removes the TTL
	if left, _ := s.TTL("forever"); left != 0 {
		t.Fatalf("TTL was kept: %v", left)
	}
	checkAccounting(t, s)
}

func TestSweepRemovesUnreadKeys(t *testing.T) {
	s := newStore(1<<20, LFU)
	for i := range 1000 {
		s.Set(fmt.Sprint(i), []byte("v"), 10*time.Millisecond)
	}
	stop := make(chan struct{})
	defer close(stop)
	go s.Sweep(stop)
	for deadline := time.Now().Add(3 * time.Second); s.used.Load() != 0; {
		if time.Now().After(deadline) {
			t.Fatalf("%d bytes left", s.used.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestMemoryLimit(t *testing.T) {
	for _, p := range []Policy{LFU, LRU} {
		s := newStore(1<<20, p)
		for i := range 20_000 {
			s.Set(fmt.Sprint(i), make([]byte, rand.IntN(2000)), 0)
			if used := s.used.Load(); used > 1<<20 {
				t.Fatalf("used %d bytes after write %d", used, i)
			}
		}
		if s.evictions.Load() == 0 || s.used.Load() < 1<<19 {
			t.Fatalf("evictions %d, used %d", s.evictions.Load(), s.used.Load())
		}
		checkAccounting(t, s)
	}
}

func hotKeysLeft(p Policy) int {
	s := newStore(1<<20, p)
	const hot = 100
	for range 200 {
		for i := range hot {
			key := fmt.Sprint("hot", i)
			if _, ok := s.Get(key); !ok {
				s.Set(key, make([]byte, 1000), 0)
			}
		}
	}
	for i := range 5000 { // a scan of keys that are used once
		s.Set(fmt.Sprint("scan", i), make([]byte, 1000), 0)
	}
	left := 0
	for i := range hot {
		if _, ok := s.Get(fmt.Sprint("hot", i)); ok {
			left++
		}
	}
	return left
}

func TestLFUKeepsHotKeysDuringScan(t *testing.T) {
	lfu, lru := hotKeysLeft(LFU), hotKeysLeft(LRU)
	t.Logf("hot keys left after a scan: lfu %d%%, lru %d%%", lfu, lru)
	if lfu < 90 || lru > 20 {
		t.Fatalf("unexpected: lfu %d, lru %d", lfu, lru)
	}
}

func TestDecay(t *testing.T) {
	e := &entry{freq: 50}
	decay(e, 10*lfuDecay+1)
	if e.freq != 40 {
		t.Fatalf("freq = %d, want 40", e.freq)
	}
	decay(e, 1000*lfuDecay)
	if e.freq != 0 {
		t.Fatalf("freq = %d, want 0", e.freq)
	}
}

func TestTooBigRemovesOldValue(t *testing.T) {
	s := newStore(1<<20, LFU)
	s.Set("k", []byte("old"), 0)
	if s.Set("k", make([]byte, 1<<19), 0) {
		t.Fatal("cached a value over the limit")
	}
	if _, ok := s.Get("k"); ok {
		t.Fatal("the old value survived")
	}
	checkAccounting(t, s)
}

func TestIncr(t *testing.T) {
	s := newStore(1<<20, LFU)
	var wg sync.WaitGroup
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				if _, err := s.IncrBy("n", 1, time.Minute); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()
	if n, _ := s.IncrBy("n", -1, 0); n != 4999 {
		t.Fatalf("n = %d", n)
	}
	if left, _ := s.TTL("n"); left <= 0 {
		t.Fatal("incr lost the TTL")
	}
	s.Set("text", []byte("abc"), 0)
	if _, err := s.IncrBy("text", 1, 0); err != ErrNotInteger {
		t.Fatal(err)
	}
	s.Set("max", []byte("9223372036854775807"), 0)
	if _, err := s.IncrBy("max", 1, 0); err != ErrOverflow {
		t.Fatal(err)
	}
	checkAccounting(t, s)
}

func TestLeaseLetsOneCallerLoad(t *testing.T) {
	s := newStore(1<<20, LFU)
	var loads atomic.Int32
	var wg sync.WaitGroup
	for i := range 100 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			result, v, token := s.GetLease("k", uint64(i), 5*time.Second)
			if result == LeaseGranted {
				loads.Add(1)
				time.Sleep(50 * time.Millisecond)
				v = []byte("value")
				s.SetLease("k", token, v, 0)
			}
			if !bytes.Equal(v, []byte("value")) {
				t.Errorf("got %q (%v)", v, result)
			}
		}()
	}
	wg.Wait()
	if loads.Load() != 1 {
		t.Fatalf("%d loads", loads.Load())
	}
}

func TestDeleteDuringLoadRejectsOldValue(t *testing.T) {
	s := newStore(1<<20, LFU)
	_, _, token := s.GetLease("k", 1, 0)
	s.Delete("k")
	if r := s.SetLease("k", token, []byte("old"), 0); r != SetStale {
		t.Fatalf("SetLease = %v", r)
	}
	if _, ok := s.Get("k"); ok {
		t.Fatal("the old value came back")
	}
	checkAccounting(t, s)
}

func TestTooBigLoadIsSharedWithWaiters(t *testing.T) {
	s := newStore(1<<20, LFU)
	_, _, token := s.GetLease("k", 1, 0)
	got := make(chan int)
	go func() {
		_, v, _ := s.GetLease("k", 2, 5*time.Second)
		got <- len(v)
	}()
	time.Sleep(30 * time.Millisecond)
	if r := s.SetLease("k", token, make([]byte, 1<<19), 0); r != SetSkipped {
		t.Fatalf("SetLease = %v", r)
	}
	if n := <-got; n != 1<<19 {
		t.Fatalf("the waiter got %d bytes", n)
	}
}

func TestLeasePassesOn(t *testing.T) {
	for name, end := range map[string]func(*Store, uint64){
		"freed":        func(s *Store, token uint64) { s.FreeLease("k", token) },
		"disconnected": func(s *Store, _ uint64) { s.ReleaseOwner(1) },
		"expired":      func(*Store, uint64) {},
	} {
		t.Run(name, func(t *testing.T) {
			s := newStore(1<<20, LFU)
			s.cfg.LeaseTTL = 200 * time.Millisecond
			_, _, token := s.GetLease("k", 1, 0)
			got := make(chan LeaseResult)
			go func() {
				r, _, _ := s.GetLease("k", 2, 5*time.Second)
				got <- r
			}()
			time.Sleep(20 * time.Millisecond)
			end(s, token)
			if r := <-got; r != LeaseGranted {
				t.Fatalf("the waiter got %v", r)
			}
		})
	}
}

func TestConcurrentUse(t *testing.T) {
	s := newStore(1<<20, LFU)
	stop := make(chan struct{})
	go s.Sweep(stop)
	var wg sync.WaitGroup
	for w := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 20_000 {
				key := fmt.Sprint(rand.IntN(3000))
				value := make([]byte, rand.IntN(1500))
				switch rand.IntN(12) {
				case 0, 1, 2:
					s.Set(key, value, time.Duration(rand.IntN(20))*time.Millisecond)
				case 3:
					s.Delete(key)
				case 4:
					_, _ = s.IncrBy("n"+key, 1, 0)
				case 5:
					s.Expire(key, time.Duration(rand.IntN(5))*time.Millisecond)
				case 6:
					if r, _, token := s.GetLease(key, uint64(w), time.Millisecond); r == LeaseGranted {
						s.SetLease(key, token, value, 0)
					}
				case 7:
					if rand.IntN(500) == 0 {
						s.Flush()
					}
					s.ReleaseOwner(uint64(w))
				default:
					s.Get(key)
				}
			}
		}()
	}
	wg.Wait()
	close(stop)
	checkAccounting(t, s)
	if used := s.used.Load(); used > 1<<20 {
		t.Fatalf("used %d bytes", used)
	}
}

func BenchmarkGet(b *testing.B) {
	s := newStore(64<<20, LFU)
	keys := make([]string, 10_000)
	for i := range keys {
		keys[i] = fmt.Sprint("key", i)
		s.Set(keys[i], make([]byte, 500), 0)
	}
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			s.Get(keys[rand.IntN(len(keys))])
		}
	})
}
