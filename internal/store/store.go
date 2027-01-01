// Package store is the in-memory cache: sharded map, TTLs, a byte limit with
// LFU/LRU eviction on write, and leases that stop stampedes and stale refills.
package store

import (
	"errors"
	"hash/maphash"
	"math"
	"math/rand/v2"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

const (
	shardCount = 64 // must be a power of two

	// entryOverhead estimates what an entry costs beyond its key and value:
	// the struct, its map slot, its slice slot and allocator rounding.
	entryOverhead = 160

	evictionSamples = 8

	lfuStart     = 5  // new keys start here so they are not evicted at once
	lfuLogFactor = 10 // higher means the counter grows more slowly
	lfuDecay     = int64(time.Minute)

	sweepInterval = 250 * time.Millisecond
	sweepPerShard = 256
	leaseSweep    = 5 * time.Second

	maxIntDigits = 20
)

// Policy chooses which key is removed when memory is full.
type Policy uint8

const (
	LFU Policy = iota // remove the least frequently used
	LRU               // remove the least recently used
)

var (
	ErrNotInteger = errors.New("value is not an integer")
	ErrOverflow   = errors.New("increment would overflow")
)

// Config sets the limits of a Store.
type Config struct {
	MaxMemory   int64
	MaxItemSize int64
	Policy      Policy
	LeaseTTL    time.Duration
}

type entry struct {
	key        string
	value      []byte // never modified in place, so readers can use it unlocked
	expiresAt  int64  // 0 means never
	lastAccess int64
	decayAt    int64
	idx        int // position in shard.order
	freq       uint8
}

func (e *entry) cost() int64 { return cost(len(e.key), len(e.value)) }

func (e *entry) expired(now int64) bool { return e.expiresAt != 0 && now >= e.expiresAt }

func cost(keyLen, valueLen int) int64 { return int64(keyLen) + int64(valueLen) + entryOverhead }

// lease is the right to load one key. value and hasValue are written before
// done is closed and only read after it.
type lease struct {
	token     uint64
	owner     uint64
	expiresAt int64
	done      chan struct{}
	value     []byte
	hasValue  bool
}

type shard struct {
	mu     sync.Mutex
	items  map[string]*entry
	order  []*entry // the same entries, for random sampling and sweeping
	leases map[string]*lease
	cursor int
}

// Store is safe for concurrent use.
type Store struct {
	cfg    Config
	start  time.Time
	seed   maphash.Seed
	shards [shardCount]shard
	used   atomic.Int64
	token  atomic.Uint64

	hits, misses, coalesced, sets, deletes atomic.Int64
	evictions, expirations, skipped        atomic.Int64
	staleSets, leaseTimeouts               atomic.Int64
}

// New returns an empty Store.
func New(cfg Config) *Store {
	s := &Store{cfg: cfg, start: time.Now(), seed: maphash.MakeSeed()}
	// A random start keeps tokens from a previous daemon from matching ours.
	s.token.Store(rand.Uint64() >> 1)
	for i := range s.shards {
		s.shards[i].items = make(map[string]*entry)
		s.shards[i].leases = make(map[string]*lease)
	}
	return s
}

// now is a monotonic clock, so wall clock changes cannot expire keys.
func (s *Store) now() int64 { return int64(time.Since(s.start)) + 1 }

func (s *Store) shardFor(key string) *shard {
	return &s.shards[maphash.String(s.seed, key)&(shardCount-1)]
}

// Get returns the value, or false on a miss.
func (s *Store) Get(key string) ([]byte, bool) {
	sh := s.shardFor(key)
	now := s.now()
	sh.mu.Lock()
	e := s.liveLocked(sh, key, now)
	if e == nil {
		sh.mu.Unlock()
		s.misses.Add(1)
		return nil, false
	}
	s.touch(e, now)
	v := e.value
	sh.mu.Unlock()
	s.hits.Add(1)
	return v, true
}

// Set stores a value. ttl 0 means no expiry. It returns false when the value is
// too big to cache; any older value is removed, because it is now out of date.
func (s *Store) Set(key string, value []byte, ttl time.Duration) bool {
	sh := s.shardFor(key)
	if s.tooBig(key, value) {
		sh.mu.Lock()
		s.removeLocked(sh, sh.items[key])
		endLease(sh, key, value, true)
		sh.mu.Unlock()
		s.skipped.Add(1)
		return false
	}
	s.reserve(cost(len(key), len(value)))
	sh.mu.Lock()
	s.putLocked(sh, key, value, s.deadline(ttl))
	endLease(sh, key, value, true)
	sh.mu.Unlock()
	s.sets.Add(1)
	return true
}

// Drop removes a key whose new value was too big to even read.
func (s *Store) Drop(key string) {
	s.remove(key)
	s.skipped.Add(1)
}

// Delete removes a key and cancels any load in progress, so a value read before
// the delete cannot be stored after it.
func (s *Store) Delete(key string) bool {
	s.deletes.Add(1)
	return s.remove(key)
}

func (s *Store) remove(key string) bool {
	sh := s.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e := s.liveLocked(sh, key, s.now())
	s.removeLocked(sh, e)
	endLease(sh, key, nil, false)
	return e != nil
}

// IncrBy adds n to an integer value. ttl applies only if the key is created.
func (s *Store) IncrBy(key string, n int64, ttl time.Duration) (int64, error) {
	reserved := cost(len(key), maxIntDigits)
	s.reserve(reserved)
	sh := s.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	current, expiresAt := int64(0), s.deadline(ttl)
	if e := s.liveLocked(sh, key, s.now()); e != nil {
		v, err := strconv.ParseInt(string(e.value), 10, 64)
		if err != nil {
			s.used.Add(-reserved)
			return 0, ErrNotInteger
		}
		current, expiresAt = v, e.expiresAt
	}
	if (n > 0 && current > math.MaxInt64-n) || (n < 0 && current < math.MinInt64-n) {
		s.used.Add(-reserved)
		return 0, ErrOverflow
	}
	current += n
	value := strconv.AppendInt(nil, current, 10)
	s.used.Add(cost(len(key), len(value)) - reserved)
	s.putLocked(sh, key, value, expiresAt)
	endLease(sh, key, value, true)
	return current, nil
}

// Expire changes the time left. A ttl of zero or less removes the key.
func (s *Store) Expire(key string, ttl time.Duration) bool {
	sh := s.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e := s.liveLocked(sh, key, s.now())
	if e == nil {
		return false
	}
	if ttl <= 0 {
		s.removeLocked(sh, e)
		return true
	}
	e.expiresAt = s.deadline(ttl)
	return true
}

// TTL returns the time left; 0 means the key never expires.
func (s *Store) TTL(key string) (left time.Duration, found bool) {
	sh := s.shardFor(key)
	now := s.now()
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e := s.liveLocked(sh, key, now)
	if e == nil {
		return 0, false
	}
	if e.expiresAt == 0 {
		return 0, true
	}
	return time.Duration(e.expiresAt - now), true
}

// Flush removes everything and cancels all loads in progress.
func (s *Store) Flush() {
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		var freed int64
		for _, e := range sh.order {
			freed += e.cost()
		}
		s.used.Add(-freed)
		sh.items = make(map[string]*entry)
		sh.order = nil
		sh.cursor = 0
		for key := range sh.leases {
			endLease(sh, key, nil, false)
		}
		sh.mu.Unlock()
	}
}

// LeaseResult is the outcome of GetLease.
type LeaseResult uint8

const (
	LeaseHit     LeaseResult = iota // value is set
	LeaseGranted                    // the caller must load, then SetLease or FreeLease
	LeaseTimeout                    // somebody else is still loading
)

// GetLease returns the value, or the right to load it. While another caller is
// loading, it waits up to wait.
func (s *Store) GetLease(key string, owner uint64, wait time.Duration) (LeaseResult, []byte, uint64) {
	sh := s.shardFor(key)
	deadline := s.now() + int64(wait)
	for {
		now := s.now()
		sh.mu.Lock()
		if e := s.liveLocked(sh, key, now); e != nil {
			s.touch(e, now)
			v := e.value
			sh.mu.Unlock()
			s.hits.Add(1)
			return LeaseHit, v, 0
		}
		l := sh.leases[key]
		if l != nil && now >= l.expiresAt {
			endLease(sh, key, nil, false)
			l = nil
		}
		if l == nil {
			l = &lease{
				token:     s.token.Add(1),
				owner:     owner,
				expiresAt: now + int64(s.cfg.LeaseTTL),
				done:      make(chan struct{}),
			}
			sh.leases[key] = l
			sh.mu.Unlock()
			s.misses.Add(1)
			return LeaseGranted, nil, l.token
		}
		sh.mu.Unlock()

		if now >= deadline {
			if wait > 0 {
				s.leaseTimeouts.Add(1)
			}
			return LeaseTimeout, nil, 0
		}
		timer := time.NewTimer(time.Duration(min(deadline, l.expiresAt) - now))
		select {
		case <-l.done:
			timer.Stop()
			if l.hasValue {
				s.coalesced.Add(1)
				return LeaseHit, l.value, 0
			}
		case <-timer.C:
		}
	}
}

// SetResult is the outcome of SetLease.
type SetResult uint8

const (
	SetStored  SetResult = iota
	SetStale             // the key was deleted or changed while loading
	SetSkipped           // the value is too big to cache
)

// SetLease stores a loaded value if the lease is still valid. Up to 10% is taken
// off the ttl at random, so keys loaded together do not expire together.
func (s *Store) SetLease(key string, token uint64, value []byte, ttl time.Duration) SetResult {
	sh := s.shardFor(key)
	tooBig := s.tooBig(key, value)
	size := cost(len(key), len(value))

	if !tooBig {
		// Check before reserving, so a stale write does not evict anything.
		sh.mu.Lock()
		ok := holds(sh, key, token)
		sh.mu.Unlock()
		if !ok {
			s.staleSets.Add(1)
			return SetStale
		}
		s.reserve(size)
	}

	sh.mu.Lock()
	defer sh.mu.Unlock()
	if !holds(sh, key, token) {
		if !tooBig {
			s.used.Add(-size)
		}
		s.staleSets.Add(1)
		return SetStale
	}
	if tooBig {
		endLease(sh, key, value, true) // waiting callers still get the value
		s.skipped.Add(1)
		return SetSkipped
	}
	if ttl > 0 {
		ttl -= time.Duration(rand.Int64N(int64(ttl)/10 + 1))
	}
	s.putLocked(sh, key, value, s.deadline(ttl))
	endLease(sh, key, value, true)
	s.sets.Add(1)
	return SetStored
}

// FreeLease gives up a lease, so the next waiting caller can load the key.
func (s *Store) FreeLease(key string, token uint64) bool {
	sh := s.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if !holds(sh, key, token) {
		return false
	}
	endLease(sh, key, nil, false)
	return true
}

// ReleaseOwner frees every lease taken by a connection that went away.
func (s *Store) ReleaseOwner(owner uint64) {
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		for key, l := range sh.leases {
			if l.owner == owner {
				endLease(sh, key, nil, false)
			}
		}
		sh.mu.Unlock()
	}
}

func holds(sh *shard, key string, token uint64) bool {
	l := sh.leases[key]
	return l != nil && l.token == token
}

// endLease must be called with the shard locked.
func endLease(sh *shard, key string, value []byte, hasValue bool) {
	l := sh.leases[key]
	if l == nil {
		return
	}
	delete(sh.leases, key)
	l.value, l.hasValue = value, hasValue
	close(l.done)
}

func (s *Store) tooBig(key string, value []byte) bool {
	return int64(len(value)) > s.cfg.MaxItemSize || cost(len(key), len(value)) > s.cfg.MaxMemory
}

func (s *Store) deadline(ttl time.Duration) int64 {
	if ttl <= 0 {
		return 0
	}
	now := s.now()
	if int64(ttl) > math.MaxInt64-now {
		return 0
	}
	return now + int64(ttl)
}

// liveLocked returns the entry, removing it first if it has expired.
func (s *Store) liveLocked(sh *shard, key string, now int64) *entry {
	e := sh.items[key]
	if e != nil && e.expired(now) {
		s.removeLocked(sh, e)
		s.expirations.Add(1)
		return nil
	}
	return e
}

// putLocked writes an entry whose cost is already counted in used.
func (s *Store) putLocked(sh *shard, key string, value []byte, expiresAt int64) {
	now := s.now()
	if e := s.liveLocked(sh, key, now); e != nil {
		s.used.Add(-e.cost())
		e.value, e.expiresAt = value, expiresAt
		s.touch(e, now)
		return
	}
	e := &entry{
		key: key, value: value, expiresAt: expiresAt,
		lastAccess: now, decayAt: now, freq: lfuStart, idx: len(sh.order),
	}
	sh.items[key] = e
	sh.order = append(sh.order, e)
}

func (s *Store) removeLocked(sh *shard, e *entry) {
	if e == nil {
		return
	}
	last := len(sh.order) - 1
	moved := sh.order[last]
	sh.order[e.idx] = moved
	moved.idx = e.idx
	sh.order[last] = nil
	sh.order = sh.order[:last]
	delete(sh.items, e.key)
	s.used.Add(-e.cost())
}

// reserve counts size against the limit and evicts until everything fits.
func (s *Store) reserve(size int64) {
	s.used.Add(size)
	for s.used.Load() > s.cfg.MaxMemory {
		if !s.evictOne() {
			return // nothing left to remove; the rest is other writes in flight
		}
	}
}

// evictOne samples a few random keys and removes an expired one if it sees one,
// otherwise the least valuable. It returns false if the store is empty.
func (s *Store) evictOne() bool {
	now := s.now()
	var (
		best       *entry
		bestShard  *shard
		bestFreq   uint8
		bestAccess int64
	)
	for range evictionSamples {
		first := rand.IntN(shardCount)
		found := false
		for j := 0; j < shardCount && !found; j++ {
			sh := &s.shards[(first+j)&(shardCount-1)]
			sh.mu.Lock()
			if len(sh.order) == 0 {
				sh.mu.Unlock()
				continue
			}
			found = true
			e := sh.order[rand.IntN(len(sh.order))]
			if e.expired(now) {
				s.removeLocked(sh, e)
				sh.mu.Unlock()
				s.expirations.Add(1)
				return true
			}
			freq := uint8(0)
			if s.cfg.Policy == LFU {
				decay(e, now)
				freq = e.freq
			}
			access := e.lastAccess
			sh.mu.Unlock()
			if best == nil || freq < bestFreq || (freq == bestFreq && access < bestAccess) {
				best, bestShard, bestFreq, bestAccess = e, sh, freq, access
			}
		}
		if !found {
			break
		}
	}
	if best == nil {
		return false
	}
	bestShard.mu.Lock()
	if bestShard.items[best.key] == best {
		s.removeLocked(bestShard, best)
		s.evictions.Add(1)
	}
	bestShard.mu.Unlock()
	return true
}

func (s *Store) touch(e *entry, now int64) {
	e.lastAccess = now
	if s.cfg.Policy != LFU {
		return
	}
	decay(e, now)
	if e.freq == math.MaxUint8 {
		return
	}
	// The busier a key already is, the less likely a read is to raise its count.
	// That fits a huge range of read rates in one byte.
	above := 0
	if e.freq > lfuStart {
		above = int(e.freq) - lfuStart
	}
	if above == 0 || rand.Float64() < 1/float64(above*lfuLogFactor+1) {
		e.freq++
	}
}

// decay lowers the count by one per minute, so old favourites can leave.
func decay(e *entry, now int64) {
	periods := (now - e.decayAt) / lfuDecay
	if periods <= 0 {
		return
	}
	e.decayAt += periods * lfuDecay
	if periods >= int64(e.freq) {
		e.freq = 0
	} else {
		e.freq -= uint8(periods)
	}
}

// Sweep removes expired keys that nobody reads, until stop is closed.
func (s *Store) Sweep(stop <-chan struct{}) {
	ticker := time.NewTicker(sweepInterval)
	defer ticker.Stop()
	nextLeaseSweep := s.now() + int64(leaseSweep)
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
		}
		now := s.now()
		sweepLeases := now >= nextLeaseSweep
		if sweepLeases {
			nextLeaseSweep = now + int64(leaseSweep)
		}
		for i := range s.shards {
			s.sweepShard(&s.shards[i], now, sweepLeases)
		}
	}
}

func (s *Store) sweepShard(sh *shard, now int64, leases bool) {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	for n := min(sweepPerShard, len(sh.order)); n > 0 && len(sh.order) > 0; n-- {
		if sh.cursor >= len(sh.order) {
			sh.cursor = 0
		}
		if e := sh.order[sh.cursor]; e.expired(now) {
			s.removeLocked(sh, e) // moves another entry here, so stay put
			s.expirations.Add(1)
		} else {
			sh.cursor++
		}
	}
	if leases {
		for key, l := range sh.leases {
			if now >= l.expiresAt {
				endLease(sh, key, nil, false)
			}
		}
	}
}

// Stat is one named number.
type Stat struct {
	Name  string
	Value int64
}

// Stats returns the counters in a fixed order.
func (s *Store) Stats() []Stat {
	var keys, leases int64
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		keys += int64(len(sh.order))
		leases += int64(len(sh.leases))
		sh.mu.Unlock()
	}
	return []Stat{
		{"keys", keys},
		{"used_bytes", s.used.Load()},
		{"max_bytes", s.cfg.MaxMemory},
		{"hits", s.hits.Load()},
		{"misses", s.misses.Load()},
		{"coalesced_loads", s.coalesced.Load()},
		{"sets", s.sets.Load()},
		{"deletes", s.deletes.Load()},
		{"evictions", s.evictions.Load()},
		{"expirations", s.expirations.Load()},
		{"skipped_too_big", s.skipped.Load()},
		{"stale_sets_rejected", s.staleSets.Load()},
		{"lease_timeouts", s.leaseTimeouts.Load()},
		{"active_leases", leases},
	}
}
