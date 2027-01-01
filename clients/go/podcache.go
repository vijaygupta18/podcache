// Package podcache is a cache shared by every process in a pod. Open starts the
// podcached daemon if it is not running yet.
//
//	cache, err := podcache.Open(podcache.Options{MaxMemory: "256mb"})
//	user, err := podcache.GetOrLoad(ctx, cache, "user:42", time.Minute, loadUser)
//	err = cache.Delete(ctx, "user:42") // after a database write
package podcache

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/vijaygupta18/podcache/internal/resp"
)

const (
	protocolVersion = "1"
	maxIdleConns    = 8
	maxWaiters      = 64
	respawnEvery    = time.Second
	maxReply        = 1 << 30
)

// NoExpiry as a ttl keeps a key until it is deleted or evicted. A ttl of 0 means
// Options.DefaultTTL.
const NoExpiry time.Duration = -1

var (
	// ErrConfigMismatch means the running daemon was started with other options.
	ErrConfigMismatch = errors.New("podcache: config mismatch")
	// ErrUnavailable means the daemon could not be reached.
	ErrUnavailable = errors.New("podcache: cache unavailable")
	// ErrClosed means Close was called.
	ErrClosed = errors.New("podcache: closed")
)

// Options configures Open. Every process in the pod must use the same MaxMemory,
// Eviction, MaxItemSize and BusURL.
type Options struct {
	MaxMemory   string // required, such as "256mb"
	Eviction    string // "lfu" (default) or "lru"
	MaxItemSize string // default "1mb"
	BusURL      string // such as redis://host:6379?channel=orders; empty for one pod

	DefaultTTL time.Duration // used when a ttl is 0; 0 means no expiry
	SocketPath string        // default $PODCACHE_SOCKET or /tmp/podcache/cache.sock
	DaemonPath string        // default $PODCACHE_DAEMON or podcached on PATH

	OpTimeout        time.Duration // default 200ms
	LoadWait         time.Duration // wait for another caller's load, default 5s
	StartTimeout     time.Duration // default 5s
	MaxConnections   int           // default 32
	MaxFallbackLoads int           // loads at once without the cache, default 16
}

// Cache is safe for concurrent use.
type Cache struct {
	opt     Options
	ops     chan struct{}
	waiters chan struct{}
	loads   chan struct{}

	mu        sync.Mutex
	idle      []*conn
	closed    bool
	lastSpawn time.Time
}

type conn struct {
	nc     net.Conn
	r      *resp.Reader
	w      *resp.Writer
	reused bool
}

// Open connects to the pod's cache, starting it if needed.
func Open(opt Options) (*Cache, error) {
	if opt.MaxMemory == "" {
		return nil, errors.New("podcache: MaxMemory is required, such as \"256mb\"")
	}
	setDefault(&opt.Eviction, "lfu")
	setDefault(&opt.MaxItemSize, "1mb")
	setDefault(&opt.SocketPath, os.Getenv("PODCACHE_SOCKET"))
	setDefault(&opt.SocketPath, "/tmp/podcache/cache.sock")
	setDefault(&opt.DaemonPath, os.Getenv("PODCACHE_DAEMON"))
	setDefault(&opt.DaemonPath, "podcached")
	setDefault(&opt.OpTimeout, 200*time.Millisecond)
	setDefault(&opt.LoadWait, 5*time.Second)
	setDefault(&opt.StartTimeout, 5*time.Second)
	setDefault(&opt.MaxConnections, 32)
	setDefault(&opt.MaxFallbackLoads, 16)
	path, err := filepath.Abs(opt.SocketPath)
	if err != nil {
		return nil, err
	}
	opt.SocketPath = path

	c := &Cache{
		opt:     opt,
		ops:     make(chan struct{}, opt.MaxConnections),
		waiters: make(chan struct{}, maxWaiters),
		loads:   make(chan struct{}, opt.MaxFallbackLoads),
	}
	cn, err := c.connectOrStart(context.Background())
	if err != nil {
		return nil, err
	}
	c.put(cn)
	return c, nil
}

func setDefault[T comparable](field *T, value T) {
	var zero T
	if *field == zero {
		*field = value
	}
}

// Close closes the connections. The daemon keeps running for other processes.
func (c *Cache) Close() error {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	c.dropIdle()
	return nil
}

// GetOrLoad returns the cached value or loads it. Across the whole pod only one
// caller loads a key at a time. It returns an error only if load or JSON does;
// if the cache is down, it calls load directly.
func GetOrLoad[T any](ctx context.Context, c *Cache, key string, ttl time.Duration,
	load func(context.Context) (T, error)) (T, error) {
	var out T
	raw, err := c.GetOrLoadBytes(ctx, key, ttl, func(ctx context.Context) ([]byte, error) {
		v, err := load(ctx)
		if err != nil {
			return nil, err
		}
		return json.Marshal(v)
	})
	if err != nil {
		return out, err
	}
	err = json.Unmarshal(raw, &out)
	return out, err
}

// Get reads a JSON value. found is false on a miss or if the cache is down.
func Get[T any](ctx context.Context, c *Cache, key string) (value T, found bool, err error) {
	raw, ok := c.GetBytes(ctx, key)
	if !ok {
		return value, false, nil
	}
	if err := json.Unmarshal(raw, &value); err != nil {
		return value, false, err
	}
	return value, true, nil
}

// Set stores a value as JSON. See SetBytes.
func Set[T any](ctx context.Context, c *Cache, key string, value T, ttl time.Duration) (bool, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return false, err
	}
	return c.SetBytes(ctx, key, raw, ttl), nil
}

// GetOrLoadBytes is GetOrLoad without JSON.
func (c *Cache) GetOrLoadBytes(ctx context.Context, key string, ttl time.Duration,
	load func(context.Context) ([]byte, error)) ([]byte, error) {
	kind, payload := c.lease(ctx, key)
	switch kind {
	case "HIT":
		return payload, nil
	case "LEASE":
		stored := false
		defer func() {
			if !stored { // load failed or panicked, let another caller try
				_, _ = c.do(context.WithoutCancel(ctx), true, "FREELEASE", key, string(payload))
			}
		}()
		value, err := load(ctx)
		if err != nil {
			return nil, err
		}
		args := append([]string{"SETLEASE", key, string(payload), string(value)}, c.ttlArgs(ttl)...)
		_, _ = c.do(context.WithoutCancel(ctx), true, args...)
		stored = true
		return value, nil
	}
	// No cache or the other load is too slow. Limit how many of these run at
	// once to protect the source.
	select {
	case c.loads <- struct{}{}:
		defer func() { <-c.loads }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return load(ctx)
}

// lease returns HIT with a value, LEASE with a token, or "" to load directly.
func (c *Cache) lease(ctx context.Context, key string) (string, []byte) {
	kind, payload := parseLease(c.do(ctx, true, "GETLEASE", key, "0"))
	if kind != "TIMEOUT" {
		return kind, payload
	}
	// Somebody is loading it. Waiting uses its own slots, so that waiting callers
	// can never block the one that has to store the value.
	select {
	case c.waiters <- struct{}{}:
		defer func() { <-c.waiters }()
	default:
		return "", nil
	}
	wait := strconv.FormatInt(c.opt.LoadWait.Milliseconds(), 10)
	kind, payload = parseLease(c.roundTrip(ctx, c.opt.LoadWait+c.opt.OpTimeout, true, "GETLEASE", key, wait))
	if kind == "TIMEOUT" {
		return "", nil
	}
	return kind, payload
}

func parseLease(reply any, err error) (string, []byte) {
	parts, _ := reply.([]any)
	if err != nil || len(parts) == 0 {
		return "", nil
	}
	kind, _ := parts[0].([]byte)
	if len(parts) < 2 {
		return string(kind), nil
	}
	payload, _ := parts[1].([]byte)
	return string(kind), payload
}

// GetBytes returns false on a miss or if the cache is down.
func (c *Cache) GetBytes(ctx context.Context, key string) ([]byte, bool) {
	reply, err := c.do(ctx, true, "GET", key)
	value, ok := reply.([]byte)
	return value, err == nil && ok
}

// GetManyBytes returns the keys that were found.
func (c *Cache) GetManyBytes(ctx context.Context, keys ...string) map[string][]byte {
	out := make(map[string][]byte, len(keys))
	if len(keys) == 0 {
		return out
	}
	reply, err := c.do(ctx, true, append([]string{"MGET"}, keys...)...)
	values, _ := reply.([]any)
	if err != nil || len(values) != len(keys) {
		return out
	}
	for i, v := range values {
		if b, ok := v.([]byte); ok {
			out[keys[i]] = b
		}
	}
	return out
}

// SetBytes stores a value in this pod only; after a database write use Delete.
// It returns false if the value was not cached.
func (c *Cache) SetBytes(ctx context.Context, key string, value []byte, ttl time.Duration) bool {
	args := append([]string{"SET", key, string(value)}, c.ttlArgs(ttl)...)
	reply, err := c.do(ctx, true, args...)
	return err == nil && reply == "OK"
}

// Delete removes keys here and in the other pods. Unlike reads it reports
// failures, because a lost delete leaves old data behind.
func (c *Cache) Delete(ctx context.Context, keys ...string) error {
	if len(keys) == 0 {
		return nil
	}
	args := append([]string{"DEL"}, keys...)
	_, err := c.do(ctx, true, args...)
	if err == nil || !retryable(err) {
		return err
	}
	// Bring the daemon back: it also has to tell the other pods.
	cn, startErr := c.connectOrStart(ctx)
	if startErr != nil {
		return startErr
	}
	c.put(cn)
	_, err = c.do(ctx, true, args...)
	return err
}

// Incr adds n to a counter in this pod. ttl applies when the key is created.
func (c *Cache) Incr(ctx context.Context, key string, n int64, ttl time.Duration) (int64, error) {
	args := append([]string{"INCRBY", key, strconv.FormatInt(n, 10)}, c.ttlArgs(ttl)...)
	// Not retried: the first attempt may have been counted.
	reply, err := c.do(ctx, false, args...)
	if err != nil {
		return 0, err
	}
	v, ok := reply.(int64)
	if !ok {
		return 0, fmt.Errorf("%w: unexpected reply", ErrUnavailable)
	}
	return v, nil
}

// Expire changes the time left. It returns false if the key does not exist.
func (c *Cache) Expire(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	reply, err := c.do(ctx, true, "PEXPIRE", key, millis(ttl))
	return reply == int64(1), err
}

// TTL returns the time left, or NoExpiry. found is false if there is no such key.
func (c *Cache) TTL(ctx context.Context, key string) (left time.Duration, found bool, err error) {
	reply, err := c.do(ctx, true, "PTTL", key)
	if err != nil {
		return 0, false, err
	}
	switch ms, _ := reply.(int64); ms {
	case -2:
		return 0, false, nil
	case -1:
		return NoExpiry, true, nil
	default:
		return time.Duration(ms) * time.Millisecond, true, nil
	}
}

// Flush empties this pod's cache.
func (c *Cache) Flush(ctx context.Context) error {
	_, err := c.do(ctx, true, "FLUSH")
	return err
}

// Stats returns the daemon's counters.
func (c *Cache) Stats(ctx context.Context) (map[string]int64, error) {
	reply, err := c.do(ctx, true, "STATS")
	if err != nil {
		return nil, err
	}
	text, _ := reply.([]byte)
	out := make(map[string]int64)
	for _, line := range strings.Split(string(text), "\r\n") {
		if name, value, ok := strings.Cut(line, ":"); ok {
			if n, err := strconv.ParseInt(value, 10, 64); err == nil {
				out[name] = n
			}
		}
	}
	return out, nil
}

func (c *Cache) ttlArgs(ttl time.Duration) []string {
	if ttl == 0 {
		ttl = c.opt.DefaultTTL
	}
	if ttl <= 0 {
		return nil
	}
	return []string{"PX", millis(ttl)}
}

func millis(d time.Duration) string {
	if d > 0 && d < time.Millisecond {
		d = time.Millisecond
	}
	return strconv.FormatInt(d.Milliseconds(), 10)
}

// retryable is false for answers from the daemon and for the caller giving up.
func retryable(err error) bool {
	var reply resp.Error
	return !errors.As(err, &reply) && !errors.Is(err, context.Canceled) &&
		!errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, ErrClosed) &&
		!errors.Is(err, ErrConfigMismatch)
}

// do runs a command within OpTimeout, using one of the normal slots.
func (c *Cache) do(ctx context.Context, retry bool, args ...string) (any, error) {
	timer := time.NewTimer(c.opt.OpTimeout)
	defer timer.Stop()
	select {
	case c.ops <- struct{}{}:
		defer func() { <-c.ops }()
	case <-timer.C:
		return nil, fmt.Errorf("%w: all connections are busy", ErrUnavailable)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return c.roundTrip(ctx, c.opt.OpTimeout, retry, args...)
}

func (c *Cache) roundTrip(ctx context.Context, timeout time.Duration, retry bool, args ...string) (any, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		cn, err := c.get()
		if err != nil {
			return nil, err
		}
		reply, err := cn.call(ctx, timeout, args)
		var replyErr resp.Error
		if err == nil || errors.As(err, &replyErr) {
			c.put(cn)
			return reply, err
		}
		_ = cn.nc.Close()
		// A reused connection may belong to a daemon that is gone. Then the other
		// idle ones do too, so drop them and try once on a new one.
		var ne net.Error
		if timedOut := errors.As(err, &ne) && ne.Timeout(); timedOut || !cn.reused {
			return nil, fmt.Errorf("%w: %v", ErrUnavailable, err)
		}
		c.dropIdle()
		if !retry {
			return nil, fmt.Errorf("%w: %v", ErrUnavailable, err)
		}
	}
}

func (cn *conn) call(ctx context.Context, timeout time.Duration, args []string) (any, error) {
	deadline := time.Now().Add(timeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	if err := cn.nc.SetDeadline(deadline); err != nil {
		return nil, err
	}
	raw := make([][]byte, len(args))
	for i, a := range args {
		raw[i] = []byte(a)
	}
	cn.w.Command(raw...)
	if err := cn.w.Flush(); err != nil {
		return nil, err
	}
	return cn.r.ReadReply()
}

// get returns an idle connection or opens one. If the daemon is gone it starts a
// new one but does not wait for it.
func (c *Cache) get() (*conn, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, ErrClosed
	}
	if n := len(c.idle); n > 0 {
		cn := c.idle[n-1]
		c.idle = c.idle[:n-1]
		c.mu.Unlock()
		cn.reused = true
		return cn, nil
	}
	c.mu.Unlock()

	cn, err := c.connect()
	if err != nil && !errors.Is(err, ErrConfigMismatch) {
		_ = c.spawn()
	}
	return cn, err
}

func (c *Cache) put(cn *conn) {
	c.mu.Lock()
	if !c.closed && len(c.idle) < maxIdleConns {
		c.idle = append(c.idle, cn)
		cn = nil
	}
	c.mu.Unlock()
	if cn != nil {
		_ = cn.nc.Close()
	}
}

func (c *Cache) dropIdle() {
	c.mu.Lock()
	idle := c.idle
	c.idle = nil
	c.mu.Unlock()
	for _, cn := range idle {
		_ = cn.nc.Close()
	}
}

func (c *Cache) connect() (*conn, error) {
	nc, err := net.DialTimeout("unix", c.opt.SocketPath, c.opt.OpTimeout)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	cn := &conn{nc: nc, r: resp.NewReader(nc, maxReply), w: resp.NewWriter(nc)}
	o := c.opt
	_, err = cn.call(context.Background(), max(o.OpTimeout, time.Second),
		[]string{"OPEN", protocolVersion, o.MaxMemory, o.Eviction, o.MaxItemSize, o.BusURL})
	if err == nil {
		return cn, nil
	}
	_ = nc.Close()
	var reply resp.Error
	if errors.As(err, &reply) {
		return nil, fmt.Errorf("%w: %s", ErrConfigMismatch, string(reply))
	}
	return nil, fmt.Errorf("%w: %v", ErrUnavailable, err)
}

// connectOrStart waits for the daemon, starting it as needed.
func (c *Cache) connectOrStart(ctx context.Context) (*conn, error) {
	deadline := time.Now().Add(c.opt.StartTimeout)
	for {
		cn, err := c.connect()
		if err == nil || errors.Is(err, ErrConfigMismatch) {
			return cn, err
		}
		if spawnErr := c.spawn(); spawnErr != nil {
			return nil, spawnErr
		}
		if time.Now().After(deadline) {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// spawn starts a daemon at most once per second. Extra ones exit by themselves.
func (c *Cache) spawn() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return ErrClosed
	}
	if time.Since(c.lastSpawn) < respawnEvery {
		return nil
	}
	c.lastSpawn = time.Now()
	cmd := exec.Command(c.opt.DaemonPath,
		"--socket", c.opt.SocketPath,
		"--max-memory", c.opt.MaxMemory,
		"--eviction", c.opt.Eviction,
		"--max-item-size", c.opt.MaxItemSize)
	cmd.Env = append(os.Environ(), "PODCACHE_BUS_URL="+c.opt.BusURL)
	cmd.Stderr = os.Stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("%w: cannot start %s: %v", ErrUnavailable, c.opt.DaemonPath, err)
	}
	go func() { _ = cmd.Wait() }()
	return nil
}

var _ io.Closer = (*Cache)(nil)
