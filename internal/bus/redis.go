package bus

import (
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/vijaygupta18/podcache/internal/resp"
)

const (
	defaultChannel = "podcache"
	dialTimeout    = 3 * time.Second
	ioTimeout      = 3 * time.Second
	pingEvery      = 10 * time.Second
	readTimeout    = 30 * time.Second
	maxBackoff     = 5 * time.Second
	batchSize      = 500
	maxPending     = 100_000
	maxMessage     = 64 << 20
)

// message is what goes over the channel. Keys are []byte so that JSON carries
// them as base64 and any key survives the trip.
type message struct {
	Origin string   `json:"o"`
	Keys   [][]byte `json:"k,omitempty"`
	Flush  bool     `json:"f,omitempty"`
}

// redisBus uses Redis pub/sub. Deletes that cannot be sent are kept and retried.
// If too many pile up, they are replaced by one "flush everything" message.
type redisBus struct {
	url     *url.URL
	channel string
	origin  string
	handler Handler

	mu       sync.Mutex
	pending  map[string]struct{}
	flushAll bool

	wake      chan struct{}
	stop      chan struct{}
	stopOnce  sync.Once
	connected atomic.Bool
}

func openRedis(u *url.URL, h Handler) (Bus, error) {
	if u.Hostname() == "" {
		return nil, fmt.Errorf("the bus URL has no host")
	}
	id := make([]byte, 16)
	if _, err := rand.Read(id); err != nil {
		return nil, err
	}
	b := &redisBus{
		url:     u,
		channel: u.Query().Get("channel"),
		origin:  hex.EncodeToString(id),
		handler: h,
		pending: make(map[string]struct{}),
		wake:    make(chan struct{}, 1),
		stop:    make(chan struct{}),
	}
	if b.channel == "" {
		b.channel = defaultChannel
	}
	go b.publishLoop()
	go b.subscribeLoop()
	return b, nil
}

func (b *redisBus) Publish(keys []string) {
	b.mu.Lock()
	b.addLocked(keys)
	b.mu.Unlock()
	select {
	case b.wake <- struct{}{}:
	default:
	}
}

func (b *redisBus) addLocked(keys []string) {
	if b.flushAll {
		return
	}
	for _, k := range keys {
		b.pending[k] = struct{}{}
	}
	if len(b.pending) > maxPending {
		b.flushAll = true
		clear(b.pending)
	}
}

func (b *redisBus) Connected() bool { return b.connected.Load() }

func (b *redisBus) Pending() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.pending)
}

func (b *redisBus) Close() { b.stopOnce.Do(func() { close(b.stop) }) }

// take removes the next batch from the queue.
func (b *redisBus) take() (keys []string, flush bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.flushAll {
		b.flushAll = false
		return nil, true
	}
	for k := range b.pending {
		keys = append(keys, k)
		delete(b.pending, k)
		if len(keys) == batchSize {
			break
		}
	}
	return keys, false
}

// putBack returns a batch that could not be sent.
func (b *redisBus) putBack(keys []string, flush bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if flush {
		b.flushAll = true
		clear(b.pending)
		return
	}
	b.addLocked(keys)
}

func (b *redisBus) publishLoop() {
	var c *redisConn
	defer func() {
		if c != nil {
			c.close()
		}
	}()
	backoff := newBackoff()
	for {
		keys, flush := b.take()
		if len(keys) == 0 && !flush {
			select {
			case <-b.stop:
				return
			case <-b.wake:
			}
			continue
		}
		err := func() error {
			if c == nil {
				var err error
				if c, err = b.dial(); err != nil {
					return err
				}
			}
			m := message{Origin: b.origin, Flush: flush}
			for _, k := range keys {
				m.Keys = append(m.Keys, []byte(k))
			}
			body, err := json.Marshal(m)
			if err != nil {
				return err
			}
			_, err = c.call([]byte("PUBLISH"), []byte(b.channel), body)
			return err
		}()
		if err == nil {
			backoff.reset()
			continue
		}
		log.Printf("bus: publish failed, will retry: %v", err)
		if c != nil {
			c.close()
			c = nil
		}
		b.putBack(keys, flush)
		if !backoff.sleep(b.stop) {
			return
		}
	}
}

func (b *redisBus) subscribeLoop() {
	backoff := newBackoff()
	for {
		err := b.subscribe(backoff)
		b.connected.Store(false)
		select {
		case <-b.stop:
			return
		default:
		}
		log.Printf("bus: disconnected, will reconnect: %v", err)
		if !backoff.sleep(b.stop) {
			return
		}
	}
}

func (b *redisBus) subscribe(backoff *backoff) error {
	c, err := b.dial()
	if err != nil {
		return err
	}
	done := make(chan struct{})
	defer close(done)
	defer c.close()

	if _, err := c.call([]byte("SUBSCRIBE"), []byte(b.channel)); err != nil {
		return err
	}
	// Anything cached before this point may have missed a delete.
	b.handler.Flush()
	b.connected.Store(true)
	backoff.reset()
	log.Printf("bus: connected to %s, channel %q", b.url.Host, b.channel)

	// From here this goroutine only reads and the one below only writes. Pings
	// make sure a dead connection is noticed.
	go func() {
		t := time.NewTicker(pingEvery)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-b.stop:
				c.close()
				return
			case <-t.C:
				_ = c.nc.SetWriteDeadline(time.Now().Add(ioTimeout))
				c.w.Command([]byte("PING"))
				if c.w.Flush() != nil {
					c.close()
					return
				}
			}
		}
	}()

	for {
		if err := c.nc.SetReadDeadline(time.Now().Add(readTimeout)); err != nil {
			return err
		}
		reply, err := c.r.ReadReply()
		if err != nil {
			return err
		}
		parts, ok := reply.([]any)
		if !ok || len(parts) != 3 {
			continue // a ping answer
		}
		kind, _ := parts[0].([]byte)
		body, _ := parts[2].([]byte)
		if string(kind) == "message" {
			b.apply(body)
		}
	}
}

func (b *redisBus) apply(body []byte) {
	var m message
	if err := json.Unmarshal(body, &m); err != nil {
		// It may have been a delete we cannot read, so assume the worst.
		log.Printf("bus: unreadable message, flushing: %v", err)
		b.handler.Flush()
		return
	}
	if m.Origin == b.origin {
		return
	}
	if m.Flush {
		b.handler.Flush()
		return
	}
	keys := make([]string, len(m.Keys))
	for i, k := range m.Keys {
		keys[i] = string(k)
	}
	b.handler.Invalidate(keys)
}

type redisConn struct {
	nc net.Conn
	r  *resp.Reader
	w  *resp.Writer
}

func (b *redisBus) dial() (*redisConn, error) {
	port := b.url.Port()
	if port == "" {
		port = "6379"
	}
	addr := net.JoinHostPort(b.url.Hostname(), port)
	d := &net.Dialer{Timeout: dialTimeout}
	var (
		nc  net.Conn
		err error
	)
	if b.url.Scheme == "rediss" {
		nc, err = tls.DialWithDialer(d, "tcp", addr, &tls.Config{
			ServerName: b.url.Hostname(),
			MinVersion: tls.VersionTLS12,
		})
	} else {
		nc, err = d.Dial("tcp", addr)
	}
	if err != nil {
		return nil, err
	}
	c := &redisConn{nc: nc, r: resp.NewReader(nc, maxMessage), w: resp.NewWriter(nc)}
	if password, ok := b.url.User.Password(); ok {
		args := [][]byte{[]byte("AUTH")}
		if user := b.url.User.Username(); user != "" {
			args = append(args, []byte(user))
		}
		if _, err := c.call(append(args, []byte(password))...); err != nil {
			c.close()
			return nil, fmt.Errorf("bus login failed: %w", err)
		}
	}
	return c, nil
}

func (c *redisConn) call(args ...[]byte) (any, error) {
	if err := c.nc.SetDeadline(time.Now().Add(ioTimeout)); err != nil {
		return nil, err
	}
	c.w.Command(args...)
	if err := c.w.Flush(); err != nil {
		return nil, err
	}
	return c.r.ReadReply()
}

func (c *redisConn) close() { _ = c.nc.Close() }

type backoff struct{ next time.Duration }

func newBackoff() *backoff {
	b := &backoff{}
	b.reset()
	return b
}

func (b *backoff) reset() { b.next = 100 * time.Millisecond }

// sleep waits and returns false if stop was closed.
func (b *backoff) sleep(stop <-chan struct{}) bool {
	t := time.NewTimer(b.next)
	defer t.Stop()
	b.next = min(b.next*2, maxBackoff)
	select {
	case <-stop:
		return false
	case <-t.C:
		return true
	}
}
