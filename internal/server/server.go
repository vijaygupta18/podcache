// Package server answers podcache commands on a Unix socket.
package server

import (
	"errors"
	"fmt"
	"log"
	"math"
	"net"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/vijaygupta18/podcache/internal/bus"
	"github.com/vijaygupta18/podcache/internal/config"
	"github.com/vijaygupta18/podcache/internal/resp"
	"github.com/vijaygupta18/podcache/internal/store"
)

const (
	maxKeySize   = 64 << 10
	maxLeaseWait = time.Minute
)

// Server connects the protocol to the store and the bus.
type Server struct {
	cfg   config.Shared
	store *store.Store
	bus   bus.Bus

	started   time.Time
	nextConn  atomic.Uint64
	active    atomic.Int64
	idleSince atomic.Int64
}

// New returns a Server.
func New(cfg config.Shared, st *store.Store, b bus.Bus) *Server {
	s := &Server{cfg: cfg, store: st, bus: b, started: time.Now()}
	s.idleSince.Store(time.Now().UnixNano())
	return s
}

// IdleFor reports how long there have been no connections.
func (s *Server) IdleFor() time.Duration {
	if s.active.Load() > 0 {
		return 0
	}
	return time.Since(time.Unix(0, s.idleSince.Load()))
}

// Serve accepts connections until the listener is closed.
func (s *Server) Serve(ln net.Listener) error {
	for {
		nc, err := ln.Accept()
		if errors.Is(err, net.ErrClosed) {
			return nil
		}
		if err != nil {
			log.Printf("accept failed: %v", err)
			time.Sleep(50 * time.Millisecond)
			continue
		}
		s.active.Add(1)
		go s.serveConn(nc)
	}
}

type conn struct {
	id        uint64
	w         *resp.Writer
	tookLease bool
}

func (s *Server) serveConn(nc net.Conn) {
	c := &conn{id: s.nextConn.Add(1), w: resp.NewWriter(nc)}
	defer func() {
		_ = nc.Close()
		if c.tookLease {
			s.store.ReleaseOwner(c.id)
		}
		s.idleSince.Store(time.Now().UnixNano())
		s.active.Add(-1)
	}()

	// Values somewhat over the limit are still read, so that callers waiting on
	// a lease can share them. Anything bigger is thrown away unread.
	r := resp.NewReader(nc, max(4*s.cfg.MaxItemSize, maxKeySize))
	for {
		cmd, err := r.ReadCommand()
		if err != nil {
			if errors.Is(err, resp.ErrProtocol) {
				c.w.Error("ERR " + err.Error())
				_ = c.w.Flush()
			}
			return
		}
		if len(cmd.Args) == 0 {
			continue
		}
		quit := s.dispatch(c, cmd)
		if quit || r.Buffered() == 0 {
			if c.w.Flush() != nil {
				return
			}
		}
		if quit {
			return
		}
	}
}

// dispatch runs one command and returns true if the connection should close.
func (s *Server) dispatch(c *conn, cmd resp.Command) bool {
	name := strings.ToUpper(string(cmd.Args[0]))
	args := cmd.Args[1:]

	var err error
	switch {
	case cmd.Oversize:
		err = s.oversize(c, name, args)
	case name == "QUIT":
		c.w.Simple("OK")
		return true
	default:
		h, ok := handlers[name]
		switch {
		case !ok:
			err = fmt.Errorf("unknown command '%s'", printable(name))
		case len(args) < h.min || (h.max >= 0 && len(args) > h.max):
			err = fmt.Errorf("wrong number of arguments for '%s'", name)
		default:
			err = h.run(s, c, args)
		}
	}
	if err != nil {
		var coded resp.Error
		if errors.As(err, &coded) {
			c.w.Error(string(coded))
		} else {
			c.w.Error("ERR " + err.Error())
		}
	}
	return false
}

type handler struct {
	min, max int // argument count without the name; max -1 means no limit
	run      func(*Server, *conn, [][]byte) error
}

var handlers = map[string]handler{
	"OPEN":      {5, 5, (*Server).open},
	"PING":      {0, 0, (*Server).ping},
	"GET":       {1, 1, (*Server).get},
	"MGET":      {1, -1, (*Server).mget},
	"SET":       {2, 4, (*Server).set},
	"DEL":       {1, -1, (*Server).del},
	"INCRBY":    {2, 4, (*Server).incrBy},
	"EXPIRE":    {2, 2, expireIn(time.Second)},
	"PEXPIRE":   {2, 2, expireIn(time.Millisecond)},
	"TTL":       {1, 1, ttlIn(time.Second)},
	"PTTL":      {1, 1, ttlIn(time.Millisecond)},
	"GETLEASE":  {2, 2, (*Server).getLease},
	"SETLEASE":  {3, 5, (*Server).setLease},
	"FREELEASE": {2, 2, (*Server).freeLease},
	"STATS":     {0, 0, (*Server).stats},
	"FLUSH":     {0, 0, (*Server).flush},
	// redis-cli asks for this when it starts.
	"COMMAND": {0, -1, func(_ *Server, c *conn, _ [][]byte) error { c.w.Array(0); return nil }},
}

// open checks that a client was configured like the daemon it found.
func (s *Server) open(c *conn, args [][]byte) error {
	if string(args[0]) != strconv.Itoa(config.ProtocolVersion) {
		return mismatch("protocol version", strconv.Itoa(config.ProtocolVersion), string(args[0]))
	}
	maxMemory, err := config.ParseSize(string(args[1]))
	if err != nil {
		return err
	}
	maxItem, err := config.ParseSize(string(args[3]))
	if err != nil {
		return err
	}
	switch eviction := strings.ToLower(string(args[2])); {
	case maxMemory != s.cfg.MaxMemory:
		return mismatch("max memory", fmt.Sprint(s.cfg.MaxMemory), fmt.Sprint(maxMemory))
	case eviction != s.cfg.Eviction:
		return mismatch("eviction", s.cfg.Eviction, eviction)
	case maxItem != s.cfg.MaxItemSize:
		return mismatch("max item size", fmt.Sprint(s.cfg.MaxItemSize), fmt.Sprint(maxItem))
	case string(args[4]) != s.cfg.BusURL:
		// Never print the URLs, they may contain a password.
		return resp.Error("CONFIGMISMATCH the running cache uses a different bus URL")
	}
	c.w.Simple("OK")
	return nil
}

func mismatch(what, running, asked string) error {
	return resp.Error(fmt.Sprintf("CONFIGMISMATCH the running cache has %s %s, this client asked for %s",
		what, running, printable(asked)))
}

func (s *Server) ping(c *conn, _ [][]byte) error {
	c.w.Simple("PONG")
	return nil
}

func (s *Server) get(c *conn, args [][]byte) error {
	key, err := parseKey(args[0])
	if err != nil {
		return err
	}
	s.writeValue(c, key)
	return nil
}

func (s *Server) mget(c *conn, args [][]byte) error {
	keys, err := parseKeys(args)
	if err != nil {
		return err
	}
	c.w.Array(len(keys))
	for _, k := range keys {
		s.writeValue(c, k)
	}
	return nil
}

func (s *Server) writeValue(c *conn, key string) {
	if v, ok := s.store.Get(key); ok {
		c.w.Bulk(v)
	} else {
		c.w.Nil()
	}
}

func (s *Server) set(c *conn, args [][]byte) error {
	key, err := parseKey(args[0])
	if err != nil {
		return err
	}
	ttl, err := parseTTL(args[2:])
	if err != nil {
		return err
	}
	if s.store.Set(key, args[1], ttl) {
		c.w.Simple("OK")
	} else {
		c.w.Simple("SKIPPED")
	}
	return nil
}

func (s *Server) del(c *conn, args [][]byte) error {
	keys, err := parseKeys(args)
	if err != nil {
		return err
	}
	var n int64
	for _, k := range keys {
		if s.store.Delete(k) {
			n++
		}
	}
	// Publish even if we had nothing: other pods may still hold the key.
	s.bus.Publish(keys)
	c.w.Int(n)
	return nil
}

func (s *Server) incrBy(c *conn, args [][]byte) error {
	key, err := parseKey(args[0])
	if err != nil {
		return err
	}
	by, err := strconv.ParseInt(string(args[1]), 10, 64)
	if err != nil {
		return store.ErrNotInteger
	}
	ttl, err := parseTTL(args[2:])
	if err != nil {
		return err
	}
	n, err := s.store.IncrBy(key, by, ttl)
	if err != nil {
		return err
	}
	c.w.Int(n)
	return nil
}

func expireIn(unit time.Duration) func(*Server, *conn, [][]byte) error {
	return func(s *Server, c *conn, args [][]byte) error {
		key, err := parseKey(args[0])
		if err != nil {
			return err
		}
		n, err := strconv.ParseInt(string(args[1]), 10, 64)
		if err != nil || n > math.MaxInt64/int64(unit) {
			return errors.New("invalid expire time")
		}
		c.w.Int(boolInt(s.store.Expire(key, time.Duration(max(n, 0))*unit)))
		return nil
	}
}

func ttlIn(unit time.Duration) func(*Server, *conn, [][]byte) error {
	return func(s *Server, c *conn, args [][]byte) error {
		key, err := parseKey(args[0])
		if err != nil {
			return err
		}
		switch left, found := s.store.TTL(key); {
		case !found:
			c.w.Int(-2)
		case left == 0:
			c.w.Int(-1)
		default:
			c.w.Int(int64((left + unit - 1) / unit)) // round up
		}
		return nil
	}
}

func (s *Server) getLease(c *conn, args [][]byte) error {
	key, err := parseKey(args[0])
	if err != nil {
		return err
	}
	ms, err := strconv.ParseInt(string(args[1]), 10, 64)
	if err != nil || ms < 0 {
		return errors.New("invalid wait time")
	}
	wait := time.Duration(min(ms, maxLeaseWait.Milliseconds())) * time.Millisecond
	if wait > 0 {
		// We may block, so send the answers to earlier commands first.
		if err := c.w.Flush(); err != nil {
			return err
		}
	}
	switch result, value, token := s.store.GetLease(key, c.id, wait); result {
	case store.LeaseHit:
		c.w.Array(2)
		c.w.Bulk([]byte("HIT"))
		c.w.Bulk(value)
	case store.LeaseGranted:
		c.tookLease = true
		c.w.Array(2)
		c.w.Bulk([]byte("LEASE"))
		c.w.Bulk(strconv.AppendUint(nil, token, 10))
	default:
		c.w.Array(1)
		c.w.Bulk([]byte("TIMEOUT"))
	}
	return nil
}

func (s *Server) setLease(c *conn, args [][]byte) error {
	key, token, err := parseLease(args)
	if err != nil {
		return err
	}
	ttl, err := parseTTL(args[3:])
	if err != nil {
		return err
	}
	switch s.store.SetLease(key, token, args[2], ttl) {
	case store.SetStored:
		c.w.Simple("OK")
	case store.SetStale:
		c.w.Simple("STALE")
	default:
		c.w.Simple("SKIPPED")
	}
	return nil
}

func (s *Server) freeLease(c *conn, args [][]byte) error {
	key, token, err := parseLease(args)
	if err != nil {
		return err
	}
	c.w.Int(boolInt(s.store.FreeLease(key, token)))
	return nil
}

func (s *Server) stats(c *conn, _ [][]byte) error {
	var b strings.Builder
	for _, st := range s.store.Stats() {
		fmt.Fprintf(&b, "%s:%d\r\n", st.Name, st.Value)
	}
	fmt.Fprintf(&b, "pid:%d\r\n", os.Getpid())
	fmt.Fprintf(&b, "connections:%d\r\n", s.active.Load())
	fmt.Fprintf(&b, "uptime_seconds:%d\r\n", int64(time.Since(s.started).Seconds()))
	fmt.Fprintf(&b, "bus_connected:%d\r\n", boolInt(s.bus.Connected()))
	fmt.Fprintf(&b, "bus_pending:%d\r\n", s.bus.Pending())
	c.w.Bulk([]byte(b.String()))
	return nil
}

func (s *Server) flush(c *conn, _ [][]byte) error {
	s.store.Flush()
	c.w.Simple("OK")
	return nil
}

// oversize handles commands with an argument too large to read. Writing such a
// value must still remove the old one, which is now out of date.
func (s *Server) oversize(c *conn, name string, args [][]byte) error {
	switch {
	case name == "SET" && len(args) >= 2 && args[0] != nil && args[1] == nil:
		key, err := parseKey(args[0])
		if err != nil {
			return err
		}
		s.store.Drop(key)
		c.w.Simple("SKIPPED")
		return nil
	case name == "SETLEASE" && len(args) >= 3 && args[0] != nil && args[1] != nil && args[2] == nil:
		key, token, err := parseLease(args)
		if err != nil {
			return err
		}
		s.store.FreeLease(key, token)
		c.w.Simple("SKIPPED")
		return nil
	}
	return errors.New("argument too large")
}

func parseKey(b []byte) (string, error) {
	if len(b) == 0 {
		return "", errors.New("key is empty")
	}
	if len(b) > maxKeySize {
		return "", errors.New("key is longer than 64kb")
	}
	return string(b), nil
}

func parseKeys(args [][]byte) ([]string, error) {
	keys := make([]string, len(args))
	for i, a := range args {
		k, err := parseKey(a)
		if err != nil {
			return nil, err
		}
		keys[i] = k
	}
	return keys, nil
}

func parseLease(args [][]byte) (string, uint64, error) {
	key, err := parseKey(args[0])
	if err != nil {
		return "", 0, err
	}
	token, err := strconv.ParseUint(string(args[1]), 10, 64)
	if err != nil {
		return "", 0, errors.New("invalid lease")
	}
	return key, token, nil
}

// parseTTL reads an optional "EX seconds" or "PX milliseconds".
func parseTTL(args [][]byte) (time.Duration, error) {
	if len(args) == 0 {
		return 0, nil
	}
	if len(args) != 2 {
		return 0, errors.New("syntax error")
	}
	var unit time.Duration
	switch strings.ToUpper(string(args[0])) {
	case "EX":
		unit = time.Second
	case "PX":
		unit = time.Millisecond
	default:
		return 0, errors.New("syntax error")
	}
	n, err := strconv.ParseInt(string(args[1]), 10, 64)
	if err != nil || n <= 0 || n > math.MaxInt64/int64(unit) {
		return 0, errors.New("invalid expire time")
	}
	return time.Duration(n) * unit, nil
}

func boolInt(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

// printable keeps untrusted text short in error messages.
func printable(s string) string {
	if len(s) > 64 {
		s = s[:64] + "..."
	}
	return strings.Trim(strconv.QuoteToASCII(s), `"`)
}
