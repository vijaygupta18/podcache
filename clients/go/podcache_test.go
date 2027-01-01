package podcache

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

var (
	daemon string
	ctx    = context.Background()
)

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "podcached")
	if err != nil {
		panic(err)
	}
	daemon = filepath.Join(dir, "podcached")
	args := []string{"build", "-o", daemon}
	if raceEnabled {
		args = append(args, "-race")
	}
	if out, err := exec.Command("go", append(args, "github.com/vijaygupta18/podcache/cmd/podcached")...).CombinedOutput(); err != nil {
		panic(string(out))
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

func options(t *testing.T) Options {
	t.Helper()
	dir, err := os.MkdirTemp("", "pc") // t.TempDir is too long for a socket path
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return Options{MaxMemory: "16mb", SocketPath: filepath.Join(dir, "c.sock"), DaemonPath: daemon, OpTimeout: 2 * time.Second}
}

func open(t *testing.T, o Options) *Cache {
	t.Helper()
	c, err := Open(o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if s, err := c.Stats(ctx); err == nil {
			_ = syscall.Kill(int(s["pid"]), syscall.SIGTERM)
		}
		c.Close()
	})
	return c
}

func pid(t *testing.T, c *Cache) int {
	t.Helper()
	s, err := c.Stats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return int(s["pid"])
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !ok(); {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting: %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestBasics(t *testing.T) {
	c := open(t, options(t))
	type user struct{ Name string }
	if _, found, _ := Get[user](ctx, c, "u"); found {
		t.Fatal("found a missing key")
	}
	if ok, err := Set(ctx, c, "u", user{"Asha"}, time.Minute); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if u, found, err := Get[user](ctx, c, "u"); !found || err != nil || u.Name != "Asha" {
		t.Fatal(u, found, err)
	}
	if left, found, err := c.TTL(ctx, "u"); err != nil || !found || left <= 0 || left > time.Minute {
		t.Fatal(left, found, err)
	}
	c.SetBytes(ctx, "bin", []byte("a\r\nb\x00"), 0)
	got := c.GetManyBytes(ctx, "bin", "nope", "u")
	if len(got) != 2 || string(got["bin"]) != "a\r\nb\x00" {
		t.Fatalf("%q", got)
	}
	if left, _, _ := c.TTL(ctx, "bin"); left != NoExpiry {
		t.Fatal(left)
	}
	if err := c.Delete(ctx, "u", "bin"); err != nil {
		t.Fatal(err)
	}
	if _, ok := c.GetBytes(ctx, "u"); ok {
		t.Fatal("still there after delete")
	}
	for want := int64(5); want <= 15; want += 5 {
		if n, err := c.Incr(ctx, "n", 5, 0); n != want || err != nil {
			t.Fatal(n, err)
		}
	}
	if c.SetBytes(ctx, "big", make([]byte, 2<<20), 0) || c.SetBytes(ctx, "huge", make([]byte, 10<<20), 0) {
		t.Fatal("cached a value over the limit")
	}
	if !c.SetBytes(ctx, "after", []byte("x"), 0) {
		t.Fatal("the connection broke after a huge value")
	}
}

func TestManyProcessesStartOneDaemon(t *testing.T) {
	o := options(t)
	var wg sync.WaitGroup
	caches := make([]*Cache, 20)
	for i := range caches {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := Open(o)
			if err != nil {
				t.Error(err)
				return
			}
			caches[i] = c
		}()
	}
	wg.Wait()
	if t.Failed() {
		return
	}
	pids := map[int]bool{}
	for _, c := range caches {
		pids[pid(t, c)] = true
		c.Close()
	}
	open(t, o)
	if len(pids) != 1 {
		t.Fatalf("%d daemons", len(pids))
	}
}

func TestConfigMismatch(t *testing.T) {
	o := options(t)
	open(t, o)
	o.MaxMemory = "32mb"
	if _, err := Open(o); !errors.Is(err, ErrConfigMismatch) {
		t.Fatal(err)
	}
	o.MaxMemory = "16384kb" // the same size, written differently
	c, err := Open(o)
	if err != nil {
		t.Fatal(err)
	}
	c.Close()
	o.BusURL = "redis://:secret@localhost:1"
	if _, err := Open(o); !errors.Is(err, ErrConfigMismatch) || strings.Contains(err.Error(), "secret") {
		t.Fatal(err)
	}
}

func TestMissingDaemon(t *testing.T) {
	o := options(t)
	o.DaemonPath = "/does/not/exist"
	start := time.Now()
	if _, err := Open(o); !errors.Is(err, ErrUnavailable) || time.Since(start) > time.Second {
		t.Fatal(err, time.Since(start))
	}
}

func TestStampede(t *testing.T) {
	o := options(t)
	clients := []*Cache{open(t, o), open(t, o), open(t, o)}
	var loads atomic.Int32
	var wg sync.WaitGroup
	// Stay under maxWaiters per client, beyond which callers load directly.
	for i := range 150 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v, err := GetOrLoad(ctx, clients[i%3], "k", time.Minute, func(context.Context) (string, error) {
				loads.Add(1)
				time.Sleep(200 * time.Millisecond)
				return "value", nil
			})
			if v != "value" || err != nil {
				t.Error(v, err)
			}
		}()
	}
	wg.Wait()
	if loads.Load() != 1 {
		t.Fatalf("%d loads", loads.Load())
	}
}

func TestLoadErrorPassesOn(t *testing.T) {
	c := open(t, options(t))
	boom := errors.New("boom")
	if _, err := GetOrLoad(ctx, c, "k", 0, func(context.Context) (int, error) { return 0, boom }); err != boom {
		t.Fatal(err)
	}
	start := time.Now()
	v, err := GetOrLoad(ctx, c, "k", 0, func(context.Context) (int, error) { return 7, nil })
	if v != 7 || err != nil || time.Since(start) > time.Second {
		t.Fatal(v, err, time.Since(start))
	}
}

func TestDeleteDuringLoad(t *testing.T) {
	c := open(t, options(t))
	_, err := GetOrLoad(ctx, c, "k", 0, func(context.Context) (string, error) {
		return "old", c.Delete(ctx, "k")
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := c.GetBytes(ctx, "k"); ok {
		t.Fatal("the old value was cached")
	}
}

func TestDaemonCrash(t *testing.T) {
	c := open(t, options(t))
	c.SetBytes(ctx, "k", []byte("v"), 0)
	old := pid(t, c)
	_ = syscall.Kill(old, syscall.SIGKILL)

	// Callers must keep working while it is down.
	for range 20 {
		v, err := GetOrLoad(ctx, c, "k", 0, func(context.Context) (string, error) { return "loaded", nil })
		if err != nil || v != "loaded" {
			t.Fatal(v, err)
		}
	}
	eventually(t, "a new daemon", func() bool {
		s, err := c.Stats(ctx)
		return err == nil && int(s["pid"]) != old
	})
	_ = syscall.Kill(pid(t, c), syscall.SIGKILL)
	if err := c.Delete(ctx, "k"); err != nil {
		t.Fatal("delete did not bring the daemon back:", err)
	}
}

func startRedis(t *testing.T) (addr string, stop func()) {
	t.Helper()
	path, err := exec.LookPath("redis-server")
	if err != nil {
		t.Skip("redis-server is not installed")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr = ln.Addr().String()
	ln.Close()
	return addr, runRedis(t, path, addr)
}

func runRedis(t *testing.T, path, addr string) (stop func()) {
	t.Helper()
	_, port, _ := net.SplitHostPort(addr)
	cmd := exec.Command(path, "--port", port, "--bind", "127.0.0.1", "--save", "", "--appendonly", "no", "--requirepass", "pw")
	cmd.Dir = os.TempDir()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	stop = func() { once.Do(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }) }
	t.Cleanup(stop)
	eventually(t, "redis", func() bool {
		nc, err := net.Dial("tcp", addr)
		if err == nil {
			nc.Close()
		}
		return err == nil
	})
	return stop
}

func TestDeleteReachesOtherPods(t *testing.T) {
	addr, stopRedis := startRedis(t)
	pod := func(channel string) *Cache {
		o := options(t) // its own socket, so its own daemon
		o.BusURL = fmt.Sprintf("redis://:pw@%s?channel=%s", addr, channel)
		return open(t, o)
	}
	a, b, other := pod("app"), pod("app"), pod("other")
	connected := func(want int64) func() bool {
		return func() bool {
			for _, c := range []*Cache{a, b, other} {
				if s, err := c.Stats(ctx); err != nil || s["bus_connected"] != want {
					return false
				}
			}
			return true
		}
	}
	has := func(c *Cache) bool { _, ok := c.GetBytes(ctx, "k"); return ok }
	eventually(t, "the bus", connected(1))

	for _, c := range []*Cache{a, b, other} {
		c.SetBytes(ctx, "k", []byte("v"), 0)
	}
	start := time.Now()
	if err := a.Delete(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the delete in pod b", func() bool { return !has(b) })
	t.Logf("the delete took %v to reach the other pod", time.Since(start).Round(10*time.Microsecond))
	if !has(other) {
		t.Fatal("another channel was affected")
	}

	// A delete made while Redis is down must not be lost.
	b.SetBytes(ctx, "k", []byte("v"), 0)
	stopRedis()
	eventually(t, "the disconnect", connected(0))
	if err := a.Delete(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	if !has(b) {
		t.Fatal("pod b lost the key too early for this test")
	}
	path, _ := exec.LookPath("redis-server")
	runRedis(t, path, addr)
	eventually(t, "the delete after reconnecting", func() bool { return !has(b) })
}

func BenchmarkGet(b *testing.B) {
	dir, _ := os.MkdirTemp("", "pc")
	defer os.RemoveAll(dir)
	c, err := Open(Options{MaxMemory: "64mb", SocketPath: filepath.Join(dir, "c.sock"), DaemonPath: daemon})
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		s, _ := c.Stats(ctx)
		_ = syscall.Kill(int(s["pid"]), syscall.SIGTERM)
		c.Close()
	}()
	c.SetBytes(ctx, "k", make([]byte, 500), 0)
	b.ResetTimer()
	for range b.N {
		if _, ok := c.GetBytes(ctx, "k"); !ok {
			b.Fatal("miss")
		}
	}
}
