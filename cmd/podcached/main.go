// Command podcached is the cache daemon. The client libraries start it; only one
// runs per socket.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"syscall"
	"time"

	"github.com/vijaygupta18/podcache/internal/bus"
	"github.com/vijaygupta18/podcache/internal/config"
	"github.com/vijaygupta18/podcache/internal/server"
	"github.com/vijaygupta18/podcache/internal/store"
)

const lockWait = 3 * time.Second

func main() {
	log.SetPrefix("podcached: ")
	log.SetFlags(log.LstdFlags | log.Lmsgprefix)
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	socket := flag.String("socket", "/tmp/podcache/cache.sock", "Unix socket path")
	maxMemory := flag.String("max-memory", "", "cache size limit, such as 256mb (required)")
	maxItem := flag.String("max-item-size", "1mb", "largest value to cache")
	eviction := flag.String("eviction", "lfu", "lfu or lru")
	leaseTTL := flag.Duration("lease-ttl", 30*time.Second, "how long one caller may take to load a key")
	idleExit := flag.Duration("idle-exit", 10*time.Minute, "stop after this long without connections, 0 for never")
	flag.Parse()

	// The bus URL may hold a password, so it is not a flag that ps would show.
	cfg := config.Shared{Eviction: *eviction, BusURL: os.Getenv("PODCACHE_BUS_URL")}
	var err error
	if cfg.MaxMemory, err = config.ParseSize(*maxMemory); err != nil {
		return fmt.Errorf("--max-memory: %w", err)
	}
	if cfg.MaxItemSize, err = config.ParseSize(*maxItem); err != nil {
		return fmt.Errorf("--max-item-size: %w", err)
	}
	if err := cfg.Validate(); err != nil {
		return err
	}
	if *leaseTTL <= 0 {
		return errors.New("--lease-ttl must be positive")
	}
	mode, err := socketMode()
	if err != nil {
		return err
	}
	path, err := filepath.Abs(*socket)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}

	// Leave the group of the worker that started us, so that Ctrl-C or a worker
	// restart does not take the cache down. It fails harmlessly if we lead one.
	_, _ = syscall.Setsid()

	// Several workers may start a daemon at once. The file lock picks one, and
	// the kernel releases it however that one ends.
	lock, err := acquire(path)
	if err != nil {
		return err
	}
	if lock == nil {
		return nil // another daemon is already serving
	}
	defer lock.Close()

	if err := detachOutput(path); err != nil {
		return err
	}

	ln, err := listen(path, mode)
	if err != nil {
		return err
	}
	defer ln.Close()

	if os.Getenv("GOMEMLIMIT") == "" {
		// Collect garbage harder as we near the limit, instead of letting the
		// heap grow to twice the cache size.
		debug.SetMemoryLimit(cfg.MaxMemory + cfg.MaxMemory*3/10 + 32<<20)
	}

	policy := store.LFU
	if cfg.Eviction == "lru" {
		policy = store.LRU
	}
	st := store.New(store.Config{
		MaxMemory:   cfg.MaxMemory,
		MaxItemSize: cfg.MaxItemSize,
		Policy:      policy,
		LeaseTTL:    *leaseTTL,
	})
	b, err := bus.Open(cfg.BusURL, bus.Handler{
		Invalidate: func(keys []string) {
			for _, k := range keys {
				st.Delete(k)
			}
		},
		Flush: st.Flush,
	})
	if err != nil {
		return err
	}
	defer b.Close()

	srv := server.New(cfg, st, b)
	stop := make(chan struct{})
	defer close(stop)
	go st.Sweep(stop)

	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()
	log.Printf("serving %s, max memory %d bytes, eviction %s", path, cfg.MaxMemory, cfg.Eviction)

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	for {
		select {
		case err := <-served:
			return err
		case sig := <-signals:
			log.Printf("stopping on %v", sig)
			return nil
		case <-tick.C:
			if *idleExit > 0 && srv.IdleFor() >= *idleExit {
				log.Print("stopping, nobody is connected")
				return nil
			}
		}
	}
}

// socketMode is 0600 unless containers with different users share the socket.
func socketMode() (fs.FileMode, error) {
	text := os.Getenv("PODCACHE_SOCKET_MODE")
	if text == "" {
		return 0o600, nil
	}
	n, err := strconv.ParseUint(text, 8, 32)
	if err != nil || n > 0o777 {
		return 0, fmt.Errorf("PODCACHE_SOCKET_MODE must be octal, such as 660")
	}
	return fs.FileMode(n), nil
}

// acquire returns the lock, or nil if a working daemon already holds it. It keeps
// trying for a moment, because the holder may be starting or shutting down.
func acquire(socket string) (*os.File, error) {
	mode := fs.FileMode(0o600)
	if os.Getenv("PODCACHE_SOCKET_MODE") != "" {
		mode = 0o660
	}
	f, err := os.OpenFile(socket+".lock", os.O_CREATE|os.O_RDWR, mode)
	if err != nil {
		return nil, err
	}
	deadline := time.Now().Add(lockWait)
	for {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return f, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EINTR) {
			f.Close()
			return nil, fmt.Errorf("lock %s.lock: %w", socket, err)
		}
		if nc, err := net.DialTimeout("unix", socket, time.Second); err == nil {
			nc.Close()
			f.Close()
			return nil, nil
		}
		if time.Now().After(deadline) {
			f.Close()
			return nil, fmt.Errorf("another daemon holds %s.lock but does not answer", socket)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

// listen must only be called while holding the lock: it removes a socket file
// left behind by a crash.
func listen(path string, mode fs.FileMode) (net.Listener, error) {
	if info, err := os.Lstat(path); err == nil {
		if info.Mode()&fs.ModeSocket == 0 {
			return nil, fmt.Errorf("%s exists and is not a socket", path)
		}
		if err := os.Remove(path); err != nil {
			return nil, err
		}
	}
	old := syscall.Umask(0o177)
	ln, err := net.Listen("unix", path)
	syscall.Umask(old)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, mode); err != nil {
		ln.Close()
		return nil, err
	}
	return ln, nil
}
