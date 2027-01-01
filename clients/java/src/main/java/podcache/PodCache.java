package podcache;

import java.io.File;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * A cache shared by every process in a pod. Opening it starts the {@code podcached}
 * daemon if it is not running yet. Instances are thread-safe.
 *
 * <pre>{@code
 * PodCache cache = PodCache.builder("256mb").open();
 * String user = cache.getOrLoad("user:42", Duration.ofMinutes(1), Codec.STRING, () -> loadUser(42));
 * cache.delete("user:42"); // after a database write
 * }</pre>
 */
public final class PodCache implements AutoCloseable {
    /** As a TTL, keeps a key until it is deleted or evicted. */
    public static final Duration NO_EXPIRY = Duration.ofMillis(-1);

    private static final String PROTOCOL_VERSION = "1";
    private static final int MAX_IDLE = 8;
    private static final int MAX_WAITERS = 64;
    private static final long RESPAWN_EVERY_NANOS = TimeUnit.SECONDS.toNanos(1);

    private final Builder opt;
    private final Semaphore ops;
    private final Semaphore waiters = new Semaphore(MAX_WAITERS);
    private final Semaphore loads;

    private final Object lock = new Object();
    private final Deque<Connection> idle = new ArrayDeque<>();
    private boolean closed;
    private boolean spawned;
    private long lastSpawn;

    /** Loads a value that is not cached. */
    @FunctionalInterface
    public interface Loader<T, E extends Exception> {
        T load() throws E;
    }

    /** Which key goes first when memory is full. */
    public enum Eviction {
        /** Least frequently used. */
        LFU,
        /** Least recently used. */
        LRU;

        String wireName() {
            return this == LFU ? "lfu" : "lru";
        }
    }

    /** Starts configuring a cache with a memory limit such as "256mb". */
    public static Builder builder(String maxMemory) {
        return new Builder(maxMemory);
    }

    /**
     * Every process in the pod must use the same maxMemory, eviction, maxItemSize and
     * busUrl.
     */
    public static final class Builder {
        private final String maxMemory;
        private Eviction eviction = Eviction.LFU;
        private String maxItemSize = "1mb";
        private String busUrl = "";
        private Duration defaultTtl = NO_EXPIRY;
        private Path socketPath = Path.of(env("PODCACHE_SOCKET", "/tmp/podcache/cache.sock"));
        private String daemonPath = env("PODCACHE_DAEMON", "podcached");
        private Duration opTimeout = Duration.ofMillis(200);
        private Duration loadWait = Duration.ofSeconds(5);
        private Duration startTimeout = Duration.ofSeconds(5);
        private int maxConnections = 32;
        private int maxFallbackLoads = 16;

        private Builder(String maxMemory) {
            this.maxMemory = Objects.requireNonNull(maxMemory, "maxMemory");
        }

        private Builder(Builder other) {
            maxMemory = other.maxMemory;
            eviction = other.eviction;
            maxItemSize = other.maxItemSize;
            busUrl = other.busUrl;
            defaultTtl = other.defaultTtl;
            socketPath = other.socketPath.toAbsolutePath();
            daemonPath = other.daemonPath;
            opTimeout = other.opTimeout;
            loadWait = other.loadWait;
            startTimeout = other.startTimeout;
            maxConnections = other.maxConnections;
            maxFallbackLoads = other.maxFallbackLoads;
        }

        private static String env(String name, String fallback) {
            String value = System.getenv(name);
            return value == null || value.isEmpty() ? fallback : value;
        }

        /** Default LFU. */
        public Builder eviction(Eviction value) {
            eviction = Objects.requireNonNull(value);
            return this;
        }

        /** Default "1mb". */
        public Builder maxItemSize(String value) {
            maxItemSize = Objects.requireNonNull(value);
            return this;
        }

        /** Such as {@code redis://host:6379?channel=orders}. Leave out for one pod. */
        public Builder busUrl(String value) {
            busUrl = Objects.requireNonNull(value);
            return this;
        }

        /** Used by methods without a TTL. Default {@link #NO_EXPIRY}. */
        public Builder defaultTtl(Duration value) {
            defaultTtl = Objects.requireNonNull(value);
            return this;
        }

        /** Default $PODCACHE_SOCKET or /tmp/podcache/cache.sock. */
        public Builder socketPath(Path value) {
            socketPath = Objects.requireNonNull(value);
            return this;
        }

        /** Default $PODCACHE_DAEMON or podcached on PATH. */
        public Builder daemonPath(String value) {
            daemonPath = Objects.requireNonNull(value);
            return this;
        }

        /** Default 200ms. */
        public Builder opTimeout(Duration value) {
            opTimeout = Objects.requireNonNull(value);
            return this;
        }

        /** How long to wait for another caller's load. Default 5s. */
        public Builder loadWait(Duration value) {
            loadWait = Objects.requireNonNull(value);
            return this;
        }

        /** Default 5s. */
        public Builder startTimeout(Duration value) {
            startTimeout = Objects.requireNonNull(value);
            return this;
        }

        /** Default 32. */
        public Builder maxConnections(int value) {
            maxConnections = value;
            return this;
        }

        /** Loads at once when the cache cannot be used. Default 16. */
        public Builder maxFallbackLoads(int value) {
            maxFallbackLoads = value;
            return this;
        }

        /** Connects to the pod's cache, starting it if needed. */
        public PodCache open() {
            PodCache cache = new PodCache(new Builder(this));
            cache.put(cache.connectOrStart());
            return cache;
        }
    }

    private PodCache(Builder opt) {
        this.opt = opt;
        ops = new Semaphore(opt.maxConnections);
        loads = new Semaphore(opt.maxFallbackLoads);
    }

    /** {@link #getOrLoad(String, Duration, Codec, Loader)} with the default TTL. */
    public <T, E extends Exception> T getOrLoad(String key, Codec<T> codec, Loader<T, E> loader) throws E {
        return getOrLoad(key, opt.defaultTtl, codec, loader);
    }

    /**
     * Returns the cached value, or calls the loader and caches the result. Across the
     * whole pod only one caller loads a key at a time. If the cache is down, the
     * loader is called directly.
     */
    public <T, E extends Exception> T getOrLoad(String key, Duration ttl, Codec<T> codec, Loader<T, E> loader)
            throws E {
        List<byte[]> ttlArgs = ttlArgs(ttl);
        List<?> lease = lease(key);
        String kind = lease == null ? "" : text(lease.get(0));
        if (kind.equals("HIT")) {
            return codec.decode((byte[]) lease.get(1));
        }
        if (kind.equals("LEASE")) {
            byte[] token = (byte[]) lease.get(1);
            boolean stored = false;
            try {
                T value = loader.load();
                List<byte[]> args = args("SETLEASE", key);
                args.add(token);
                args.add(codec.encode(value));
                args.addAll(ttlArgs);
                quiet(args);
                stored = true;
                return value;
            } finally {
                if (!stored) { // the load failed, let another caller try
                    List<byte[]> args = args("FREELEASE", key);
                    args.add(token);
                    quiet(args);
                }
            }
        }
        // No cache, or the other load is too slow. Limit how many of these run at once
        // to protect the source.
        loads.acquireUninterruptibly();
        try {
            return loader.load();
        } finally {
            loads.release();
        }
    }

    /** Returns HIT and a value, LEASE and a token, or null to load directly. */
    private List<?> lease(String key) {
        List<?> reply = (List<?>) quiet(args("GETLEASE", key, "0"));
        if (reply != null && text(reply.get(0)).equals("TIMEOUT")) {
            // Somebody is loading it. Waiting uses its own slots, so that waiting
            // callers can never block the one that has to store the value.
            if (!waiters.tryAcquire()) {
                return null;
            }
            try {
                String wait = Long.toString(opt.loadWait.toMillis());
                reply = (List<?>) roundTrip(
                        args("GETLEASE", key, wait), opt.loadWait.plus(opt.opTimeout), true);
            } catch (PodCacheException e) {
                return null;
            } finally {
                waiters.release();
            }
        }
        return reply == null || reply.size() < 2 ? null : reply;
    }

    /** Returns empty on a miss or if the cache is down. */
    public <T> Optional<T> get(String key, Codec<T> codec) {
        byte[] data = (byte[]) quiet(args("GET", key));
        return data == null ? Optional.empty() : Optional.of(codec.decode(data));
    }

    /** Returns the keys that were found. */
    public <T> Map<String, T> getMany(Collection<String> keys, Codec<T> codec) {
        Map<String, T> found = new LinkedHashMap<>();
        if (keys.isEmpty()) {
            return found;
        }
        List<String> names = new ArrayList<>(keys);
        List<byte[]> args = args("MGET");
        names.forEach(k -> args.add(utf8(k)));
        List<?> values = (List<?>) quiet(args);
        if (values != null) {
            for (int i = 0; i < values.size(); i++) {
                if (values.get(i) != null) {
                    found.put(names.get(i), codec.decode((byte[]) values.get(i)));
                }
            }
        }
        return found;
    }

    /** {@link #set(String, Object, Duration, Codec)} with the default TTL. */
    public <T> boolean set(String key, T value, Codec<T> codec) {
        return set(key, value, opt.defaultTtl, codec);
    }

    /**
     * Stores a value in this pod only; after a database write use {@link #delete}.
     * Returns false if the value was not cached.
     */
    public <T> boolean set(String key, T value, Duration ttl, Codec<T> codec) {
        List<byte[]> args = args("SET", key);
        args.add(codec.encode(value));
        args.addAll(ttlArgs(ttl));
        return "OK".equals(quiet(args));
    }

    /**
     * Removes keys here and in the other pods. Unlike reads this throws on failure,
     * because a lost delete leaves old data behind.
     */
    public void delete(String... keys) {
        if (keys.length == 0) {
            return;
        }
        List<byte[]> args = args("DEL");
        for (String k : keys) {
            args.add(utf8(k));
        }
        try {
            run(args, true);
        } catch (PodCacheException.Unavailable e) {
            // Bring the daemon back: it also has to tell the other pods.
            put(connectOrStart());
            run(args, true);
        }
    }

    /** {@link #incr(String, long, Duration)} with the default TTL. */
    public long incr(String key, long by) {
        return incr(key, by, opt.defaultTtl);
    }

    /** Adds to a counter in this pod. The TTL applies when the key is created. */
    public long incr(String key, long by, Duration ttl) {
        List<byte[]> args = args("INCRBY", key, Long.toString(by));
        args.addAll(ttlArgs(ttl));
        // Not retried: the first attempt may have been counted.
        return (Long) run(args, false);
    }

    /** Changes the time left. Returns false if the key does not exist. */
    public boolean expire(String key, Duration ttl) {
        return (Long) run(args("PEXPIRE", key, Long.toString(millis(ttl))), true) == 1;
    }

    /** Returns the time left or {@link #NO_EXPIRY}, or empty if there is no such key. */
    public Optional<Duration> ttl(String key) {
        long ms = (Long) run(args("PTTL", key), true);
        if (ms == -2) {
            return Optional.empty();
        }
        return Optional.of(ms == -1 ? NO_EXPIRY : Duration.ofMillis(ms));
    }

    /** Empties this pod's cache. */
    public void flush() {
        run(args("FLUSH"), true);
    }

    /** Returns the daemon's counters. */
    public Map<String, Long> stats() {
        Map<String, Long> out = new HashMap<>();
        text(run(args("STATS"), true)).lines().forEach(line -> {
            int colon = line.indexOf(':');
            if (colon > 0) {
                out.put(line.substring(0, colon), Long.parseLong(line.substring(colon + 1)));
            }
        });
        return out;
    }

    /** Closes the connections. The daemon keeps running for other processes. */
    @Override
    public void close() {
        synchronized (lock) {
            closed = true;
        }
        dropIdle();
    }

    private static List<byte[]> args(String... parts) {
        List<byte[]> out = new ArrayList<>(parts.length + 4);
        for (String p : parts) {
            out.add(utf8(p));
        }
        return out;
    }

    private static byte[] utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static String text(Object bulk) {
        return new String((byte[]) bulk, StandardCharsets.UTF_8);
    }

    private static List<byte[]> ttlArgs(Duration ttl) {
        if (ttl.equals(NO_EXPIRY)) {
            return List.of();
        }
        if (ttl.isNegative() || ttl.isZero()) {
            throw new IllegalArgumentException("ttl must be positive, or NO_EXPIRY");
        }
        return List.of(utf8("PX"), utf8(Long.toString(millis(ttl))));
    }

    private static long millis(Duration ttl) {
        long ms = ttl.toMillis();
        return ms == 0 && !ttl.isZero() ? 1 : ms;
    }

    /** Runs a command, treating a broken cache like a miss. */
    private Object quiet(List<byte[]> args) {
        try {
            return run(args, true);
        } catch (PodCacheException e) {
            return null;
        }
    }

    private Object run(List<byte[]> args, boolean retry) {
        try {
            if (!ops.tryAcquire(opt.opTimeout.toNanos(), TimeUnit.NANOSECONDS)) {
                throw new PodCacheException.Unavailable("all connections are busy", null);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new PodCacheException.Unavailable("interrupted", e);
        }
        try {
            return roundTrip(args, opt.opTimeout, retry);
        } finally {
            ops.release();
        }
    }

    private Object roundTrip(List<byte[]> args, Duration timeout, boolean retry) {
        for (;;) {
            Connection conn = take();
            boolean healthy = false;
            try {
                Object reply = conn.call(args, timeout);
                healthy = true;
                return reply;
            } catch (PodCacheException.Server e) {
                healthy = true;
                throw e;
            } catch (InterruptedIOException e) { // includes timeouts
                throw new PodCacheException.Unavailable(e.getMessage(), e);
            } catch (IOException e) {
                // A reused connection may belong to a daemon that is gone. Then the
                // other idle ones do too: drop them and try a new one.
                if (conn.reused) {
                    dropIdle();
                }
                if (!conn.reused || !retry || Thread.currentThread().isInterrupted()) {
                    throw new PodCacheException.Unavailable(String.valueOf(e.getMessage()), e);
                }
            } finally {
                if (healthy) {
                    put(conn);
                } else {
                    conn.close();
                }
            }
        }
    }

    private Connection take() {
        synchronized (lock) {
            if (closed) {
                throw new PodCacheException.Unavailable("the cache is closed", null);
            }
            Connection conn = idle.pollFirst();
            if (conn != null) {
                conn.reused = true;
                return conn;
            }
        }
        try {
            return connect();
        } catch (PodCacheException.Unavailable e) {
            // Start a new daemon, but do not make this caller wait for it.
            try {
                spawn();
            } catch (PodCacheException.Unavailable spawnFailure) {
                e.addSuppressed(spawnFailure);
            }
            throw e;
        }
    }

    private void put(Connection conn) {
        synchronized (lock) {
            if (!closed && idle.size() < MAX_IDLE) {
                idle.addFirst(conn);
                return;
            }
        }
        conn.close();
    }

    private void dropIdle() {
        List<Connection> dropped;
        synchronized (lock) {
            dropped = new ArrayList<>(idle);
            idle.clear();
        }
        dropped.forEach(Connection::close);
    }

    private Connection connect() {
        Connection conn;
        try {
            conn = new Connection(opt.socketPath);
        } catch (IOException e) {
            throw new PodCacheException.Unavailable(
                    "cannot connect to " + opt.socketPath + ": " + e.getMessage(), e);
        }
        boolean ok = false;
        try {
            Duration second = Duration.ofSeconds(1);
            conn.call(
                    args("OPEN", PROTOCOL_VERSION, opt.maxMemory, opt.eviction.wireName(),
                            opt.maxItemSize, opt.busUrl),
                    opt.opTimeout.compareTo(second) > 0 ? opt.opTimeout : second);
            ok = true;
            return conn;
        } catch (PodCacheException.Server e) {
            throw new PodCacheException.ConfigMismatch(e.getMessage());
        } catch (IOException e) {
            throw new PodCacheException.Unavailable(String.valueOf(e.getMessage()), e);
        } finally {
            if (!ok) {
                conn.close();
            }
        }
    }

    private Connection connectOrStart() {
        long deadline = System.nanoTime() + opt.startTimeout.toNanos();
        for (;;) {
            try {
                return connect();
            } catch (PodCacheException.Unavailable e) {
                spawn();
                if (System.nanoTime() - deadline > 0) {
                    throw e;
                }
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new PodCacheException.Unavailable("interrupted", e);
            }
        }
    }

    /** Starts a daemon at most once per second. Extra ones exit by themselves. */
    private void spawn() {
        synchronized (lock) {
            long now = System.nanoTime();
            if (closed || (spawned && now - lastSpawn < RESPAWN_EVERY_NANOS)) {
                return;
            }
            spawned = true;
            lastSpawn = now;
        }
        ProcessBuilder builder = new ProcessBuilder(
                opt.daemonPath,
                "--socket", opt.socketPath.toString(),
                "--max-memory", opt.maxMemory,
                "--eviction", opt.eviction.wireName(),
                "--max-item-size", opt.maxItemSize);
        builder.environment().put("PODCACHE_BUS_URL", opt.busUrl);
        builder.redirectInput(new File("/dev/null"));
        builder.redirectOutput(ProcessBuilder.Redirect.DISCARD);
        builder.redirectError(ProcessBuilder.Redirect.INHERIT);
        try {
            builder.start(); // the daemon moves itself into its own session
        } catch (IOException e) {
            throw new PodCacheException.Unavailable(
                    "cannot start " + opt.daemonPath + ": " + e.getMessage(), e);
        }
    }
}
