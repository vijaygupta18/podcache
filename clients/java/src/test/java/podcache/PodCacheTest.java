package podcache;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Run with PODCACHE_DAEMON pointing at a built podcached. */
class PodCacheTest {
    private Path dir;
    private PodCache cache;

    private PodCache.Builder options() {
        return PodCache.builder("16mb").socketPath(dir.resolve("c.sock")).opTimeout(Duration.ofSeconds(2));
    }

    @BeforeEach
    void setUp() throws IOException {
        dir = Files.createTempDirectory("pc");
        cache = options().open();
    }

    @AfterEach
    void tearDown() throws Exception {
        try {
            signal("-TERM", pid());
        } catch (PodCacheException.Unavailable e) {
            // already gone
        }
        cache.close();
        for (String name : List.of("c.sock", "c.sock.lock", "c.sock.log")) {
            Files.deleteIfExists(dir.resolve(name));
        }
    }

    private long pid() {
        return cache.stats().get("pid");
    }

    private static void signal(String signal, long pid) throws Exception {
        assertEquals(0, new ProcessBuilder("kill", signal, Long.toString(pid)).start().waitFor());
    }

    @Test
    void basics() throws Exception {
        assertEquals(Optional.empty(), cache.get("k", Codec.STRING));
        assertTrue(cache.set("k", "आशा", Duration.ofMinutes(1), Codec.STRING));
        assertEquals(Optional.of("आशा"), cache.get("k", Codec.STRING));
        assertTrue(cache.ttl("k").orElseThrow().compareTo(Duration.ofMinutes(1)) <= 0);
        byte[] binary = {'a', '\r', '\n', 0, -1};
        assertTrue(cache.set("bin", binary, Codec.BYTES));
        assertArrayEquals(binary, cache.get("bin", Codec.BYTES).orElseThrow());
        assertEquals(Optional.of(PodCache.NO_EXPIRY), cache.ttl("bin"));
        assertEquals(Map.of("k", "आशा"), cache.getMany(List.of("k", "nope"), Codec.STRING));
        cache.delete("k", "bin");
        assertEquals(Optional.empty(), cache.get("k", Codec.STRING));
        assertEquals(Optional.empty(), cache.ttl("k"));
        assertEquals(1, cache.incr("n", 1));
        assertEquals(6, cache.incr("n", 5));
        assertTrue(cache.expire("n", Duration.ofMillis(20)));
        Thread.sleep(50);
        assertEquals(Optional.empty(), cache.get("n", Codec.STRING));
        byte[] large = new byte[900_000];
        large[899_999] = 7;
        assertTrue(cache.set("large", large, Codec.BYTES));
        assertArrayEquals(large, cache.get("large", Codec.BYTES).orElseThrow());
        assertFalse(cache.set("big", new byte[2 << 20], Codec.BYTES));
        assertFalse(cache.set("huge", new byte[10 << 20], Codec.BYTES));
        cache.set("text", "abc", Codec.STRING);
        assertThrows(PodCacheException.Server.class, () -> cache.incr("text", 1));
    }

    @Test
    void configMismatchAndMissingDaemon() {
        assertThrows(PodCacheException.ConfigMismatch.class,
                () -> options().eviction(PodCache.Eviction.LRU).open());
        assertThrows(PodCacheException.Unavailable.class,
                () -> options().socketPath(dir.resolve("d.sock")).daemonPath("/does/not/exist").open());
    }

    @Test
    void timeoutIsRespected() {
        // The lease is held, so waiting for it has to give up after loadWait.
        PodCache other = options().loadWait(Duration.ofMillis(200)).open();
        long start = System.nanoTime();
        String value = cache.getOrLoad("k", Codec.STRING, () -> other.getOrLoad("k", Codec.STRING, () -> "direct"));
        long ms = (System.nanoTime() - start) / 1_000_000;
        other.close();
        assertEquals("direct", value);
        assertTrue(ms >= 190 && ms < 1500, ms + "ms");
    }

    @Test
    void stampede() throws Exception {
        AtomicInteger loads = new AtomicInteger();
        ExecutorService pool = Executors.newFixedThreadPool(50);
        List<Future<String>> results = new ArrayList<>();
        for (int i = 0; i < 50; i++) {
            results.add(pool.submit(() -> cache.getOrLoad("k", Codec.STRING, () -> {
                loads.incrementAndGet();
                Thread.sleep(200);
                return "value";
            })));
        }
        for (Future<String> r : results) {
            assertEquals("value", r.get());
        }
        pool.shutdown();
        assertEquals(1, loads.get());
    }

    @Test
    void failedLoadPassesOn() {
        assertThrows(IOException.class, () -> cache.getOrLoad("k", Codec.STRING, () -> {
            throw new IOException("boom");
        }));
        long start = System.nanoTime();
        assertEquals("7", cache.getOrLoad("k", Codec.STRING, () -> "7"));
        assertTrue(System.nanoTime() - start < 1_000_000_000L);
    }

    @Test
    void deleteDuringLoad() {
        assertEquals("old", cache.getOrLoad("k", Codec.STRING, () -> {
            cache.delete("k");
            return "old";
        }));
        assertEquals(Optional.empty(), cache.get("k", Codec.STRING));
    }

    @Test
    void daemonCrash() throws Exception {
        long old = pid();
        signal("-KILL", old);
        for (int i = 0; i < 20; i++) {
            assertEquals("loaded", cache.getOrLoad("k", Codec.STRING, () -> "loaded"));
        }
        cache.delete("k");
        long now = pid();
        assertNotEquals(old, now);
        signal("-KILL", now);
        cache.delete("k"); // must bring it back
    }
}
