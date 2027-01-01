# podcache

A cache shared by every process in a pod. Your app uses a small library, and the
library starts one daemon (`podcached`) per pod that holds the data.

> **Status:** early version. All five clients are tested on macOS. It has not been
> run on Linux, in Kubernetes or in production yet.

```
worker 1 ─ library ─┐
worker 2 ─ library ─┼── Unix socket ── podcached ── deletes ── other pods
worker 3 ─ library ─┘
```

- `getOrLoad` lets only one caller per pod load a missing key
- a delete cancels loads in progress, so old data cannot come back
- a memory limit, with LFU (default) or LRU eviction on write
- optional TTL per key
- deletes reach other pods through Redis pub/sub
- if the cache is down, your loader is called directly

## Use it

Build the daemon and put it on `PATH`, or set `PODCACHE_DAEMON`:

```
go build -o bin/podcached ./cmd/podcached
```

**Python**
```python
cache = PodCache.open(max_memory="256mb")
user = cache.get_or_load("user:42", lambda: db.get_user(42), ttl=60)
cache.delete("user:42")
```

**JavaScript**
```js
const cache = await PodCache.open({ maxMemory: "256mb" });
const user = await cache.getOrLoad("user:42", () => db.getUser(42), { ttlMs: 60_000 });
await cache.delete("user:42");
```

**Java 17+**
```java
PodCache cache = PodCache.builder("256mb").open();
String user = cache.getOrLoad("user:42", Duration.ofMinutes(1), Codec.STRING, () -> loadUser(42));
cache.delete("user:42");
```

**Go**
```go
import podcache "github.com/vijaygupta18/podcache/clients/go"

cache, err := podcache.Open(podcache.Options{MaxMemory: "256mb"})
user, err := podcache.GetOrLoad(ctx, cache, "user:42", time.Minute, loadUser)
err = cache.Delete(ctx, "user:42")
```

**Rust**
```rust
let cache = PodCache::open(Options::new("256mb"))?;
let user = cache.get_or_load("user:42", Ttl::After(Duration::from_secs(60)), || load_user(42))?;
cache.delete(&["user:42"])?;
```

## Things to know

- **After a database write, call `delete`, not `set`.** `set` only changes this pod.
- **Every process in a pod must use the same memory limit, eviction, max item size
  and bus URL.** Otherwise `open` fails with a config mismatch.
- **Set a TTL on anything that can change.** It is what fixes stale data if a delete
  is ever missed.
- **Counters are per pod.** Do not use `incr` for limits across pods.
- **Memory:** the daemon counts toward the pod's memory limit and needs more than
  `maxMemory`. Start with about 1.5 times as much for it, then measure.
- **Logs:** the daemon writes to `cache.sock.log` next to the socket. Set
  `PODCACHE_LOG=stderr` to get its messages in the pod's logs instead; then anything
  that reads the app's output also waits for the daemon.
- **Several pods:** give every pod the same bus URL, such as
  `redis://host:6379?channel=orders`. Use one channel per app.
- **Several containers in one pod:** mount a shared `emptyDir` and point
  `PODCACHE_SOCKET` into it. If they run as different users, also set
  `PODCACHE_SOCKET_MODE=660` and a common `fsGroup`.

See [PROTOCOL.md](PROTOCOL.md) for the commands and the rules for writing a client.

## Test it

The Go tests build their own daemon. The others use the one in `PODCACHE_DAEMON`.

```
go test -race ./...
export PODCACHE_DAEMON=$PWD/bin/podcached
python3 clients/python/tests/test_podcache.py
(cd clients/node && npm test)
(cd clients/rust && cargo test)
(cd clients/java && mvn test)
```

## Layout

| Path | What it is |
|---|---|
| `cmd/podcached` | daemon entry point |
| `internal/store` | data, TTL, eviction, leases |
| `internal/server` | commands |
| `internal/bus` | deletes between pods |
| `clients/` | Go, Java, JavaScript, Python and Rust libraries |
