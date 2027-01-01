<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/banner-dark.svg">
    <img src="assets/banner-light.svg" alt="podcache: one cache for every process in a pod" width="100%">
  </picture>
</p>

<p align="center">
  <a href="https://github.com/vijaygupta18/podcache/actions/workflows/ci.yml"><img src="https://github.com/vijaygupta18/podcache/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/vijaygupta18/podcache/releases/latest"><img src="https://img.shields.io/github/v/release/vijaygupta18/podcache" alt="Latest release"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue" alt="MIT licence"></a>
</p>

<p align="center">
  <a href="#set-it-up">Set it up</a> ·
  <a href="#use-it">Use it</a> ·
  <a href="#several-pods">Several pods</a> ·
  <a href="#kubernetes">Kubernetes</a> ·
  <a href="#options">Options</a> ·
  <a href="#troubleshooting">Troubleshooting</a>
</p>

**podcache** is an in-memory cache that all the processes in a pod share. You add a
library to your app. The library starts one small daemon per pod, and every worker
reads and writes the same data through a Unix socket.

```python
cache = PodCache.open(max_memory="256mb")

user = cache.get_or_load("user:42", lambda: db.get_user(42), ttl=60)
cache.delete("user:42")  # after a database write, in every pod
```

- **One load per key.** If 50 requests miss the same key, one of them asks the
  database and the rest wait for its answer.
- **No stale refills.** Deleting a key cancels loads in progress, so an old value
  cannot be written back.
- **A hard memory limit.** Old keys make room on write, with LFU (default) or LRU.
- **Deletes reach every pod**, through Redis pub/sub. This part is optional.
- **It can fail safely.** If the cache is down, your loader is called directly and
  the daemon is started again.
- **Five languages, one cache.** Go, Java, JavaScript, Python and Rust, with no
  third-party runtime dependencies.

> [!NOTE]
> podcache is new. It is tested on Linux, macOS and Kubernetes, but it has not been
> proven in production yet.

## Is it for you?

| You have | Use |
|---|---|
| Several worker processes per pod that read the same data | **podcache** |
| One process per pod | A cache library in that process, such as Caffeine or Ristretto. It is faster. |
| Data that all pods must agree on: locks, balances, rate limits | Redis, Valkey or your database |

## Set it up

You need two things: the daemon, and the library for your language. Linux and macOS
are supported, on x86-64 and ARM.

### 1. Install the daemon

Put `podcached` somewhere on your `PATH`. You never start it yourself.

```sh
# Linux on x86-64. Also available: linux_arm64, darwin_amd64, darwin_arm64
curl -fsSL https://github.com/vijaygupta18/podcache/releases/latest/download/podcached_linux_amd64.tar.gz \
  | sudo tar -xz -C /usr/local/bin
```

Or, if you have Go:

```sh
go install github.com/vijaygupta18/podcache/cmd/podcached@latest
```

### 2. Add the library

<details open>
<summary><b>Python</b> 3.9+</summary>

```sh
pip install https://github.com/vijaygupta18/podcache/releases/download/v0.1.0/podcache-0.1.0-py3-none-any.whl
```
</details>

<details>
<summary><b>JavaScript and TypeScript</b>, Node 18+</summary>

```sh
npm install https://github.com/vijaygupta18/podcache/releases/download/v0.1.0/podcache-0.1.0.tgz
```
</details>

<details>
<summary><b>Java</b> 17+</summary>

```sh
curl -fsSLO https://github.com/vijaygupta18/podcache/releases/download/v0.1.0/podcache-0.1.0.jar
mvn install:install-file -Dfile=podcache-0.1.0.jar
```

```xml
<dependency>
  <groupId>podcache</groupId>
  <artifactId>podcache</artifactId>
  <version>0.1.0</version>
</dependency>
```
</details>

<details>
<summary><b>Go</b> 1.22+</summary>

```sh
go get github.com/vijaygupta18/podcache/clients/go@latest
```
</details>

<details>
<summary><b>Rust</b> 1.70+</summary>

```toml
[dependencies]
podcache = { git = "https://github.com/vijaygupta18/podcache", tag = "v0.1.0" }
```
</details>

## Use it

Open the cache once when your app starts, and share it between threads.

**Python**

```python
from podcache import PodCache

cache = PodCache.open(max_memory="256mb")

user = cache.get_or_load("user:42", lambda: db.get_user(42), ttl=60)  # seconds
cache.delete("user:42")
```

**JavaScript**

```js
import { PodCache } from "podcache";

const cache = await PodCache.open({ maxMemory: "256mb" });

const user = await cache.getOrLoad("user:42", () => db.getUser(42), { ttlMs: 60_000 });
await cache.delete("user:42");
```

**Java**

```java
import podcache.Codec;
import podcache.PodCache;

PodCache cache = PodCache.builder("256mb").open();

String user = cache.getOrLoad("user:42", Duration.ofMinutes(1), Codec.STRING, () -> loadUser(42));
cache.delete("user:42");
```

Wrap your JSON library in a `Codec` to store objects: `Codec.of(toBytes, fromBytes)`.

**Go**

```go
import podcache "github.com/vijaygupta18/podcache/clients/go"

cache, err := podcache.Open(podcache.Options{MaxMemory: "256mb"})

user, err := podcache.GetOrLoad(ctx, cache, "user:42", time.Minute,
	func(ctx context.Context) (User, error) { return db.GetUser(ctx, 42) })
err = cache.Delete(ctx, "user:42")
```

**Rust**

```rust
use podcache::{Options, PodCache, Ttl};

let cache = PodCache::open(Options::new("256mb"))?;

let ttl = Ttl::After(Duration::from_secs(60));
let user = cache.get_or_load("user:42", ttl, || load_user(42))?; // bytes
cache.delete(&["user:42"])?;
```

### The rules that matter

1. **After a database write, call `delete`, not `set`.** `set` only changes this pod,
   so the others would keep the old value.
2. **Give anything that can change a TTL.** It is your safety net if a delete is ever
   missed. Without a TTL, a key stays until it is deleted or evicted.
3. **Treat everything in the cache as disposable.** It is gone when the pod restarts.

### Everything you can do

These are the Python names. The other clients have the same methods in their own style.

| Method | What it does |
|---|---|
| `get_or_load(key, loader, ttl)` | Returns the value, loading it if it is missing |
| `get(key)`, `get_many(keys)` | Reads; a miss if the cache is down |
| `set(key, value, ttl)` | Stores a value in this pod |
| `delete(*keys)` | Removes keys in every pod; raises an error if it cannot |
| `incr(key, by, ttl)` | A counter in this pod |
| `expire(key, ttl)`, `ttl(key)` | Changes or reads the time left |
| `stats()` | Hits, misses, evictions, memory and more |
| `flush()` | Empties this pod's cache |

## How it works

```mermaid
flowchart LR
  subgraph A["Pod A"]
    direction LR
    A1[worker 1] & A2[worker 2] & A3[worker 3] -- Unix socket --> DA[(podcached)]
  end
  subgraph B["Pod B"]
    direction LR
    B1[worker 1] & B2[worker 2] --> DB[(podcached)]
  end
  DA <-- "deleted keys" --> R{{Redis pub/sub}}
  DB <-- "deleted keys" --> R
```

The first worker to open the cache starts the daemon, and the others connect to it. If
several try at once, a file lock picks one.

When a key is missing, the daemon gives one caller a *lease* to load it:

```mermaid
sequenceDiagram
  participant W1 as worker 1
  participant C as podcached
  participant W2 as worker 2
  participant D as database
  W1->>C: user:42?
  C-->>W1: missing, here is the lease
  W2->>C: user:42?
  Note over W2,C: waits
  W1->>D: load user 42
  D-->>W1: the user
  W1->>C: store it, with the lease
  C-->>W2: the user
```

If someone deletes `user:42` while it is being loaded, the lease is cancelled and the
value is not stored. If worker 1 crashes, the lease passes to worker 2.

The protocol is Redis's own wire format, described in [PROTOCOL.md](PROTOCOL.md).

## Several pods

Give every pod the same bus URL, with one channel per app:

```python
cache = PodCache.open(max_memory="256mb", bus_url="redis://redis:6379?channel=orders")
```

Use `rediss://` for TLS and `redis://user:password@host` for a login. Redis only
carries the names of deleted keys, never your data.

Deletes normally arrive within milliseconds. If Redis is down, pods keep serving what
they have. They send missed deletes later, and empty their cache after reconnecting to
be safe. Until then a pod can serve an old value, for as long as its TTL allows.

## Kubernetes

With one container per pod there is nothing to configure: put `podcached` in the image
and open the cache. [examples/kubernetes](examples/kubernetes) has a complete app with
three workers, two replicas and a read-only file system. CI deploys it on every push.

```sh
docker build -t podcache-example -f examples/kubernetes/Dockerfile .
kubectl apply -f examples/kubernetes/deploy.yaml
```

- **Memory:** the daemon counts toward your container's limit. Allow about 1.5 times
  `max_memory` for it, on top of your app.
- **Read-only file system:** mount an `emptyDir` at `/tmp`, where the socket lives.
- **Several containers in one pod:** mount the same `emptyDir` in each and point
  `PODCACHE_SOCKET` into it. If they run as different users, also set
  `PODCACHE_SOCKET_MODE=660` and a shared `fsGroup`.

## Options

Every process in a pod must use the same values for the first four. Otherwise opening
the cache fails with a config mismatch.

| Option | Default | |
|---|---|---|
| `max_memory` | required | Such as `"256mb"` |
| `eviction` | `"lfu"` | `"lfu"` keeps the keys used most often, `"lru"` the most recent |
| `max_item_size` | `"1mb"` | Larger values are returned but not cached |
| `bus_url` | none | Needed for several pods |
| `default_ttl` | none | Used when you do not pass a TTL |
| `op_timeout` | 200 ms | After this, a read counts as a miss |
| `load_wait` | 5 s | How long to wait for another worker's load |
| `max_fallback_loads` | 16 | Loads at once per process when the cache is down |

| Environment variable | |
|---|---|
| `PODCACHE_DAEMON` | Path to `podcached`, if it is not on `PATH` |
| `PODCACHE_SOCKET` | Socket path, default `/tmp/podcache/cache.sock` |
| `PODCACHE_SOCKET_MODE` | Socket permissions, default `600` |
| `PODCACHE_LOG=stderr` | Sends the daemon's messages to the app's output |

## Speed

Measured on a 10-core Apple Silicon Mac, reading a 500-byte value one at a time:

| | Time per `get` |
|---|---|
| Go | 9 µs on average |
| Node | 20 µs median, 44 µs p99 |
| Python | 32 µs median, 41 µs p99 |

With `max_memory` at 256 MB and the cache full, the daemon peaked at 350 to 374 MB.

## Troubleshooting

**Look inside.** Any Redis client works:

```sh
redis-cli -s /tmp/podcache/cache.sock STATS
redis-cli -s /tmp/podcache/cache.sock GET user:42
```

| What you see | What to do |
|---|---|
| `cannot start podcached` | Put it on `PATH` or set `PODCACHE_DAEMON` |
| Config mismatch | Two processes use different options. On a laptop, give each app its own `PODCACHE_SOCKET` |
| The container is OOMKilled | Raise its limit or lower `max_memory` |
| Old data in some pods | Check `bus_connected` in the stats, and that writes call `delete` |
| Anything else | Read `/tmp/podcache/cache.sock.log` |

## Limits

- Counters and the cache itself are per pod, not shared across pods.
- Every process that can open the socket can read every key.
- The Python client is synchronous and the Rust client blocks.
- Redis is the only bus so far.
- There is no Windows support.

## Contributing

Issues and pull requests are welcome. The Go tests build their own daemon, and the
others use the one in `PODCACHE_DAEMON`:

```sh
go build -o bin/podcached ./cmd/podcached
export PODCACHE_DAEMON=$PWD/bin/podcached

go test -race ./...
python3 clients/python/tests/test_podcache.py
(cd clients/node && npm test)
(cd clients/rust && cargo test)
(cd clients/java && mvn test)
```

## Licence

[MIT](LICENSE)
