# podcache protocol, version 1

This is the contract between the daemon and every client library. Requests and
replies use the Redis wire format (RESP2) over a Unix socket, so
`redis-cli -s /tmp/podcache/cache.sock` works for debugging.

## Commands

| Command | Reply |
|---|---|
| `OPEN version maxMemory eviction maxItemSize busURL` | `OK`, or an error starting with `CONFIGMISMATCH` |
| `PING` | `PONG` |
| `GET key` | value or nil |
| `MGET key [key ...]` | array of values and nils |
| `SET key value [EX seconds \| PX ms]` | `OK`, or `SKIPPED` if the value is too big |
| `DEL key [key ...]` | how many existed here; always sent to other pods |
| `INCRBY key n [EX seconds \| PX ms]` | new value; the TTL applies only on creation |
| `EXPIRE key seconds`, `PEXPIRE key ms` | 1, or 0 if there is no such key |
| `TTL key`, `PTTL key` | time left; -1 for no expiry, -2 for no such key |
| `GETLEASE key waitMs` | `[HIT, value]`, `[LEASE, token]` or `[TIMEOUT]` |
| `SETLEASE key token value [EX seconds \| PX ms]` | `OK`, `STALE` or `SKIPPED` |
| `FREELEASE key token` | 1, or 0 if the lease was already gone |
| `STATS` | lines of `name:value` |
| `FLUSH` | `OK`; clears this pod only |

Keys are 1 byte to 64kb. Without `EX` or `PX` a key never expires.

`SET` and `SETLEASE` that are `SKIPPED` still remove the previous value, because it
is out of date. `SETLEASE` takes up to 10% off the TTL at random, so that keys
loaded together do not expire together.

## Leases

`GETLEASE` on a missing key gives one caller a lease, and the others wait up to
`waitMs`. A lease ends when:

- the holder calls `SETLEASE`; waiting callers get the value directly
- the holder calls `FREELEASE`, or its `GETLEASE` connection closes; the next
  caller gets a lease
- the key is deleted or flushed; the holder's `SETLEASE` then answers `STALE`
- the key is set some other way; waiting callers get that value
- `--lease-ttl` passes (30s by default) and another caller asks

## Rules for clients

1. Send `OPEN` first on every connection. Treat an error reply as a fatal
   configuration mistake.
2. If connecting fails, start `podcached` with the same settings, at most once per
   second. There is no need to lock: extra daemons exit by themselves. Pass the bus
   URL in `PODCACHE_BUS_URL`, not as an argument.
3. Ask with `GETLEASE key 0` first. Only if that returns `TIMEOUT`, wait on a
   connection that does not take capacity from other commands. Otherwise waiting
   callers could block the `SETLEASE` they are waiting for.
4. If the cache fails, reads are misses and `getOrLoad` calls the loader directly,
   with a limit on how many run at once.
5. `DEL` must report failure to the caller after one attempt to restart the daemon.
6. Retry once if a reused connection turns out to be dead, except for `INCRBY`.
