"""A cache shared by every process in a pod.

    from podcache import PodCache

    cache = PodCache.open(max_memory="256mb")
    user = cache.get_or_load("user:42", lambda: db.get_user(42), ttl=60)
    cache.delete("user:42")  # after a database write

Opening the cache starts the ``podcached`` daemon if it is not running yet.
Instances are thread-safe and survive ``fork``.
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import threading
import time
import weakref
from datetime import timedelta
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple, TypeVar, Union

__all__ = [
    "PodCache",
    "PodCacheError",
    "ConfigMismatch",
    "Unavailable",
    "ServerError",
    "JsonSerializer",
    "RawSerializer",
]

T = TypeVar("T")
Ttl = Union[int, float, timedelta, None]

_PROTOCOL_VERSION = "1"
_MAX_IDLE = 8
_MAX_WAITERS = 64
_RESPAWN_EVERY = 1.0


class PodCacheError(Exception):
    """Base class for all podcache errors."""


class ConfigMismatch(PodCacheError):
    """The running daemon was started with different options."""


class Unavailable(PodCacheError):
    """The daemon could not be reached."""


class ServerError(PodCacheError):
    """The daemon rejected a command."""


class JsonSerializer:
    """Stores values as JSON."""

    def dumps(self, value: Any) -> bytes:
        return json.dumps(value, separators=(",", ":")).encode("utf-8")

    def loads(self, data: bytes) -> Any:
        return json.loads(data)


class RawSerializer:
    """Stores bytes as they are."""

    def dumps(self, value: Any) -> bytes:
        if not isinstance(value, (bytes, bytearray, memoryview)):
            raise TypeError("RawSerializer only stores bytes")
        return bytes(value)

    def loads(self, data: bytes) -> bytes:
        return data


class _Default:
    def __repr__(self) -> str:
        return "<default_ttl>"


_DEFAULT: Any = _Default()


class _Conn:
    def __init__(self, path: str, timeout: float) -> None:
        self.reused = False
        self._sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            self._sock.settimeout(timeout)
            self._sock.connect(path)
            self._file = self._sock.makefile("rb")
        except BaseException:
            self._sock.close()
            raise

    def call(self, args: Iterable[Union[str, bytes]], timeout: float) -> Any:
        parts = [a if isinstance(a, bytes) else a.encode("utf-8") for a in args]
        out = [b"*%d\r\n" % len(parts)]
        for p in parts:
            out += (b"$%d\r\n" % len(p), p, b"\r\n")
        self._sock.settimeout(timeout)
        self._sock.sendall(b"".join(out))
        return self._read()

    def _read(self) -> Any:
        line = self._file.readline()
        if not line.endswith(b"\r\n"):
            raise ConnectionError("connection closed")
        kind, rest = line[:1], line[1:-2]
        if kind == b"+":
            return rest.decode("utf-8")
        if kind == b"-":
            raise ServerError(rest.decode("utf-8", "replace"))
        if kind == b":":
            return int(rest)
        if kind == b"$":
            size = int(rest)
            if size < 0:
                return None
            data = self._file.read(size + 2)
            if len(data) != size + 2:
                raise ConnectionError("connection closed")
            return data[:-2]
        if kind == b"*":
            return [self._read() for _ in range(int(rest))]
        raise ConnectionError("unexpected reply")

    def close(self) -> None:
        for c in (getattr(self, "_file", None), self._sock):
            try:
                if c is not None:
                    c.close()
            except OSError:
                pass


class PodCache:
    """A connection to the pod's cache.

    Every process in the pod must use the same ``max_memory``, ``eviction``,
    ``max_item_size`` and ``bus_url``. TTLs are seconds or a ``timedelta``; leave
    ``ttl`` out to use ``default_ttl``, or pass ``None`` for no expiry.
    """

    def __init__(
        self,
        max_memory: Union[str, int],
        *,
        eviction: str = "lfu",
        max_item_size: Union[str, int] = "1mb",
        bus_url: str = "",
        default_ttl: Ttl = None,
        socket_path: Optional[str] = None,
        daemon_path: Optional[str] = None,
        serializer: Any = None,
        op_timeout: float = 0.2,
        load_wait: float = 5.0,
        start_timeout: float = 5.0,
        max_connections: int = 32,
        max_fallback_loads: int = 16,
    ) -> None:
        self._max_memory = str(max_memory)
        self._eviction = eviction
        self._max_item_size = str(max_item_size)
        self._bus_url = bus_url
        self._default_ttl = default_ttl
        self._path = os.path.abspath(
            socket_path or os.environ.get("PODCACHE_SOCKET") or "/tmp/podcache/cache.sock"
        )
        self._daemon = daemon_path or os.environ.get("PODCACHE_DAEMON") or "podcached"
        self._serializer = serializer or JsonSerializer()
        self._op_timeout = op_timeout
        self._load_wait = load_wait
        self._start_timeout = start_timeout
        self._max_connections = max_connections
        self._max_fallback_loads = max_fallback_loads
        self._closed = False
        self._reset()
        _instances.add(self)
        self._put(self._connect_or_start())

    @classmethod
    def open(cls, max_memory: Union[str, int], **options: Any) -> "PodCache":
        """Connect to the pod's cache, starting it if needed."""
        return cls(max_memory, **options)

    def _reset(self) -> None:
        self._lock = threading.Lock()
        self._idle: List[_Conn] = []
        self._ops = threading.BoundedSemaphore(self._max_connections)
        self._waiters = threading.BoundedSemaphore(_MAX_WAITERS)
        self._loads = threading.BoundedSemaphore(self._max_fallback_loads)
        self._last_spawn = float("-inf")

    def _after_fork(self) -> None:
        # Sockets shared with the parent would mix up replies. Closing our copies
        # does not affect the parent.
        idle = self._idle
        self._reset()
        for c in idle:
            c.close()

    def close(self) -> None:
        """Close the connections. The daemon keeps running for other processes."""
        self._closed = True
        self._drop_idle()

    def __enter__(self) -> "PodCache":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    # Reading and writing

    def get_or_load(self, key: str, loader: Callable[[], T], ttl: Ttl = _DEFAULT) -> T:
        """Return the cached value, or call ``loader`` and cache the result.

        Across the whole pod only one caller loads a key at a time. If the cache
        is down, ``loader`` is called directly. The result may come from the
        serializer, so a tuple can come back as a list with JSON.
        """
        ttl_args = self._ttl_args(ttl)
        kind, payload = self._lease(key)
        if kind == b"HIT":
            return self._serializer.loads(payload)
        if kind == b"LEASE":
            stored = False
            try:
                value = loader()
                data = self._serializer.dumps(value)
                self._quiet("SETLEASE", key, payload, data, *ttl_args)
                stored = True
                return value
            finally:
                if not stored:  # the load failed, let another caller try
                    self._quiet("FREELEASE", key, payload)
        # No cache, or the other load is too slow. Limit how many of these run at
        # once to protect the source.
        with self._loads:
            return loader()

    def get(self, key: str, default: Any = None) -> Any:
        """Return the value, or ``default`` on a miss or if the cache is down."""
        data = self._quiet("GET", key)
        return default if data is None else self._serializer.loads(data)

    def get_many(self, keys: Iterable[str]) -> Dict[str, Any]:
        """Return the keys that were found."""
        names = list(keys)
        if not names:
            return {}
        values = self._quiet("MGET", *names) or []
        return {k: self._serializer.loads(v) for k, v in zip(names, values) if v is not None}

    def set(self, key: str, value: Any, ttl: Ttl = _DEFAULT) -> bool:
        """Store a value in this pod only; after a database write use ``delete``.

        Returns ``False`` if the value was not cached.
        """
        data = self._serializer.dumps(value)
        return self._quiet("SET", key, data, *self._ttl_args(ttl)) == "OK"

    def delete(self, *keys: str) -> None:
        """Remove keys here and in the other pods.

        Unlike reads this raises on failure, because a lost delete leaves old data
        behind.
        """
        if not keys:
            return
        try:
            self._do("DEL", *keys)
        except Unavailable:
            # Bring the daemon back: it also has to tell the other pods.
            self._put(self._connect_or_start())
            self._do("DEL", *keys)

    def incr(self, key: str, by: int = 1, ttl: Ttl = _DEFAULT) -> int:
        """Add to a counter in this pod. ``ttl`` applies when it is created."""
        # Not retried: the first attempt may have been counted.
        return self._do("INCRBY", key, str(by), *self._ttl_args(ttl), retry=False)

    def expire(self, key: str, ttl: Union[int, float, timedelta]) -> bool:
        """Change the time left. Returns ``False`` if the key does not exist."""
        return self._do("PEXPIRE", key, str(_millis(ttl))) == 1

    def ttl(self, key: str) -> Optional[float]:
        """Return the seconds left, or ``None`` if the key never expires.

        Raises ``KeyError`` if the key does not exist.
        """
        ms = self._do("PTTL", key)
        if ms == -2:
            raise KeyError(key)
        return None if ms == -1 else ms / 1000

    def flush(self) -> None:
        """Empty this pod's cache."""
        self._do("FLUSH")

    def stats(self) -> Dict[str, int]:
        """Return the daemon's counters."""
        out = {}
        for line in self._do("STATS").decode("utf-8").splitlines():
            name, sep, value = line.partition(":")
            if sep:
                out[name] = int(value)
        return out

    # Internals

    def _ttl_args(self, ttl: Ttl) -> Tuple[str, ...]:
        if ttl is _DEFAULT:
            ttl = self._default_ttl
        if ttl is None:
            return ()
        ms = _millis(ttl)
        if ms <= 0:
            raise ValueError("ttl must be positive, or None for no expiry")
        return ("PX", str(ms))

    def _lease(self, key: str) -> Tuple[bytes, Any]:
        """Return HIT and a value, LEASE and a token, or b"" to load directly."""
        reply = self._quiet("GETLEASE", key, "0")
        if reply and reply[0] == b"TIMEOUT":
            # Somebody is loading it. Waiting uses its own slots, so that waiting
            # callers can never block the one that has to store the value.
            if not self._waiters.acquire(blocking=False):
                return b"", None
            try:
                wait = str(int(self._load_wait * 1000))
                reply = self._round_trip(
                    ("GETLEASE", key, wait), self._load_wait + self._op_timeout, True
                )
            except PodCacheError:
                reply = None
            finally:
                self._waiters.release()
        if not reply or len(reply) < 2:
            return b"", None
        return reply[0], reply[1]

    def _quiet(self, *args: Union[str, bytes]) -> Any:
        """Run a command, treating a broken cache like a miss."""
        try:
            return self._do(*args)
        except PodCacheError:
            return None

    def _do(self, *args: Union[str, bytes], retry: bool = True) -> Any:
        slots = self._ops
        if not slots.acquire(timeout=self._op_timeout):
            raise Unavailable("all connections are busy")
        try:
            return self._round_trip(args, self._op_timeout, retry)
        finally:
            slots.release()

    def _round_trip(self, args: Iterable[Union[str, bytes]], timeout: float, retry: bool) -> Any:
        while True:
            conn = self._get()
            try:
                reply = conn.call(args, timeout)
            except ServerError:
                self._put(conn)
                raise
            except socket.timeout as e:
                conn.close()
                raise Unavailable("timed out") from e
            except (OSError, ValueError) as e:
                conn.close()
                # A reused connection may belong to a daemon that is gone. Then
                # the other idle ones do too: drop them and try a new one.
                if conn.reused:
                    self._drop_idle()
                    if retry:
                        continue
                raise Unavailable(str(e)) from e
            except BaseException:
                conn.close()  # interrupted half way, the stream is unusable
                raise
            self._put(conn)
            return reply

    def _get(self) -> _Conn:
        if self._closed:
            raise Unavailable("the cache is closed")
        with self._lock:
            if self._idle:
                conn = self._idle.pop()
                conn.reused = True
                return conn
        try:
            return self._connect()
        except Unavailable:
            # Start a new daemon, but do not make this caller wait for it.
            try:
                self._spawn()
            except Unavailable:
                pass
            raise

    def _put(self, conn: _Conn) -> None:
        with self._lock:
            if not self._closed and len(self._idle) < _MAX_IDLE:
                self._idle.append(conn)
                return
        conn.close()

    def _drop_idle(self) -> None:
        with self._lock:
            idle, self._idle = self._idle, []
        for c in idle:
            c.close()

    def _connect(self) -> _Conn:
        try:
            conn = _Conn(self._path, self._op_timeout)
        except OSError as e:
            raise Unavailable(f"cannot connect to {self._path}: {e}") from e
        try:
            conn.call(
                (
                    "OPEN",
                    _PROTOCOL_VERSION,
                    self._max_memory,
                    self._eviction,
                    self._max_item_size,
                    self._bus_url,
                ),
                max(self._op_timeout, 1.0),
            )
        except ServerError as e:
            conn.close()
            raise ConfigMismatch(str(e)) from None
        except (OSError, ValueError) as e:
            conn.close()
            raise Unavailable(str(e)) from e
        except BaseException:
            conn.close()
            raise
        return conn

    def _connect_or_start(self) -> _Conn:
        deadline = time.monotonic() + self._start_timeout
        while True:
            try:
                return self._connect()
            except Unavailable:
                self._spawn()
                if time.monotonic() > deadline:
                    raise
            time.sleep(0.02)

    def _spawn(self) -> None:
        """Start a daemon at most once per second. Extra ones exit by themselves."""
        with self._lock:
            now = time.monotonic()
            if self._closed or now - self._last_spawn < _RESPAWN_EVERY:
                return
            self._last_spawn = now
        try:
            process = subprocess.Popen(
                [
                    self._daemon,
                    "--socket", self._path,
                    "--max-memory", self._max_memory,
                    "--eviction", self._eviction,
                    "--max-item-size", self._max_item_size,
                ],
                env={**os.environ, "PODCACHE_BUS_URL": self._bus_url},
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                start_new_session=True,
            )
        except OSError as e:
            raise Unavailable(f"cannot start {self._daemon}: {e}") from e
        # Collect the exit status, so that it does not stay behind as a zombie.
        threading.Thread(target=process.wait, name="podcached-wait", daemon=True).start()


def _millis(ttl: Union[int, float, timedelta]) -> int:
    seconds = ttl.total_seconds() if isinstance(ttl, timedelta) else ttl
    ms = int(seconds * 1000)
    return 1 if ms == 0 and seconds > 0 else ms


_instances: "weakref.WeakSet[PodCache]" = weakref.WeakSet()


def _reset_after_fork() -> None:
    for cache in list(_instances):
        cache._after_fork()


os.register_at_fork(after_in_child=_reset_after_fork)
