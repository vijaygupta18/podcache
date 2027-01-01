//! A cache shared by every process in a pod.
//!
//! ```no_run
//! use podcache::{Options, PodCache, Ttl};
//! use std::time::Duration;
//!
//! # fn load_user() -> Result<Vec<u8>, std::io::Error> { Ok(vec![]) }
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let cache = PodCache::open(Options::new("256mb"))?;
//! let ttl = Ttl::After(Duration::from_secs(60));
//! let user = cache.get_or_load("user:42", ttl, || load_user())?;
//! cache.delete(&["user:42"])?; // after a database write
//! # Ok(())
//! # }
//! ```
//!
//! Values are bytes; use serde or anything else to encode them. Calls block, so in
//! async code run them with something like `spawn_blocking`.

use std::collections::HashMap;
use std::fmt;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

const PROTOCOL_VERSION: &str = "1";
const MAX_IDLE: usize = 8;
const MAX_WAITERS: usize = 64;
const RESPAWN_EVERY: Duration = Duration::from_secs(1);

/// Errors from the cache itself.
#[derive(Debug)]
pub enum Error {
    /// The running daemon was started with different options.
    ConfigMismatch(String),
    /// The daemon could not be reached.
    Unavailable(String),
    /// The daemon rejected a command.
    Server(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::ConfigMismatch(m) => write!(f, "podcache config mismatch: {m}"),
            Error::Unavailable(m) => write!(f, "podcache unavailable: {m}"),
            Error::Server(m) => write!(f, "podcache: {m}"),
        }
    }
}

impl std::error::Error for Error {}

/// How long to keep a value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ttl {
    /// Use [`Options::default_ttl`].
    Default,
    /// Keep it until it is deleted or evicted.
    Never,
    /// Expire after this long.
    After(Duration),
}

/// Settings for [`PodCache::open`]. Every process in the pod must use the same
/// `max_memory`, `eviction`, `max_item_size` and `bus_url`.
#[derive(Clone)]
pub struct Options {
    /// Such as "256mb".
    pub max_memory: String,
    /// "lfu" (default) or "lru".
    pub eviction: String,
    /// Default "1mb".
    pub max_item_size: String,
    /// Such as `redis://host:6379?channel=orders`. Empty for a single pod.
    pub bus_url: String,
    /// Used for [`Ttl::Default`]. `None` (default) means no expiry.
    pub default_ttl: Option<Duration>,
    /// Default `$PODCACHE_SOCKET` or `/tmp/podcache/cache.sock`.
    pub socket_path: PathBuf,
    /// Default `$PODCACHE_DAEMON` or `podcached` on `PATH`.
    pub daemon_path: PathBuf,
    /// Default 200ms.
    pub op_timeout: Duration,
    /// How long to wait for another caller's load. Default 5s.
    pub load_wait: Duration,
    /// Default 5s.
    pub start_timeout: Duration,
    /// Default 32.
    pub max_connections: usize,
    /// Loads at once when the cache cannot be used. Default 16.
    pub max_fallback_loads: usize,
}

impl Options {
    /// Returns the defaults with the given memory limit.
    pub fn new(max_memory: impl Into<String>) -> Self {
        let env = |name: &str, default: &str| {
            std::env::var_os(name)
                .filter(|v| !v.is_empty())
                .map_or_else(|| PathBuf::from(default), PathBuf::from)
        };
        Options {
            max_memory: max_memory.into(),
            eviction: "lfu".into(),
            max_item_size: "1mb".into(),
            bus_url: String::new(),
            default_ttl: None,
            socket_path: env("PODCACHE_SOCKET", "/tmp/podcache/cache.sock"),
            daemon_path: env("PODCACHE_DAEMON", "podcached"),
            op_timeout: Duration::from_millis(200),
            load_wait: Duration::from_secs(5),
            start_timeout: Duration::from_secs(5),
            max_connections: 32,
            max_fallback_loads: 16,
        }
    }
}

/// A handle to the pod's cache. Cloning is cheap and clones share connections.
#[derive(Clone)]
pub struct PodCache {
    inner: Arc<Inner>,
}

struct Inner {
    opt: Options,
    state: Mutex<State>,
    ops: Semaphore,
    waiters: Semaphore,
    loads: Semaphore,
}

#[derive(Default)]
struct State {
    idle: Vec<Conn>,
    last_spawn: Option<Instant>,
}

enum Lease {
    Hit(Vec<u8>),
    Granted(Vec<u8>),
    Direct,
}

/// Gives the lease back if the load fails or panics, so another caller can try.
struct LeaseGuard<'a> {
    cache: &'a PodCache,
    key: &'a str,
    token: Vec<u8>,
    armed: bool,
}

impl Drop for LeaseGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let args: [&[u8]; 3] = [b"FREELEASE", self.key.as_bytes(), &self.token];
            let _ = self.cache.run(&args, true);
        }
    }
}

impl PodCache {
    /// Connects to the pod's cache, starting it if needed.
    pub fn open(options: Options) -> Result<Self, Error> {
        let mut opt = options;
        if opt.socket_path.is_relative() {
            let cwd = std::env::current_dir().map_err(unavailable)?;
            opt.socket_path = cwd.join(&opt.socket_path);
        }
        let cache = PodCache {
            inner: Arc::new(Inner {
                ops: Semaphore::new(opt.max_connections),
                waiters: Semaphore::new(MAX_WAITERS),
                loads: Semaphore::new(opt.max_fallback_loads),
                state: Mutex::new(State::default()),
                opt,
            }),
        };
        let conn = cache.connect_or_start()?;
        cache.put(conn);
        Ok(cache)
    }

    /// Returns the cached value, or calls `loader` and caches the result.
    ///
    /// Across the whole pod only one caller loads a key at a time. If the cache is
    /// down, `loader` is called directly, so the only errors are the loader's own.
    pub fn get_or_load<E, F>(&self, key: &str, ttl: Ttl, loader: F) -> Result<Vec<u8>, E>
    where
        F: FnOnce() -> Result<Vec<u8>, E>,
    {
        match self.lease(key) {
            Lease::Hit(value) => Ok(value),
            Lease::Granted(token) => {
                let mut guard = LeaseGuard { cache: self, key, token, armed: true };
                let value = loader()?;
                let ms = self.ttl_ms(ttl);
                let mut args: Vec<&[u8]> = vec![b"SETLEASE", key.as_bytes(), &guard.token, &value];
                push_ttl(&mut args, &ms);
                let _ = self.run(&args, true);
                guard.armed = false;
                Ok(value)
            }
            Lease::Direct => {
                // No cache, or the other load is too slow. Limit how many of these
                // run at once to protect the source.
                let _slot = self.inner.loads.acquire();
                loader()
            }
        }
    }

    /// Returns `None` on a miss or if the cache is down.
    pub fn get(&self, key: &str) -> Option<Vec<u8>> {
        match self.run(&[b"GET", key.as_bytes()], true) {
            Ok(Reply::Bulk(value)) => Some(value),
            _ => None,
        }
    }

    /// Returns the keys that were found.
    pub fn get_many(&self, keys: &[&str]) -> HashMap<String, Vec<u8>> {
        let mut found = HashMap::new();
        if keys.is_empty() {
            return found;
        }
        let mut args: Vec<&[u8]> = vec![b"MGET"];
        args.extend(keys.iter().map(|k| k.as_bytes()));
        if let Ok(Reply::Array(values)) = self.run(&args, true) {
            for (key, value) in keys.iter().zip(values) {
                if let Reply::Bulk(value) = value {
                    found.insert((*key).to_owned(), value);
                }
            }
        }
        found
    }

    /// Stores a value in this pod only; after a database write use [`delete`].
    /// Returns `false` if the value was not cached.
    ///
    /// [`delete`]: PodCache::delete
    pub fn set(&self, key: &str, value: &[u8], ttl: Ttl) -> bool {
        let ms = self.ttl_ms(ttl);
        let mut args: Vec<&[u8]> = vec![b"SET", key.as_bytes(), value];
        push_ttl(&mut args, &ms);
        matches!(self.run(&args, true), Ok(Reply::Simple(s)) if s == "OK")
    }

    /// Removes keys here and in the other pods. Unlike reads it reports failures,
    /// because a lost delete leaves old data behind.
    pub fn delete(&self, keys: &[&str]) -> Result<(), Error> {
        if keys.is_empty() {
            return Ok(());
        }
        let mut args: Vec<&[u8]> = vec![b"DEL"];
        args.extend(keys.iter().map(|k| k.as_bytes()));
        match self.run(&args, true) {
            Err(Error::Unavailable(_)) => {
                // Bring the daemon back: it also has to tell the other pods.
                let conn = self.connect_or_start()?;
                self.put(conn);
                self.run(&args, true).map(drop)
            }
            other => other.map(drop),
        }
    }

    /// Adds to a counter in this pod. `ttl` applies when the key is created.
    pub fn incr(&self, key: &str, by: i64, ttl: Ttl) -> Result<i64, Error> {
        let by = by.to_string();
        let ms = self.ttl_ms(ttl);
        let mut args: Vec<&[u8]> = vec![b"INCRBY", key.as_bytes(), by.as_bytes()];
        push_ttl(&mut args, &ms);
        // Not retried: the first attempt may have been counted.
        self.run(&args, false)?.into_int()
    }

    /// Changes the time left. Returns `false` if the key does not exist.
    pub fn expire(&self, key: &str, ttl: Duration) -> Result<bool, Error> {
        let ms = millis(ttl);
        let args: [&[u8]; 3] = [b"PEXPIRE", key.as_bytes(), ms.as_bytes()];
        Ok(self.run(&args, true)?.into_int()? == 1)
    }

    /// Returns `None` if there is no such key, otherwise [`Ttl::Never`] or
    /// [`Ttl::After`] with the time left.
    pub fn ttl(&self, key: &str) -> Result<Option<Ttl>, Error> {
        Ok(match self.run(&[b"PTTL", key.as_bytes()], true)?.into_int()? {
            -2 => None,
            -1 => Some(Ttl::Never),
            ms => Some(Ttl::After(Duration::from_millis(ms.max(0) as u64))),
        })
    }

    /// Empties this pod's cache.
    pub fn flush(&self) -> Result<(), Error> {
        self.run(&[b"FLUSH"], true).map(drop)
    }

    /// Returns the daemon's counters.
    pub fn stats(&self) -> Result<HashMap<String, i64>, Error> {
        let Reply::Bulk(text) = self.run(&[b"STATS"], true)? else {
            return Err(Error::Unavailable("unexpected reply".into()));
        };
        Ok(String::from_utf8_lossy(&text)
            .lines()
            .filter_map(|line| {
                let (name, value) = line.split_once(':')?;
                Some((name.to_owned(), value.parse().ok()?))
            })
            .collect())
    }

    fn ttl_ms(&self, ttl: Ttl) -> Option<String> {
        match ttl {
            Ttl::Default => self.inner.opt.default_ttl.map(millis),
            Ttl::Never => None,
            Ttl::After(d) => Some(millis(d)),
        }
    }

    fn lease(&self, key: &str) -> Lease {
        let reply = self.run(&[b"GETLEASE", key.as_bytes(), b"0"], true);
        match parse_lease(reply) {
            Some(lease) => lease,
            None => {
                // Somebody is loading it. Waiting uses its own slots, so that waiting
                // callers can never block the one that has to store the value.
                let Some(_slot) = self.inner.waiters.try_acquire() else {
                    return Lease::Direct;
                };
                let opt = &self.inner.opt;
                let wait = opt.load_wait.as_millis().to_string();
                let args: [&[u8]; 3] = [b"GETLEASE", key.as_bytes(), wait.as_bytes()];
                let reply = self.round_trip(&args, opt.load_wait + opt.op_timeout, true);
                parse_lease(reply).unwrap_or(Lease::Direct)
            }
        }
    }

    /// Runs a command within `op_timeout`, using one of the normal slots.
    fn run(&self, args: &[&[u8]], retry: bool) -> Result<Reply, Error> {
        let timeout = self.inner.opt.op_timeout;
        let _slot = self
            .inner
            .ops
            .acquire_timeout(timeout)
            .ok_or_else(|| Error::Unavailable("all connections are busy".into()))?;
        self.round_trip(args, timeout, retry)
    }

    fn round_trip(&self, args: &[&[u8]], timeout: Duration, retry: bool) -> Result<Reply, Error> {
        loop {
            let mut conn = self.get_conn()?;
            match conn.call(args, timeout) {
                Ok(Reply::Error(message)) => {
                    self.put(conn);
                    return Err(Error::Server(message));
                }
                Ok(reply) => {
                    self.put(conn);
                    return Ok(reply);
                }
                Err(e) => {
                    let timed_out =
                        matches!(e.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut);
                    if timed_out || !conn.reused {
                        return Err(unavailable(e));
                    }
                    // A reused connection may belong to a daemon that is gone. Then
                    // the other idle ones do too: drop them and try a new one.
                    self.state().idle.clear();
                    if !retry {
                        return Err(unavailable(e));
                    }
                }
            }
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        lock(&self.inner.state)
    }

    fn get_conn(&self) -> Result<Conn, Error> {
        let idle = self.state().idle.pop();
        if let Some(mut conn) = idle {
            conn.reused = true;
            return Ok(conn);
        }
        let result = self.connect();
        if let Err(Error::Unavailable(_)) = &result {
            // Start a new daemon, but do not make this caller wait for it.
            let _ = self.spawn();
        }
        result
    }

    fn put(&self, conn: Conn) {
        let mut state = self.state();
        if state.idle.len() < MAX_IDLE {
            state.idle.push(conn);
        }
    }

    fn connect(&self) -> Result<Conn, Error> {
        let opt = &self.inner.opt;
        let stream = UnixStream::connect(&opt.socket_path).map_err(|e| {
            Error::Unavailable(format!("cannot connect to {}: {e}", opt.socket_path.display()))
        })?;
        let mut conn = Conn { stream: BufReader::new(stream), reused: false };
        let args: [&[u8]; 6] = [
            b"OPEN",
            PROTOCOL_VERSION.as_bytes(),
            opt.max_memory.as_bytes(),
            opt.eviction.as_bytes(),
            opt.max_item_size.as_bytes(),
            opt.bus_url.as_bytes(),
        ];
        match conn.call(&args, opt.op_timeout.max(Duration::from_secs(1))) {
            Ok(Reply::Error(message)) => Err(Error::ConfigMismatch(message)),
            Ok(_) => Ok(conn),
            Err(e) => Err(unavailable(e)),
        }
    }

    fn connect_or_start(&self) -> Result<Conn, Error> {
        let deadline = Instant::now() + self.inner.opt.start_timeout;
        loop {
            match self.connect() {
                Err(Error::Unavailable(message)) => {
                    self.spawn()?;
                    if Instant::now() > deadline {
                        return Err(Error::Unavailable(message));
                    }
                }
                other => return other,
            }
            thread::sleep(Duration::from_millis(20));
        }
    }

    /// Starts a daemon at most once per second. Extra ones exit by themselves.
    fn spawn(&self) -> Result<(), Error> {
        {
            let mut state = self.state();
            if state.last_spawn.is_some_and(|t| t.elapsed() < RESPAWN_EVERY) {
                return Ok(());
            }
            state.last_spawn = Some(Instant::now());
        }
        let opt = &self.inner.opt;
        // The daemon moves itself into its own session.
        let mut child = Command::new(&opt.daemon_path)
            .arg("--socket")
            .arg(&opt.socket_path)
            .args(["--max-memory", &opt.max_memory])
            .args(["--eviction", &opt.eviction])
            .args(["--max-item-size", &opt.max_item_size])
            .env("PODCACHE_BUS_URL", &opt.bus_url)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .spawn()
            .map_err(|e| {
                Error::Unavailable(format!("cannot start {}: {e}", opt.daemon_path.display()))
            })?;
        // Collect the exit status, so that it does not stay behind as a zombie.
        thread::spawn(move || {
            let _ = child.wait();
        });
        Ok(())
    }
}

/// Returns `None` if somebody else is still loading the key.
fn parse_lease(reply: Result<Reply, Error>) -> Option<Lease> {
    let Ok(Reply::Array(parts)) = reply else {
        return Some(Lease::Direct);
    };
    let mut parts = parts.into_iter();
    match (parts.next(), parts.next()) {
        (Some(Reply::Bulk(kind)), Some(Reply::Bulk(value))) if kind == b"HIT" => {
            Some(Lease::Hit(value))
        }
        (Some(Reply::Bulk(kind)), Some(Reply::Bulk(token))) if kind == b"LEASE" => {
            Some(Lease::Granted(token))
        }
        (Some(Reply::Bulk(kind)), None) if kind == b"TIMEOUT" => None,
        _ => Some(Lease::Direct),
    }
}

fn push_ttl<'a>(args: &mut Vec<&'a [u8]>, ms: &'a Option<String>) {
    if let Some(ms) = ms {
        args.push(b"PX");
        args.push(ms.as_bytes());
    }
}

fn millis(d: Duration) -> String {
    d.as_millis().max(1).to_string()
}

fn unavailable(e: io::Error) -> Error {
    Error::Unavailable(e.to_string())
}

/// Our locks only guard simple data that is valid even after a panic.
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

enum Reply {
    Simple(String),
    Error(String),
    Int(i64),
    Bulk(Vec<u8>),
    Array(Vec<Reply>),
    Nil,
}

impl Reply {
    fn into_int(self) -> Result<i64, Error> {
        match self {
            Reply::Int(n) => Ok(n),
            _ => Err(Error::Unavailable("unexpected reply".into())),
        }
    }
}

struct Conn {
    stream: BufReader<UnixStream>,
    reused: bool,
}

impl Conn {
    fn call(&mut self, args: &[&[u8]], timeout: Duration) -> io::Result<Reply> {
        let timeout = Some(timeout.max(Duration::from_millis(1)));
        let socket = self.stream.get_mut();
        socket.set_read_timeout(timeout)?;
        socket.set_write_timeout(timeout)?;

        let size = args.iter().map(|a| a.len() + 32).sum::<usize>() + 32;
        let mut out = Vec::with_capacity(size);
        write!(out, "*{}\r\n", args.len())?;
        for arg in args {
            write!(out, "${}\r\n", arg.len())?;
            out.extend_from_slice(arg);
            out.extend_from_slice(b"\r\n");
        }
        socket.write_all(&out)?;
        self.read()
    }

    fn read(&mut self) -> io::Result<Reply> {
        let mut line = Vec::new();
        self.stream.read_until(b'\n', &mut line)?;
        if !line.ends_with(b"\r\n") {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        line.truncate(line.len() - 2);
        let Some((&kind, rest)) = line.split_first() else {
            return Err(bad_reply());
        };
        let text = std::str::from_utf8(rest).map_err(|_| bad_reply())?;
        let number = || text.parse::<i64>().map_err(|_| bad_reply());
        Ok(match kind {
            b'+' => Reply::Simple(text.to_owned()),
            b'-' => Reply::Error(text.to_owned()),
            b':' => Reply::Int(number()?),
            b'$' => match usize::try_from(number()?) {
                Err(_) => Reply::Nil,
                Ok(size) => {
                    let mut data = vec![0; size];
                    self.stream.read_exact(&mut data)?;
                    self.stream.read_exact(&mut [0; 2])?;
                    Reply::Bulk(data)
                }
            },
            b'*' => {
                let count = number()?.max(0);
                let mut items = Vec::new();
                for _ in 0..count {
                    items.push(self.read()?);
                }
                Reply::Array(items)
            }
            _ => return Err(bad_reply()),
        })
    }
}

fn bad_reply() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "unexpected reply from the daemon")
}

struct Semaphore {
    free: Mutex<usize>,
    released: Condvar,
}

struct Permit<'a>(&'a Semaphore);

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        *lock(&self.0.free) += 1;
        self.0.released.notify_one();
    }
}

impl Semaphore {
    fn new(permits: usize) -> Self {
        Semaphore { free: Mutex::new(permits.max(1)), released: Condvar::new() }
    }

    fn try_acquire(&self) -> Option<Permit<'_>> {
        let mut free = lock(&self.free);
        if *free == 0 {
            return None;
        }
        *free -= 1;
        Some(Permit(self))
    }

    fn acquire(&self) -> Permit<'_> {
        let mut free = lock(&self.free);
        while *free == 0 {
            free = self.released.wait(free).unwrap_or_else(PoisonError::into_inner);
        }
        *free -= 1;
        Permit(self)
    }

    fn acquire_timeout(&self, timeout: Duration) -> Option<Permit<'_>> {
        let guard = lock(&self.free);
        let (mut free, _) = self
            .released
            .wait_timeout_while(guard, timeout, |free| *free == 0)
            .unwrap_or_else(PoisonError::into_inner);
        if *free == 0 {
            return None;
        }
        *free -= 1;
        Some(Permit(self))
    }
}
