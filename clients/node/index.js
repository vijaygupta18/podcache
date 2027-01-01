// A cache shared by every process in a pod.
//
//   const cache = await PodCache.open({ maxMemory: "256mb" });
//   const user = await cache.getOrLoad("user:42", () => db.getUser(42), { ttlMs: 60_000 });
//   await cache.delete("user:42"); // after a database write

import { spawn } from "node:child_process";
import net from "node:net";
import path from "node:path";
import { setTimeout as sleep } from "node:timers/promises";

const PROTOCOL_VERSION = "1";
const MAX_WAITERS = 64;
const RESPAWN_EVERY_MS = 1000;
const CRLF = Buffer.from("\r\n");

export class PodCacheError extends Error {
  constructor(message, options) {
    super(message, options);
    this.name = new.target.name;
  }
}
export class ConfigMismatchError extends PodCacheError {}
export class UnavailableError extends PodCacheError {}
export class ServerError extends PodCacheError {}

const jsonSerializer = {
  encode(value) {
    const text = JSON.stringify(value);
    if (text === undefined) {
      throw new TypeError("undefined cannot be cached, use null instead");
    }
    return Buffer.from(text);
  },
  decode: (data) => JSON.parse(data.toString("utf8")),
};

/** Parses one reply at `pos`. Returns undefined if it has not fully arrived. */
function parse(buf, pos) {
  const end = buf.indexOf(CRLF, pos);
  if (end < 0) return undefined;
  const text = buf.toString("utf8", pos + 1, end);
  const next = end + 2;
  switch (buf[pos]) {
    case 0x2b: // +
      return { value: text, next };
    case 0x2d: // -
      return { value: new ServerError(text), next };
    case 0x3a: // :
      return { value: Number(text), next };
    case 0x24: { // $
      const size = Number(text);
      if (size < 0) return { value: null, next };
      if (buf.length < next + size + 2) return undefined;
      // Copy, so a small value does not keep a large network buffer alive.
      return { value: Buffer.from(buf.subarray(next, next + size)), next: next + size + 2 };
    }
    case 0x2a: { // *
      const value = [];
      let at = next;
      for (let i = Number(text); i > 0; i--) {
        const item = parse(buf, at);
        if (!item) return undefined;
        value.push(item.value);
        at = item.next;
      }
      return { value, next: at };
    }
    default:
      throw new UnavailableError("unexpected reply from the daemon");
  }
}

function encodeCommand(args) {
  const parts = [Buffer.from(`*${args.length}\r\n`)];
  for (const a of args) {
    const b = typeof a === "string" ? Buffer.from(a) : a;
    parts.push(Buffer.from(`$${b.length}\r\n`), b, CRLF);
  }
  return Buffer.concat(parts);
}

/** One socket. Commands are pipelined, and answers arrive in the same order. */
class Connection {
  #socket;
  #queue = [];
  #chunks = [];
  closed = false;
  answered = false;

  static connect(socketPath, timeoutMs) {
    return new Promise((resolve, reject) => {
      const socket = net.createConnection(socketPath);
      const fail = (cause) => {
        clearTimeout(timer);
        socket.destroy();
        reject(new UnavailableError(`cannot connect to ${socketPath}: ${cause.message}`, { cause }));
      };
      const timer = setTimeout(() => fail(new Error("timed out")), timeoutMs);
      socket.once("error", fail);
      socket.once("connect", () => {
        clearTimeout(timer);
        socket.off("error", fail);
        resolve(new Connection(socket));
      });
    });
  }

  constructor(socket) {
    this.#socket = socket;
    socket.on("data", (chunk) => this.#onData(chunk));
    socket.on("error", (e) => this.#fail(e));
    socket.on("close", () => this.#fail(new Error("connection closed")));
    socket.unref(); // an idle cache must not keep the process running
  }

  call(args, timeoutMs) {
    if (this.closed) return Promise.reject(new UnavailableError("connection closed"));
    return new Promise((resolve, reject) => {
      const request = { resolve, reject, timer: undefined, done: false };
      request.timer = setTimeout(() => {
        // If the event loop was blocked, the answer may already be waiting. Let
        // pending input be handled before giving up.
        setImmediate(() => {
          if (!request.done) this.#fail(new Error("timed out"), true);
        });
      }, timeoutMs);
      this.#queue.push(request);
      this.#socket.ref();
      this.#socket.write(encodeCommand(args));
    });
  }

  close() {
    this.#fail(new Error("the cache is closed"));
  }

  #onData(chunk) {
    this.#chunks.push(chunk);
    let buf = this.#chunks.length === 1 ? chunk : Buffer.concat(this.#chunks);
    try {
      let pos = 0;
      while (pos < buf.length) {
        const reply = parse(buf, pos);
        if (!reply) break;
        pos = reply.next;
        const request = this.#queue.shift();
        if (!request) throw new UnavailableError("unexpected reply from the daemon");
        request.done = true;
        this.answered = true;
        clearTimeout(request.timer);
        if (reply.value instanceof ServerError) request.reject(reply.value);
        else request.resolve(reply.value);
      }
      buf = buf.subarray(pos);
    } catch (e) {
      this.#fail(e);
      return;
    }
    this.#chunks = buf.length > 0 ? [buf] : [];
    if (this.#queue.length === 0) this.#socket.unref();
  }

  #fail(cause, timedOut = false) {
    if (this.closed) return;
    this.closed = true;
    this.#socket.destroy();
    const error = new UnavailableError(cause.message, { cause });
    error.timedOut = timedOut;
    for (const request of this.#queue.splice(0)) {
      request.done = true;
      clearTimeout(request.timer);
      request.reject(error);
    }
  }
}

/** Limits how many async tasks run at once. */
class Limiter {
  #free;
  #waiting = [];

  constructor(limit) {
    this.#free = limit;
  }

  async run(task) {
    if (this.#free > 0) this.#free--;
    else await new Promise((resolve) => this.#waiting.push(resolve));
    try {
      return await task();
    } finally {
      const next = this.#waiting.shift();
      if (next) next(); // hand our slot over
      else this.#free++;
    }
  }
}

export class PodCache {
  #opt;
  #main; // promise of the shared connection
  #waitConns = new Set();
  #idleWaitConns = [];
  #loads;
  #inflight = new Map();
  #lastSpawn = -Infinity;
  #spawnError;
  #closed = false;

  static async open(options) {
    const cache = new PodCache(options);
    await cache.#connectOrStart();
    return cache;
  }

  constructor(options) {
    if (!options?.maxMemory) throw new TypeError('maxMemory is required, such as "256mb"');
    this.#opt = {
      maxMemory: String(options.maxMemory),
      eviction: options.eviction ?? "lfu",
      maxItemSize: String(options.maxItemSize ?? "1mb"),
      busUrl: options.busUrl ?? "",
      defaultTtlMs: options.defaultTtlMs ?? null,
      socketPath: path.resolve(
        options.socketPath || process.env.PODCACHE_SOCKET || "/tmp/podcache/cache.sock",
      ),
      daemonPath: options.daemonPath || process.env.PODCACHE_DAEMON || "podcached",
      serializer: options.serializer ?? jsonSerializer,
      opTimeoutMs: options.opTimeoutMs ?? 200,
      loadWaitMs: options.loadWaitMs ?? 5000,
      startTimeoutMs: options.startTimeoutMs ?? 5000,
    };
    this.#loads = new Limiter(options.maxFallbackLoads ?? 16);
  }

  async getOrLoad(key, loader, { ttlMs } = {}) {
    const ttl = this.#ttlArgs(ttlMs);
    // Callers in this process share one request. Each decodes its own copy, so
    // they cannot change each other's objects.
    let pending = this.#inflight.get(key);
    if (!pending) {
      pending = this.#load(key, loader, ttl).finally(() => {
        if (this.#inflight.get(key) === pending) this.#inflight.delete(key);
      });
      this.#inflight.set(key, pending);
    }
    return this.#opt.serializer.decode(await pending);
  }

  async #load(key, loader, ttl) {
    const encode = async () => toBuffer(this.#opt.serializer.encode(await loader()));
    const [kind, payload] = await this.#lease(key);
    if (kind === "HIT") return payload;
    if (kind === "LEASE") {
      let data;
      try {
        data = await encode();
      } catch (e) {
        await this.#quiet(["FREELEASE", key, payload]); // let another caller try
        throw e;
      }
      await this.#quiet(["SETLEASE", key, payload, data, ...ttl]);
      return data;
    }
    // No cache, or the other load is too slow. Limit how many of these run at
    // once to protect the source.
    return this.#loads.run(encode);
  }

  /** Returns HIT and a value, LEASE and a token, or nothing to load directly. */
  async #lease(key) {
    let reply = await this.#quiet(["GETLEASE", key, "0"]);
    if (reply?.[0]?.toString() === "TIMEOUT") reply = await this.#waitForLease(key);
    if (!Array.isArray(reply) || reply.length < 2) return [];
    return [reply[0].toString(), reply[1]];
  }

  /** Waiting blocks a connection, so it must not happen on the shared one. */
  async #waitForLease(key) {
    let conn = this.#idleWaitConns.pop();
    while (conn?.closed) conn = this.#idleWaitConns.pop();
    if (!conn && this.#waitConns.size >= MAX_WAITERS) return undefined;
    const slot = conn ?? {};
    this.#waitConns.add(slot);
    try {
      if (!conn) {
        conn = await this.#connect();
        this.#waitConns.delete(slot);
        this.#waitConns.add(conn);
        if (this.#closed) conn.close();
      }
      const { loadWaitMs, opTimeoutMs } = this.#opt;
      const reply = await conn.call(
        ["GETLEASE", key, String(Math.trunc(loadWaitMs))],
        loadWaitMs + opTimeoutMs,
      );
      this.#idleWaitConns.push(conn);
      return reply;
    } catch (e) {
      if (!(e instanceof PodCacheError)) throw e;
      if (conn?.closed === false) conn.close();
      this.#waitConns.delete(slot);
      this.#waitConns.delete(conn);
      return undefined;
    }
  }

  async get(key) {
    const data = await this.#quiet(["GET", key]);
    return data == null ? undefined : this.#opt.serializer.decode(data);
  }

  async getMany(keys) {
    const found = new Map();
    if (keys.length === 0) return found;
    const values = (await this.#quiet(["MGET", ...keys])) ?? [];
    values.forEach((data, i) => {
      if (data !== null) found.set(keys[i], this.#opt.serializer.decode(data));
    });
    return found;
  }

  async set(key, value, { ttlMs } = {}) {
    const data = toBuffer(this.#opt.serializer.encode(value));
    return (await this.#quiet(["SET", key, data, ...this.#ttlArgs(ttlMs)])) === "OK";
  }

  async delete(...keys) {
    if (keys.length === 0) return;
    // Later getOrLoad calls must not join a load that began before the delete.
    const forget = () => keys.forEach((k) => this.#inflight.delete(k));
    forget();
    try {
      await this.#do(["DEL", ...keys]);
    } catch (e) {
      if (!(e instanceof UnavailableError)) throw e;
      // Bring the daemon back: it also has to tell the other pods.
      await this.#connectOrStart();
      await this.#do(["DEL", ...keys]);
    } finally {
      forget();
    }
  }

  async incr(key, by = 1, { ttlMs } = {}) {
    if (!Number.isSafeInteger(by)) throw new TypeError("by must be an integer");
    // Not retried: the first attempt may have been counted.
    return this.#do(["INCRBY", key, String(by), ...this.#ttlArgs(ttlMs)], false);
  }

  async expire(key, ttlMs) {
    if (!Number.isFinite(ttlMs)) throw new TypeError("ttlMs must be a number");
    return (await this.#do(["PEXPIRE", key, String(Math.ceil(ttlMs))])) === 1;
  }

  async ttl(key) {
    const ms = await this.#do(["PTTL", key]);
    if (ms === -2) return undefined;
    return ms === -1 ? null : ms;
  }

  async flush() {
    this.#inflight.clear();
    await this.#do(["FLUSH"]);
  }

  async stats() {
    const text = (await this.#do(["STATS"])).toString();
    const pairs = text.split("\r\n").filter(Boolean).map((line) => line.split(":"));
    return Object.fromEntries(pairs.map(([name, value]) => [name, Number(value)]));
  }

  close() {
    this.#closed = true;
    this.#main?.then((c) => c.close(), () => {});
    for (const c of this.#waitConns) c.close?.();
    this.#waitConns.clear();
    this.#idleWaitConns = [];
  }

  #ttlArgs(ttlMs = this.#opt.defaultTtlMs) {
    if (ttlMs === null) return [];
    if (!(Number.isFinite(ttlMs) && ttlMs > 0)) {
      throw new RangeError("ttlMs must be positive, or null for no expiry");
    }
    return ["PX", String(Math.ceil(ttlMs))];
  }

  /** Runs a command, treating a broken cache like a miss. */
  async #quiet(args) {
    try {
      return await this.#do(args);
    } catch (e) {
      if (e instanceof PodCacheError) return undefined;
      throw e;
    }
  }

  async #do(args, retry = true) {
    for (;;) {
      const conn = await this.#shared();
      const reused = conn.answered;
      conn.answered = true;
      try {
        return await conn.call(args, this.#opt.opTimeoutMs);
      } catch (e) {
        // A reused connection may belong to a daemon that is gone, so try once
        // more on a new one.
        if (!(e instanceof UnavailableError) || e.timedOut || !reused || !retry) throw e;
        retry = false;
      }
    }
  }

  /** Returns the shared connection, opening it if needed. */
  async #shared() {
    if (this.#closed) throw new UnavailableError("the cache is closed");
    const current = this.#main;
    if (current) {
      const conn = await current.catch(() => undefined);
      if (conn && !conn.closed) return conn;
      if (this.#main === current) this.#main = undefined;
    }
    this.#main ??= this.#connect();
    try {
      return await this.#main;
    } catch (e) {
      // Start a new daemon, but do not make this caller wait for it.
      if (e instanceof UnavailableError) this.#spawn();
      throw e;
    }
  }

  async #connect() {
    const o = this.#opt;
    const conn = await Connection.connect(o.socketPath, o.opTimeoutMs);
    try {
      await conn.call(
        ["OPEN", PROTOCOL_VERSION, o.maxMemory, o.eviction, o.maxItemSize, o.busUrl],
        Math.max(o.opTimeoutMs, 1000),
      );
    } catch (e) {
      conn.close();
      throw e instanceof ServerError ? new ConfigMismatchError(e.message) : e;
    }
    conn.answered = false; // not used for a real command yet
    return conn;
  }

  async #connectOrStart() {
    const deadline = performance.now() + this.#opt.startTimeoutMs;
    for (;;) {
      try {
        await this.#shared(); // starts the daemon if it cannot connect
        return;
      } catch (e) {
        if (!(e instanceof UnavailableError) || this.#closed) throw e;
        if (this.#spawnError) throw this.#spawnError;
        if (performance.now() > deadline) throw e;
      }
      await sleep(20);
    }
  }

  /** Starts a daemon at most once per second. Extra ones exit by themselves. */
  #spawn() {
    const now = performance.now();
    if (this.#closed || now - this.#lastSpawn < RESPAWN_EVERY_MS) return;
    this.#lastSpawn = now;
    this.#spawnError = undefined;
    const o = this.#opt;
    const child = spawn(
      o.daemonPath,
      [
        "--socket", o.socketPath,
        "--max-memory", o.maxMemory,
        "--eviction", o.eviction,
        "--max-item-size", o.maxItemSize,
      ],
      {
        detached: true,
        stdio: ["ignore", "ignore", "inherit"],
        env: { ...process.env, PODCACHE_BUS_URL: o.busUrl },
      },
    );
    child.on("error", (cause) => {
      this.#spawnError = new UnavailableError(`cannot start ${o.daemonPath}: ${cause.message}`, { cause });
    });
    child.unref();
  }
}

function toBuffer(data) {
  return Buffer.isBuffer(data) ? data : Buffer.from(data.buffer, data.byteOffset, data.byteLength);
}
