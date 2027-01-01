/** Milliseconds, or `null` for no expiry. Leave it out to use `defaultTtlMs`. */
export type TtlMs = number | null;

export interface Serializer {
  encode(value: unknown): Uint8Array;
  decode(data: Buffer): unknown;
}

/**
 * Every process in the pod must use the same `maxMemory`, `eviction`,
 * `maxItemSize` and `busUrl`.
 */
export interface Options {
  /** Such as "256mb", or a number of bytes. */
  maxMemory: string | number;
  /** Default "lfu". */
  eviction?: "lfu" | "lru";
  /** Default "1mb". */
  maxItemSize?: string | number;
  /** Such as "redis://host:6379?channel=orders". Leave out for a single pod. */
  busUrl?: string;
  /** Default `null`: no expiry. */
  defaultTtlMs?: TtlMs;
  /** Default $PODCACHE_SOCKET or /tmp/podcache/cache.sock. */
  socketPath?: string;
  /** Default $PODCACHE_DAEMON or podcached on PATH. */
  daemonPath?: string;
  /** Default JSON. */
  serializer?: Serializer;
  /** Default 200. */
  opTimeoutMs?: number;
  /** How long to wait for another process's load. Default 5000. */
  loadWaitMs?: number;
  /** Default 5000. */
  startTimeoutMs?: number;
  /** Loads at once when the cache cannot be used. Default 16. */
  maxFallbackLoads?: number;
}

export class PodCacheError extends Error {}
/** The running daemon was started with different options. */
export class ConfigMismatchError extends PodCacheError {}
/** The daemon could not be reached. */
export class UnavailableError extends PodCacheError {}
/** The daemon rejected a command. */
export class ServerError extends PodCacheError {}

export class PodCache {
  private constructor();

  /** Connects to the pod's cache, starting it if needed. */
  static open(options: Options): Promise<PodCache>;

  /**
   * Returns the cached value, or calls `loader` and caches the result. Across the
   * whole pod only one caller loads a key at a time. If the cache is down,
   * `loader` is called directly.
   */
  getOrLoad<T>(
    key: string,
    loader: () => Promise<T> | T,
    options?: { ttlMs?: TtlMs },
  ): Promise<T>;

  /** Returns `undefined` on a miss or if the cache is down. */
  get<T = unknown>(key: string): Promise<T | undefined>;

  /** Returns the keys that were found. */
  getMany<T = unknown>(keys: readonly string[]): Promise<Map<string, T>>;

  /**
   * Stores a value in this pod only; after a database write use `delete`.
   * Resolves to `false` if the value was not cached.
   */
  set(key: string, value: unknown, options?: { ttlMs?: TtlMs }): Promise<boolean>;

  /** Removes keys here and in the other pods. Rejects if that fails. */
  delete(...keys: string[]): Promise<void>;

  /** Adds to a counter in this pod. The TTL applies when it is created. */
  incr(key: string, by?: number, options?: { ttlMs?: TtlMs }): Promise<number>;

  /** Resolves to `false` if the key does not exist. */
  expire(key: string, ttlMs: number): Promise<boolean>;

  /** Milliseconds left, `null` for no expiry, `undefined` if there is no such key. */
  ttl(key: string): Promise<number | null | undefined>;

  /** Empties this pod's cache. */
  flush(): Promise<void>;

  stats(): Promise<Record<string, number>>;

  /** Closes the connections. The daemon keeps running for other processes. */
  close(): void;
}
