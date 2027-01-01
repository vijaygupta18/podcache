// Run with PODCACHE_DAEMON pointing at a built podcached.
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { beforeEach, afterEach, test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";

import { ConfigMismatchError, PodCache, ServerError, UnavailableError } from "../index.js";

let dir;
let cache;
const open = (extra) =>
  PodCache.open({ maxMemory: "16mb", socketPath: path.join(dir, "c.sock"), opTimeoutMs: 2000, ...extra });

beforeEach(async () => {
  dir = mkdtempSync(path.join(tmpdir(), "pc"));
  cache = await open();
});

afterEach(async () => {
  const stats = await cache.stats().catch(() => undefined);
  if (stats) process.kill(stats.pid, "SIGTERM");
  cache.close();
  rmSync(dir, { recursive: true });
});

test("basics", async () => {
  assert.equal(await cache.get("k"), undefined);
  assert.equal(await cache.set("k", { name: "आशा" }, { ttlMs: 60_000 }), true);
  assert.deepEqual(await cache.get("k"), { name: "आशा" });
  const left = await cache.ttl("k");
  assert.ok(left > 0 && left <= 60_000);
  await cache.set("nil", null);
  assert.equal(await cache.get("nil"), null);
  assert.equal(await cache.ttl("nil"), null);
  assert.deepEqual([...(await cache.getMany(["nil", "nope"]))], [["nil", null]]);
  await cache.delete("k", "nil");
  assert.equal(await cache.get("k"), undefined);
  assert.equal(await cache.ttl("k"), undefined);
  assert.equal(await cache.incr("n"), 1);
  assert.equal(await cache.incr("n", 5), 6);
  assert.equal(await cache.expire("n", 20), true);
  await sleep(50);
  assert.equal(await cache.get("n"), undefined);
  assert.equal(await cache.set("big", "x".repeat(2 << 20)), false);
  assert.equal(await cache.set("huge", "x".repeat(10 << 20)), false);
  await cache.set("text", "abc");
  await assert.rejects(cache.incr("text"), ServerError);
  await assert.rejects(cache.set("k", 1, { ttlMs: 0 }), RangeError);
  const large = "y".repeat(900_000);
  await cache.set("large", large);
  assert.equal(await cache.get("large"), large);
});

test("pipelined replies match their requests", async () => {
  await Promise.all(Array.from({ length: 2000 }, (_, i) => cache.set(`k${i}`, i)));
  const got = await Promise.all(Array.from({ length: 2000 }, (_, i) => cache.get(`k${i}`)));
  assert.deepEqual(got, Array.from({ length: 2000 }, (_, i) => i));
});

test("config mismatch", async () => {
  await assert.rejects(open({ eviction: "lru" }), ConfigMismatchError);
});

test("missing daemon", async () => {
  const options = { socketPath: path.join(dir, "d.sock"), daemonPath: "/does/not/exist" };
  await assert.rejects(open(options), UnavailableError);
});

test("one load across clients", async () => {
  const clients = [cache, await open(), await open()]; // separate, like processes
  let loads = 0;
  const load = async () => {
    loads++;
    await sleep(200);
    return { v: 1 };
  };
  const all = Array.from({ length: 300 }, (_, i) => clients[i % 3].getOrLoad("k", load));
  const values = await Promise.all(all);
  assert.equal(loads, 1);
  assert.ok(values.every((v) => v.v === 1));
  values[0].v = 2;
  assert.equal(values[3].v, 1); // callers do not share objects
  clients[1].close();
  clients[2].close();
});

test("a failed load passes on", async () => {
  await assert.rejects(cache.getOrLoad("k", () => Promise.reject(new Error("boom"))), /boom/);
  const start = performance.now();
  assert.equal(await cache.getOrLoad("k", () => 7), 7);
  assert.ok(performance.now() - start < 1000);
});

test("delete during a load", async () => {
  const value = await cache.getOrLoad("k", async () => {
    await cache.delete("k");
    return "old";
  });
  assert.equal(value, "old");
  assert.equal(await cache.get("k"), undefined);
});

test("a blocked event loop is not a timeout", async () => {
  const quick = await open({ opTimeoutMs: 50 });
  await quick.set("k", 1);
  const pending = quick.get("k");
  await new Promise((resolve) => setImmediate(resolve));
  const end = performance.now() + 200;
  while (performance.now() < end); // block
  assert.equal(await pending, 1);
  quick.close();
});

test("daemon crash", async () => {
  const old = (await cache.stats()).pid;
  process.kill(old, "SIGKILL");
  for (let i = 0; i < 20; i++) {
    assert.equal(await cache.getOrLoad("k", () => "loaded"), "loaded");
  }
  await cache.delete("k");
  const { pid } = await cache.stats();
  assert.notEqual(pid, old);
  process.kill(pid, "SIGKILL");
  await cache.delete("k"); // must bring it back
});
