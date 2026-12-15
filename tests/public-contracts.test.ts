import { getEventListeners } from "node:events";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it, vi } from "vitest";
import {
  Coalescer, LruCache, MetricsCollector, StreamFlight, executeWithRetry, identityOf,
  compositeKey, simpleHash, strongHash,
} from "../src/index.js";

describe("public identity and cache utilities", () => {
  it("distinguishes instance identity from a value-derived key across mutations", () => {
    const user = { region: "north" };
    const twin = { ...user };
    const id = identityOf(user);
    expect(identityOf(twin)).not.toBe(id);
    expect(compositeKey("user", twin)).toBe(compositeKey("user", user));
    user.region = "south";
    expect(identityOf(user)).toBe(id);
    expect(compositeKey("user", twin)).not.toBe(compositeKey("user", user));
    expect(compositeKey("user", 12)).not.toBe(compositeKey("user", "12"));
    expect(simpleHash("abc")).toBe("b885c8b");
    expect(strongHash("abc")).toBe("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
  });

  it("keeps all LRU iterators in recency order even for stored undefined values", () => {
    const evict = vi.fn();
    const lru = new LruCache<string, number | undefined>(2, evict);
    lru.set("a", undefined);
    lru.set("b", 2);
    expect(lru.has("a")).toBe(true);
    expect(lru.peek("a")).toBeUndefined();
    expect([...lru.keys()]).toEqual(["a", "b"]);
    expect(lru.get("a")).toBeUndefined();
    expect([...lru.values()]).toEqual([2, undefined]);
    lru.set("c", 3);
    lru.set("a", 4);
    expect([...lru.entries()]).toEqual([["c", 3], ["a", 4]]);
    expect([...lru]).toEqual([...lru.entries()]);
    expect(lru.delete("c")).toBe(true);
    expect(lru.delete("c")).toBe(false);
    lru.clear();
    expect(lru.size).toBe(0);
    expect(evict.mock.calls).toEqual([["b", 2]]);
  });

  it("shares a failed file read, retries after repair and caches until invalidation", async () => {
    const folder = await mkdtemp(join(tmpdir(), "coalesce-config-"));
    const path = join(folder, "config.json");
    const c = new Coalescer({ ttl: 30_000 });
    const load = vi.fn(async () => JSON.parse(await readFile(path, "utf8")));
    const read = () => c.dedupe(path, load);
    try {
      const missing = await Promise.allSettled([read(), read()]);
      expect(missing).toMatchObject(Array(2).fill({ status: "rejected", reason: { code: "ENOENT" } }));
      expect(c.hasCached(path)).toBe(false);
      expect(load).toHaveBeenCalledOnce();
      await writeFile(path, '{"revision":1}');
      expect(await Promise.all([read(), read()])).toEqual([{ revision: 1 }, { revision: 1 }]);
      await writeFile(path, '{"revision":2}');
      expect(await read()).toEqual({ revision: 1 });
      c.invalidate(path);
      expect(await read()).toEqual({ revision: 2 });
      expect(load).toHaveBeenCalledTimes(3);
    } finally {
      c.invalidate();
      await rm(folder, { recursive: true, force: true });
    }
  });
});

describe("observation, retries and replay", () => {
  it("exports every standalone counter with the correct value and resets all counters", () => {
    const m = new MetricsCollector();
    const empty = m.getMetrics();
    const counts = [
      [m.incRequest, 21, "requests"], [m.incCoalesced, 2, "dedup_hits"], [m.incCacheHit, 3, "cache_hits"],
      [m.incSwrHit, 4, "swr_hits"], [m.incSwrRevalidation, 1, "swr_revalidations"],
      [m.incRetry, 5, "retries"], [m.incCircuitBreakerRejection, 6, "circuit_breaker_rejections"],
      [m.incQueued, 7, "queued_requests"], [m.incQueueRejection, 8, "queue_rejections"],
      [m.incOriginExecution, 9, "origin_executions"], [m.incOriginError, 10, "origin_errors"],
    ] as const;
    for (const [increment, count] of counts) {
      for (let i = 0; i < count; i++) increment.call(m);
    }
    const snapshot = m.getMetrics(11, 12, 13);
    expect(snapshot).toEqual({
      totalRequests: 21, coalescedHits: 2, cacheHits: 3, swrHits: 4, swrRevalidations: 1,
      retriedAttempts: 5, circuitBreakerRejections: 6, queuedRequests: 7, queueRejections: 8,
      originExecutions: 9, originErrors: 10, activeInflight: 11, currentQueueSize: 12,
      activeCacheEntries: 13, efficiencyPercentage: 42.86,
    });
    const samples = m.toPrometheus(11, 12, 13).split("\n").filter(line => line.startsWith("coalesce_"));
    expect(samples).toEqual(expect.arrayContaining([
      ...counts.map(([, count, key]) => `coalesce_${key}_total ${count}`),
      "coalesce_active_inflight 11", "coalesce_queue_size 12", "coalesce_active_cache_entries 13",
    ]));
    m.reset();
    expect(m.getMetrics()).toEqual(empty);
    expect(snapshot.totalRequests).toBe(21);
  });

  it("aborts during scheduled backoff, removes the timer and makes no second attempt", async () => {
    vi.useFakeTimers();
    try {
      const controller = new AbortController();
      const upstream = vi.fn(async () => { throw new Error("try later"); });
      const onRetry = vi.fn();
      const work = executeWithRetry(upstream, { attempts: 3, backoffMs: 100, jitter: false, onRetry }, controller.signal);
      await vi.advanceTimersByTimeAsync(0);
      expect(onRetry).toHaveBeenCalledWith(1, expect.any(Error), 100);
      expect(getEventListeners(controller.signal, "abort")).toHaveLength(1);
      controller.abort();
      await expect(work).rejects.toMatchObject({ name: "AbortError" });
      expect(vi.getTimerCount()).toBe(0);
      expect(getEventListeners(controller.signal, "abort")).toHaveLength(0);
      expect(upstream).toHaveBeenCalledOnce();
    } finally {
      vi.useRealTimers();
    }
  });

  it("replays a completed stream independently when one late reader cancels midway", async () => {
    const done = Promise.withResolvers<void>();
    const abandon = vi.fn();
    const flight = new StreamFlight<number>(2, done.resolve, abandon);
    flight.start(async function* () { yield 1; yield 2; }, new AbortController().signal);
    await done.promise;
    const ctrl = new AbortController();
    const one = flight.subscribe(ctrl.signal)[Symbol.asyncIterator]();
    const two = flight.subscribe()[Symbol.asyncIterator]();
    expect(await one.next()).toMatchObject({ done: false, value: 1 });
    ctrl.abort();
    await expect(one.next()).rejects.toMatchObject({ name: "AbortError" });
    expect((await one.next()).done).toBe(true);
    expect((await two.next()).value).toBe(1);
    expect((await two.next()).value).toBe(2);
    expect((await two.next()).done).toBe(true);
    expect(flight.subscriberCount).toBe(0);
    expect(abandon).not.toHaveBeenCalled();
  });
});

describe("runtime policy interactions", () => {
  it("matches exact and multi-part wildcard invalidations without crossing scopes or reusing characters", () => {
    const c = new Coalescer({ ttl: 60_000 });
    const keys = [
      "north:1:items:2:info", "north:1:info", "north:1:items:2:items:3:info",
      "south:1:items:2:info", "north:1:items:2:info:detail", "north:1:items:2:info.v1",
    ];
    for (const key of keys) c.prime(key, key);
    c.invalidatePattern("north:*:items:*:info");
    expect(keys.map(key => c.hasCached(key))).toEqual([false, true, false, true, true, true]);
    c.invalidatePattern("north:1:info");
    expect(keys.map(key => c.hasCached(key))).toEqual([false, false, false, true, true, true]);
    c.invalidatePattern("south:*:items:*ms:2:info");
    expect(c.hasCached("south:1:items:2:info")).toBe(true);
    c.invalidate();
  });

  it("rejects an invalid batch key without dropping valid duplicates or the next batch", async () => {
    const c = new Coalescer();
    const batchFn = vi.fn(async (keys: string[]) => keys.map(key => key.toUpperCase()));
    const batch = c.createBatcher({
      batchFn,
      // A JavaScript consumer can violate the serializer's return type.
      keySerializer: key => key === "invalid" ? (null as unknown as string) : key,
    });
    const first = batch.load("a");
    const invalid = batch.load("invalid");
    const rest = batch.loadMany(["b", "a"]);
    await expect(invalid).rejects.toThrow(/keySerializer must return a string/);
    expect(await first).toBe("A");
    expect(await rest).toEqual(["B", "A"]);
    expect(await batch.load("a")).toBe("A");
    expect(batchFn.mock.calls).toEqual([[["a", "b"]], [["a"]]]);
  });

  it("skips both work and retry hooks for an already cancelled operation", async () => {
    const run = vi.fn(async () => 42);
    const onRetry = vi.fn();
    await expect(executeWithRetry(run, { attempts: 2, onRetry }, AbortSignal.abort()))
      .rejects.toMatchObject({ name: "AbortError" });
    expect(run).not.toHaveBeenCalled();
    expect(onRetry).not.toHaveBeenCalled();
  });

  it("drops only the slow stream subscriber at its individual backlog limit", async () => {
    const c = new Coalescer();
    const source = vi.fn(async function* () { yield 1; yield 2; yield 3; });
    const fast = c.dedupeStream("items", source);
    const slow = c.dedupeStream("items", source, { maxPendingChunks: 1 })[Symbol.asyncIterator]();
    const chunks = [];
    for await (const chunk of fast) chunks.push(chunk);
    expect(chunks).toEqual([1, 2, 3]);
    await expect(slow.next()).rejects.toThrow(/fell more than 1 chunks behind/);
    expect((await slow.next()).done).toBe(true);
    expect(source).toHaveBeenCalledOnce();
    expect(c.hasStream("items")).toBe(false);
  });

  it("reports a live admission snapshot, waiter changes and settlement times independently", async () => {
    vi.useFakeTimers();
    try {
      const onCoalesce = vi.fn();
      const onSettle = vi.fn();
      const c = new Coalescer({ maxInflight: 1, overflow: "queue", onCoalesce, onSettle });
      const gate = Promise.withResolvers<string>();
      const leaving = new AbortController();
      const leader = c.dedupe("first", () => gate.promise);
      const follower = c.dedupe("first", () => "duplicate", { signal: leaving.signal });
      const second = c.dedupe("second", () => "next");
      await vi.advanceTimersByTimeAsync(8);
      const snapshot = c.entries();
      expect(snapshot).toEqual([{ key: "first", waiters: 2, elapsedMs: 8 }]);
      expect(onCoalesce.mock.calls).toEqual([["first", 2]]);
      expect(c.getMetrics()).toMatchObject({ activeInflight: 1, currentQueueSize: 1, queuedRequests: 1 });
      leaving.abort();
      await expect(follower).rejects.toMatchObject({ name: "AbortError" });
      expect(snapshot[0].waiters).toBe(2);
      expect(c.entries()[0].waiters).toBe(1);
      await vi.advanceTimersByTimeAsync(5);
      gate.resolve("original");
      expect(await Promise.all([leader, second])).toEqual(["original", "next"]);
      expect(onSettle.mock.calls).toEqual([["first", 13], ["second", 0]]);
      expect(c.getMetrics()).toMatchObject({
        activeInflight: 0, currentQueueSize: 0, activeCacheEntries: 0, originExecutions: 2,
      });
    } finally {
      vi.useRealTimers();
    }
  });

  it("applies the retry cap before jitter and reports the delays actually waited", async () => {
    vi.useFakeTimers();
    const random = vi.spyOn(Math, "random").mockReturnValue(0.5);
    try {
      const first = Date.now();
      const starts: number[] = [];
      const delays: number[] = [];
      const work = executeWithRetry(async () => {
        starts.push(Date.now() - first);
        if (starts.length < 4) throw Error("transient");
        return 42;
      }, {
        attempts: 4, backoffMs: 8, maxBackoffMs: 12, jitter: true,
        onRetry: (_attempt, _error, ms) => { delays.push(ms); },
      });
      await vi.runAllTimersAsync();
      expect(await work).toBe(42);
      expect(delays).toEqual([6, 9, 9]);
      expect(starts).toEqual([0, 6, 15, 24]);
    } finally {
      random.mockRestore();
      vi.useRealTimers();
    }
  });

  it("vetoes derived cache entries after the source is invalidated without affecting other keys", async () => {
    const c = new Coalescer({ ttl: 60_000 });
    const started = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const read = c.dedupe("source", async (_signal, source) => {
      expect(c.prime("before", 1, { onlyIfIdle: true, source })).toBe(true);
      started.resolve();
      await release.promise;
      expect(source.invalidated).toBe(true);
      expect(c.prime("after", 2, { source })).toBe(false);
      return 3;
    });
    await started.promise;
    c.invalidate("source");
    release.resolve();
    expect(await read).toBe(3);
    expect(c.hasCached("before")).toBe(true);
    expect(c.hasCached("after")).toBe(false);
    expect(c.hasCached("source")).toBe(false);
    c.invalidate();
  });
});
