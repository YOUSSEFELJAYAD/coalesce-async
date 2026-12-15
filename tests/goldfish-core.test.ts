import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { describe, expect, it, vi } from "vitest";
import { Batcher, CircuitBreaker, CircuitBreakerOpenError, Coalescer, executeWithRetry, LruCache } from "../src/index.js";

function gate() {
  let open!: () => void;
  const promise = new Promise<void>((resolve) => (open = resolve));
  return { promise, open };
}

describe("mutation and retry ordering", () => {
  it("preserves write/read/write order in a read and drains a nested write in that read", async () => {
    const c = new Coalescer();
    const order: string[] = [];
    await c.dedupe("k", async (_, ctx) => {
      const first = ctx.mutate("k", async (tx) => {
        await tx.mutate("k", async () => order.push("first"));
      });
      const read = ctx.dedupe("k", () => order.push("read"));
      const last = ctx.mutate("k", async () => order.push("last"));
      await Promise.all([first, read, last]);
    });
    expect(order).toEqual(["first", "read", "last"]);
  });

  it("rechecks a chain of barriers when each predecessor steps out of a late cycle", async () => {
    const c = new Coalescer();
    const trigger = gate();
    const firstStarted = gate();
    const releaseFirst = gate();
    const order: string[] = [];
    const initial = c.mutate("k", async (tx) => {
      const a = tx.dedupe("a", async (_, ctx) => {
        await trigger.promise;
        return ctx.mutate("k", async () => {
          order.push("first");
          firstStarted.open();
          await releaseFirst.promise;
        });
      });
      const b = tx.dedupe("b", async (_, ctx) => {
        await trigger.promise;
        return ctx.mutate("k", async () => order.push("second"));
      });
      // Both calls initially detach and queue behind this mutation.
      await new Promise<void>((resolve) => setTimeout(resolve, 0));
      trigger.open();
      await new Promise<void>((resolve) => setTimeout(resolve, 0));
      const first = a.then(() => {});
      await firstStarted.promise;
      const second = b.then(() => {});
      releaseFirst.open();
      await Promise.all([first, second]);
      order.push("initial");
    });
    const outside = c.dedupe("k", () => order.push("outside"));
    await Promise.all([initial, outside]);
    expect(order).toEqual(["first", "second", "initial", "outside"]);
  });

  it("lets a child observed during retry backoff finish a same-key read", async () => {
    const c = new Coalescer({ retry: { attempts: 2, backoffMs: 5, jitter: false } });
    const retrying = gate();
    let attempts = 0;
    let child!: Promise<string>;
    const direct = vi.fn(() => "ok");
    const result = await c.dedupe("A", async (_, ctx) => {
      if (++attempts === 1) {
        child = ctx.dedupe("B", async (_, nested) => {
          await retrying.promise;
          return nested.dedupe("A", direct);
        });
        // Observed now, awaited on the second attempt.
        void child.then(() => {});
        throw new Error("retry");
      }
      return child;
    }, { retry: { onRetry: retrying.open } });
    expect(result).toBe("ok");
    expect(attempts).toBe(2);
    expect(direct).toHaveBeenCalledTimes(1);
    expect(c.getMetrics().retriedAttempts).toBe(1);
  });

  it("adopts function-valued thenables once", async () => {
    const c = new Coalescer();
    const then = vi.fn((resolve: (value: string) => void) => resolve("done"));
    const thenable = Object.assign(() => {}, { then });
    expect(await c.dedupe<typeof thenable>("k", () => thenable)).toBe("done");
    expect(then).toHaveBeenCalledTimes(1);
  });

  it("retries and records failures for direct reads inside a mutation", async () => {
    const settled = vi.fn();
    const c = new Coalescer({ retry: { attempts: 2 }, onSettle: settled });
    const upstream = vi.fn(() => { throw Object.create(null); });
    await c.mutate("k", async (tx) => {
      expect(await tx.dedupe("k", upstream, {
        fallback: (err) => err.message, retry: { backoffMs: 0 },
      })).toBe("Unknown error");
    });
    expect(upstream).toHaveBeenCalledTimes(2);
    expect(c.getMetrics()).toMatchObject({ originExecutions: 1, originErrors: 1, retriedAttempts: 1 });
    expect(settled).toHaveBeenCalledExactlyOnceWith("k", expect.any(Number), expect.any(Error));
  });

  it("does not wake blocked readers when an unrelated instance adds a late dependency", async () => {
    const first = new Coalescer();
    const second = new Coalescer();
    const release = gate();
    const mutation = first.mutate("held", () => release.promise);
    const controller = new AbortController();
    const attached = vi.spyOn(controller.signal, "addEventListener");
    const read = first.dedupe("reader", (_, ctx) =>
      ctx.dedupe("held", () => "fresh", { signal: controller.signal })
    );
    await second.dedupe("other", async (_, ctx) => {
      const child = gate();
      const later = ctx.dedupe("child", () => child.promise);
      await new Promise<void>((resolve) => setTimeout(resolve, 0));
      const observed = later.then(() => {});
      child.open();
      await observed;
    });
    expect(attached).toHaveBeenCalledTimes(1);
    release.open();
    await mutation;
    expect(await read).toBe("fresh");
  });

  it("checks cancellation again after a barrier settles and before dispatch", async () => {
    const c = new Coalescer();
    const release = gate();
    const controller = new AbortController();
    const upstream = vi.fn(() => "unused");
    const mutation = c.mutate("k", () => release.promise);
    const waiting = c.dedupe("k", upstream, { signal: controller.signal });
    release.open();
    await mutation;
    controller.abort();
    await expect(waiting).rejects.toMatchObject({ name: "AbortError" });
    expect(upstream).not.toHaveBeenCalled();
    expect(c.getMetrics().originExecutions).toBe(0);
  });

  it("drains an orphan read before running a write ahead of a blocked mutation", async () => {
    const c = new Coalescer();
    const release = gate();
    const orphan = new AbortController();
    const original = c.dedupe("k", () => release.promise, { signal: orphan.signal });
    await Promise.resolve();
    orphan.abort();
    await expect(original).rejects.toMatchObject({ name: "AbortError" });
    const begin = gate();
    const order: string[] = [];
    const read = c.dedupe("k", async (_, ctx) => {
      await begin.promise;
      await ctx.mutate("k", async () => order.push("inner"));
    });
    const outside = c.mutate("k", async () => order.push("outside"));
    begin.open();
    await Promise.resolve();
    await Promise.resolve();
    expect(order).toEqual([]);
    release.open();
    await Promise.all([read, outside]);
    expect(order).toEqual(["inner", "outside"]);
  });
});

describe("cache admission and lifetime", () => {
  it.each(["original", "late"])("registers SWR before onRevalidate and preserves the %s tag", async (tag) => {
    const release = gate();
    const done = gate();
    const upstream = vi.fn(() => release.promise.then(() => "new"));
    const revalidate = vi.fn((key: string) => {
      void c.dedupe(key, upstream, { tags: ["late"] });
    });
    const c = new Coalescer({ ttl: 0, swr: 5000, onRevalidate: revalidate, onSettle: done.open });
    c.prime("k", "old", { tags: ["original"] });
    expect(c.hasStale("k")).toBe(true);
    expect(await c.dedupe("k", upstream)).toBe("old");
    expect(c.entries()).toMatchObject([{ key: "k", waiters: 0 }]);
    expect(revalidate).toHaveBeenCalledTimes(1);
    release.open();
    await done.promise;
    expect(upstream).toHaveBeenCalledTimes(1);
    expect(c.hasStale("k")).toBe(true);
    c.invalidateTag(tag);
    expect(c.hasStale("k")).toBe(false);
  });

  it("prevents admission after invalidation from a cache predicate and makes onSettle authoritative", async () => {
    const seen: boolean[] = [];
    const c = new Coalescer({
      ttl: 1000,
      onSettle(key) {
        seen.push(c.hasCached(key));
        c.prime(key, "newer");
      },
    });
    await c.dedupe("x", () => "old", { shouldCache() { c.invalidate("x"); return true; } });
    await c.dedupe("y", () => "old");
    expect(seen).toEqual([false, true]);
    expect(await c.dedupe("y", () => "wrong")).toBe("newer");
  });

  it("skips opportunistic priming while a mutation holds the target key", async () => {
    const c = new Coalescer({ ttl: 5000 });
    await c.mutate("k", async (tx) => {
      expect(c.prime("k", "stale", { onlyIfIdle: true })).toBe(false);
      await tx.dedupe("k", (_, ctx) => expect(ctx.invalidated).toBe(true));
      expect(c.hasCached("k")).toBe(false);
    });
    expect(c.prime("k", "new", { onlyIfIdle: true })).toBe(true);
  });

  it("allows collection before TTL expiry with default and injected async contexts", () => {
    const fixture = fileURLToPath(new URL("./helpers/cache-gc.ts", import.meta.url));
    execFileSync(process.execPath, ["--expose-gc", "--import", "tsx", fixture], {
      timeout: 5000,
      stdio: "pipe",
    });
  });

  it("removes exactly the admitted value on replacement, eviction, invalidation, expiry, and clear", async () => {
    vi.useFakeTimers();
    try {
      const events: string[] = [];
      class Watched extends Coalescer {
        protected onCacheStored(_key: string, value: unknown) { events.push("+" + value); }
        protected onCacheRemoved(_key: string, value: unknown) { events.push("-" + value); }
      }
      const c = new Watched({ ttl: 100, maxEntries: 1 });
      c.prime("a", 1);
      c.prime("a", 2);
      c.prime("b", 3);
      c.invalidate("b");
      c.prime("c", 4);
      await vi.advanceTimersByTimeAsync(100);
      c.prime("d", 5);
      c.invalidate();
      expect(events).toEqual(["+1", "-1", "+2", "-2", "+3", "-3", "+4", "-4", "+5", "-5"]);
      expect(vi.getTimerCount()).toBe(0);
    } finally {
      vi.useRealTimers();
    }
  });

  it("honors a joining caller's veto, matches multi-star patterns and preserves regexp state", async () => {
    const c = new Coalescer({ ttl: 1000 });
    const origin = vi.fn(() => 1);
    await Promise.all([c.dedupe("veto", origin), c.dedupe("veto", origin, { shouldCache: () => false })]);
    expect(origin).toHaveBeenCalledTimes(1);
    expect(c.hasCached("veto")).toBe(false);
    c.prime("a".repeat(300), 1);
    c.invalidatePattern("*a".repeat(25) + "x");
    expect(c.cacheSize).toBe(1);
    const pattern = /a/g;
    pattern.lastIndex = 50;
    c.invalidatePattern(pattern);
    expect(pattern.lastIndex).toBe(50);
    expect(c.cacheSize).toBe(0);
  });
});

describe("queued callers and capacity", () => {
  it("holds capacity until an uncooperative cancelled trial settles and admits its queued successor", async () => {
    const c = new Coalescer({
      maxInflight: 1, overflow: "queue", queueTimeoutMs: Infinity,
      circuitBreaker: { failureThreshold: 1, halfOpenSuccessThreshold: 1, resetTimeoutMs: 0 },
    });
    await expect(c.dedupe("trip", () => { throw new Error("down"); })).rejects.toThrow("down");
    const controller = new AbortController();
    const release = gate();
    const trial = vi.fn(() => release.promise);
    const successor = vi.fn(() => "recovered");
    const first = c.dedupe("first", trial, { signal: controller.signal });
    const second = c.dedupe("second", successor);
    await Promise.resolve();
    controller.abort();
    await expect(first).rejects.toMatchObject({ name: "AbortError" });
    expect(c.size).toBe(0);
    expect(c.queueSize).toBe(1);
    expect(successor).not.toHaveBeenCalled();
    release.open();
    expect(await second).toBe("recovered");
    expect(trial).toHaveBeenCalledTimes(1);
    expect(successor).toHaveBeenCalledTimes(1);
  });

  it("returns the trial token synchronously even when an abandoned worker keeps its capacity slot", async () => {
    const c = new Coalescer({
      maxInflight: 2, circuitBreaker: { failureThreshold: 1, resetTimeoutMs: 0 },
    });
    await expect(c.dedupe("trip", () => { throw new Error("down"); })).rejects.toThrow("down");
    const release = gate();
    const controller = new AbortController();
    const first = c.dedupe("trial", () => release.promise, { signal: controller.signal });
    await Promise.resolve();
    controller.abort();
    const replacement = vi.fn(() => "ok");
    const second = c.dedupe("trial", replacement);
    await expect(first).rejects.toMatchObject({ name: "AbortError" });
    expect(await second).toBe("ok");
    expect(replacement).toHaveBeenCalledTimes(1);
    release.open();
  });

  it("counts queued waiters, removing departed cache vetoes without cancelling the survivor", async () => {
    const c = new Coalescer({ maxInflight: 1, overflow: "queue", ttl: 5000 });
    const release = gate();
    const filler = c.dedupe("f", () => release.promise);
    const work = gate();
    const controller = new AbortController();
    const upstream = vi.fn(async (signal: AbortSignal) => {
      await work.promise;
      return signal.aborted ? "cancelled" : "survived";
    });
    const first = c.dedupe("k", upstream, { signal: controller.signal, shouldCache: () => false });
    const second = c.dedupe("k", upstream, { shouldCache: () => true });
    release.open();
    await filler;
    expect(c.entries()).toMatchObject([{ key: "k", waiters: 2 }]);
    controller.abort();
    await expect(first).rejects.toMatchObject({ name: "AbortError" });
    expect(c.entries()).toMatchObject([{ key: "k", waiters: 1 }]);
    work.open();
    expect(await second).toBe("survived");
    expect(upstream).toHaveBeenCalledTimes(1);
    expect(c.hasCached("k")).toBe(true);
  });

  it("rechecks a blocked queue when its mutation later joins a waiting caller", async () => {
    const c = new Coalescer({ maxInflight: 2, overflow: "queue", queueTimeoutMs: 200 });
    const release = gate();
    const filler = c.dedupe("filler", () => release.promise);
    const queued = gate();
    const parent = c.dedupe("parent", async (_, ctx) => {
      const nested = ctx.dedupe("held", () => "direct");
      queued.open();
      return nested;
    });
    await queued.promise;
    const join = gate();
    const mutation = c.mutate("held", async (tx) => {
      await join.promise;
      return tx.dedupe("parent", () => "wrong");
    });
    release.open();
    await filler;
    expect(c.queueSize).toBe(1);
    join.open();
    expect(await Promise.all([parent, mutation])).toEqual(["direct", "direct"]);
  });

  it("dispatches a cyclic waiter separately from unrelated queued readers", async () => {
    const c = new Coalescer({ maxInflight: 2, overflow: "queue", queueTimeoutMs: 1000 });
    const release = gate();
    const filler = c.dedupe("f", () => release.promise);
    const queued = gate();
    const a = c.dedupe("a", async (_, ctx) => {
      const nested = ctx.dedupe("k", () => "direct");
      queued.open();
      return nested;
    });
    await queued.promise;
    const outside = c.dedupe("k", () => "outside");
    const m = c.mutate("k", async (tx) => tx.dedupe("a", () => "wrong"));
    release.open();
    expect(await Promise.all([a, m, outside, filler])).toEqual(["direct", "direct", "outside", undefined]);
    expect(c.queueSize).toBe(0);
  });
});

describe("streams and helpers", () => {
  it("isolates mutation streams and rejects pre-aborted calls only on iteration", async () => {
    const c = new Coalescer();
    const release = gate();
    const old = c.dedupeStream("k", async function* () { await release.promise; yield "old"; });
    await c.mutate("k", async (tx) => {
      const stream = tx.dedupeStream("k", async function* () { yield "new"; });
      expect(await stream[Symbol.asyncIterator]().next()).toEqual({ done: false, value: "new" });
    });
    release.open();
    expect(await old[Symbol.asyncIterator]().next()).toEqual({ done: false, value: "old" });
    const source = vi.fn(async function* () { yield 1; });
    const stream = c.dedupeStream("k", source, { signal: AbortSignal.abort() });
    await expect(stream[Symbol.asyncIterator]().next()).rejects.toMatchObject({ name: "AbortError" });
    expect(source).not.toHaveBeenCalled();
  });

  it("cancels a stream whose factory aborts its first subscriber synchronously", () => {
    const controller = new AbortController();
    const c = new Coalescer();
    let upstream!: AbortSignal;
    c.dedupeStream("k", (signal) => {
      upstream = signal;
      controller.abort();
      return (async function* () { yield 1; })();
    }, { signal: controller.signal });
    expect(upstream.aborted).toBe(true);
    expect(c.hasStream("k")).toBe(false);
  });

  it("uses finite retry and recovery counts for invalid numeric inputs", async () => {
    const upstream = vi.fn(async () => {
      if (upstream.mock.calls.length === 1) throw new Error("failed");
      return "unexpected retry";
    });
    await expect(executeWithRetry(upstream, { attempts: Infinity, backoffMs: 0 })).rejects.toThrow("failed");
    expect(upstream).toHaveBeenCalledTimes(1);
    const breaker = new CircuitBreaker({
      failureThreshold: 1, halfOpenSuccessThreshold: Infinity, resetTimeoutMs: 0,
    });
    breaker.recordFailure();
    breaker.recordSuccess(breaker.acquire());
    breaker.recordSuccess(breaker.acquire());
    expect(breaker.getState()).toBe("CLOSED");
  });

  it("resets failure counts while closed and admits one half-open trial even with a zero timeout", () => {
    const breaker = new CircuitBreaker({ resetTimeoutMs: 0, failureThreshold: 2 });
    breaker.recordFailure();
    breaker.reset();
    breaker.recordFailure();
    expect(breaker.getState()).toBe("CLOSED");
    breaker.recordFailure();
    const trial = breaker.acquire();
    expect(() => breaker.acquire()).toThrow(CircuitBreakerOpenError);
    breaker.release(trial);
  });

  it("checks batch lengths against the original count and bounds reentrant LRU evictions", async () => {
    const batch = new Batcher<number, number>({ batchFn: async (keys) => { keys.length = 0; return []; } });
    await expect(batch.loadMany([1, 2])).rejects.toThrow(/0 items for 2 keys/);
    const cache = new LruCache<string, number>(1, (key) => { if (key === "a") cache.set("c", 3); });
    cache.set("a", 1);
    cache.set("b", 2);
    expect(Array.from(cache)).toEqual([["c", 3]]);
  });
});
