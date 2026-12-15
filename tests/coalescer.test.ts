import { describe, it, expect, vi } from "vitest";
import { Coalescer } from "../src/coalescer.js";

function delay(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

describe("Coalescer", () => {
  // ─── Basic dedup ──────────────────────────────────────────────────

  it("calls fn only once for concurrent callers with the same key", async () => {
    const coal = new Coalescer();
    const fn = vi.fn(async () => {
      await delay(50);
      return "result";
    });

    const [a, b, c] = await Promise.all([
      coal.dedupe("k1", fn),
      coal.dedupe("k1", fn),
      coal.dedupe("k1", fn),
    ]);

    expect(fn).toHaveBeenCalledTimes(1);
    expect(a).toBe("result");
    expect(b).toBe("result");
    expect(c).toBe("result");
  });

  it("fires a new call after the previous one settles", async () => {
    const coal = new Coalescer();
    let counter = 0;
    const fn = vi.fn(async () => ++counter);

    const first = await coal.dedupe("k", fn);
    const second = await coal.dedupe("k", fn);

    expect(fn).toHaveBeenCalledTimes(2);
    expect(first).toBe(1);
    expect(second).toBe(2);
  });

  it("keeps different keys independent", async () => {
    const coal = new Coalescer();
    const fn1 = vi.fn(async () => "a");
    const fn2 = vi.fn(async () => "b");

    const [a, b] = await Promise.all([
      coal.dedupe("key-1", fn1),
      coal.dedupe("key-2", fn2),
    ]);

    expect(fn1).toHaveBeenCalledTimes(1);
    expect(fn2).toHaveBeenCalledTimes(1);
    expect(a).toBe("a");
    expect(b).toBe("b");
  });

  // ─── Error handling ───────────────────────────────────────────────

  it("propagates errors to ALL concurrent waiters", async () => {
    const coal = new Coalescer();
    const fn = vi.fn(async () => {
      await delay(20);
      throw new Error("boom");
    });

    const results = await Promise.allSettled([
      coal.dedupe("k", fn),
      coal.dedupe("k", fn),
    ]);

    expect(fn).toHaveBeenCalledTimes(1);
    expect(results[0].status).toBe("rejected");
    expect(results[1].status).toBe("rejected");
    expect((results[0] as PromiseRejectedResult).reason.message).toBe("boom");
    expect((results[1] as PromiseRejectedResult).reason.message).toBe("boom");
  });

  it("cleans up after rejection so next call starts fresh", async () => {
    const coal = new Coalescer();
    let attempt = 0;

    const fn = vi.fn(async () => {
      attempt++;
      if (attempt === 1) throw new Error("fail");
      return "recovered";
    });

    await expect(coal.dedupe("k", fn)).rejects.toThrow("fail");
    const result = await coal.dedupe("k", fn);

    expect(fn).toHaveBeenCalledTimes(2);
    expect(result).toBe("recovered");
  });

  it("catches synchronous throws from fn", async () => {
    const coal = new Coalescer();
    const fn = () => {
      throw new Error("sync boom");
    };

    await expect(coal.dedupe("k", fn)).rejects.toThrow("sync boom");
    expect(coal.size).toBe(0);
  });

  // ─── Sync return values ───────────────────────────────────────────

  it("handles fn that returns a plain (non-Promise) value", async () => {
    const coal = new Coalescer();
    const result = await coal.dedupe("k", () => 42);
    expect(result).toBe(42);
  });

  // ─── maxInflight ──────────────────────────────────────────────────

  it("rejects when maxInflight is exceeded", async () => {
    const coal = new Coalescer({ maxInflight: 1 });

    // First key takes a slot
    const p1 = coal.dedupe("k1", () => delay(100));

    // Second DIFFERENT key should be rejected
    await expect(coal.dedupe("k2", () => delay(100))).rejects.toThrow(
      "maxInflight"
    );

    // But same key (k1) should still work (piggybacks)
    const p1b = coal.dedupe("k1", () => delay(100));
    await Promise.all([p1, p1b]);
  });

  // ─── Callbacks ────────────────────────────────────────────────────

  it("calls onCoalesce with the waiter count", async () => {
    const onCoalesce = vi.fn();
    const coal = new Coalescer({ onCoalesce });

    const fn = async () => {
      await delay(50);
      return "ok";
    };

    await Promise.all([
      coal.dedupe("k", fn),
      coal.dedupe("k", fn),
      coal.dedupe("k", fn),
    ]);

    expect(onCoalesce).toHaveBeenCalledTimes(2);
    expect(onCoalesce).toHaveBeenCalledWith("k", 2);
    expect(onCoalesce).toHaveBeenCalledWith("k", 3);
  });

  it("calls onSettle with duration and optional error", async () => {
    const onSettle = vi.fn();
    const coal = new Coalescer({ onSettle });

    await coal.dedupe("ok", async () => {
      await delay(10);
      return "done";
    });

    expect(onSettle).toHaveBeenCalledTimes(1);
    expect(onSettle.mock.calls[0][0]).toBe("ok");
    expect(onSettle.mock.calls[0][1]).toBeGreaterThanOrEqual(0);
    expect(onSettle.mock.calls[0][2]).toBeUndefined();

    // Error case
    await coal.dedupe("err", async () => {
      throw new Error("oops");
    }).catch(() => {});

    expect(onSettle).toHaveBeenCalledTimes(2);
    expect(onSettle.mock.calls[1][0]).toBe("err");
    expect(onSettle.mock.calls[1][2]).toBeInstanceOf(Error);
  });

  // ─── Introspection ───────────────────────────────────────────────

  it("size / has / entries reflect in-flight state", async () => {
    const coal = new Coalescer();
    expect(coal.size).toBe(0);
    expect(coal.has("k")).toBe(false);

    let resolve!: () => void;
    const gate = new Promise<void>((r) => (resolve = r));

    const p = coal.dedupe("k", () => gate);

    expect(coal.size).toBe(1);
    expect(coal.has("k")).toBe(true);

    const entries = coal.entries();
    expect(entries).toHaveLength(1);
    expect(entries[0].key).toBe("k");
    expect(entries[0].waiters).toBe(1);

    resolve();
    await p;

    expect(coal.size).toBe(0);
  });
});

// ═══════════════════════════════════════════════════════════════════════
// TTL Tests
// ═══════════════════════════════════════════════════════════════════════

describe("Coalescer — TTL", () => {
  it("serves cached result within TTL window", async () => {
    const coal = new Coalescer({ ttl: 200 });
    let counter = 0;
    const fn = vi.fn(async () => ++counter);

    const first = await coal.dedupe("k", fn);
    // Second call within TTL — should reuse cached result
    const second = await coal.dedupe("k", fn);

    expect(fn).toHaveBeenCalledTimes(1);
    expect(first).toBe(1);
    expect(second).toBe(1);
    expect(coal.hasCached("k")).toBe(true);
    expect(coal.cacheSize).toBe(1);
  });

  it("fires a new call after TTL expires", async () => {
    const coal = new Coalescer({ ttl: 30 });
    let counter = 0;
    const fn = vi.fn(async () => ++counter);

    await coal.dedupe("k", fn);
    // Wait for TTL to expire
    await delay(50);

    const second = await coal.dedupe("k", fn);

    expect(fn).toHaveBeenCalledTimes(2);
    expect(second).toBe(2);
  });

  it("does NOT cache errors", async () => {
    const coal = new Coalescer({ ttl: 500 });
    let attempt = 0;

    const fn = vi.fn(async () => {
      attempt++;
      if (attempt === 1) throw new Error("fail");
      return "ok";
    });

    await expect(coal.dedupe("k", fn)).rejects.toThrow("fail");
    expect(coal.hasCached("k")).toBe(false);

    const result = await coal.dedupe("k", fn);
    expect(result).toBe("ok");
    expect(fn).toHaveBeenCalledTimes(2);
  });

  it("calls onExpire when TTL elapses", async () => {
    const onExpire = vi.fn();
    const coal = new Coalescer({ ttl: 30, onExpire });

    await coal.dedupe("k", async () => "data");
    expect(coal.hasCached("k")).toBe(true);

    await delay(50);

    expect(onExpire).toHaveBeenCalledWith("k");
    expect(coal.hasCached("k")).toBe(false);
  });

  it("invalidate() clears a specific cached key", async () => {
    const coal = new Coalescer({ ttl: 5000 });
    let counter = 0;

    await coal.dedupe("a", async () => ++counter);
    await coal.dedupe("b", async () => ++counter);
    expect(coal.cacheSize).toBe(2);

    coal.invalidate("a");
    expect(coal.cacheSize).toBe(1);
    expect(coal.hasCached("a")).toBe(false);
    expect(coal.hasCached("b")).toBe(true);

    // Clean up
    coal.invalidate();
  });

  it("invalidate() with no args clears all cached keys", async () => {
    const coal = new Coalescer({ ttl: 5000 });

    await coal.dedupe("a", async () => 1);
    await coal.dedupe("b", async () => 2);
    expect(coal.cacheSize).toBe(2);

    coal.invalidate();
    expect(coal.cacheSize).toBe(0);
  });

  it("ttl: 0 disables caching (default)", async () => {
    const coal = new Coalescer(); // ttl defaults to 0
    let counter = 0;
    const fn = vi.fn(async () => ++counter);

    await coal.dedupe("k", fn);
    await coal.dedupe("k", fn);

    expect(fn).toHaveBeenCalledTimes(2);
    expect(coal.cacheSize).toBe(0);
  });
});

// ═══════════════════════════════════════════════════════════════════════
// AbortSignal Tests
// ═══════════════════════════════════════════════════════════════════════

describe("Coalescer — AbortSignal", () => {
  it("rejects only the aborting caller, not others", async () => {
    const coal = new Coalescer();
    const ctrl = new AbortController();

    let resolve!: (v: string) => void;
    const gate = new Promise<string>((r) => (resolve = r));
    const fn = vi.fn(() => gate);

    const p1 = coal.dedupe("k", fn); // no signal
    const p2 = coal.dedupe("k", fn, { signal: ctrl.signal }); // with signal

    // Abort caller 2 only
    ctrl.abort();

    await expect(p2).rejects.toThrow("aborted");

    // Caller 1 still gets the result
    resolve("done");
    const result = await p1;
    expect(result).toBe("done");
    expect(fn).toHaveBeenCalledTimes(1);
  });

  it("aborts the underlying request when ALL callers abort", async () => {
    const coal = new Coalescer();
    const ctrl1 = new AbortController();
    const ctrl2 = new AbortController();

    let capturedSignal!: AbortSignal;
    let resolveGate!: () => void;
    const gate = new Promise<void>((r) => (resolveGate = r));

    const fn = vi.fn((signal: AbortSignal) => {
      capturedSignal = signal;
      resolveGate(); // signal fn has been called
      return new Promise(() => {}); // never resolves on its own
    });

    const p1 = coal.dedupe("k", fn, { signal: ctrl1.signal });
    const p2 = coal.dedupe("k", fn, { signal: ctrl2.signal });

    // Wait for fn to actually execute (it's wrapped in Promise.resolve().then)
    await gate;

    expect(capturedSignal.aborted).toBe(false);

    ctrl1.abort();
    await expect(p1).rejects.toThrow("aborted");

    // Underlying NOT aborted yet — ctrl2 still active
    expect(capturedSignal.aborted).toBe(false);

    ctrl2.abort();
    await expect(p2).rejects.toThrow("aborted");

    // Now ALL waiters gone → underlying aborted
    expect(capturedSignal.aborted).toBe(true);
    expect(coal.size).toBe(0);
  });

  it("rejects immediately if signal is already aborted", async () => {
    const coal = new Coalescer();
    const ctrl = new AbortController();
    ctrl.abort();

    const fn = vi.fn(async () => "data");

    await expect(
      coal.dedupe("k", fn, { signal: ctrl.signal })
    ).rejects.toThrow("aborted");

    // fn should never have been called
    expect(fn).not.toHaveBeenCalled();
  });

  it("passes the coalescer signal to fn so it can forward to fetch/grpc", async () => {
    const coal = new Coalescer();

    let capturedSignal!: AbortSignal;
    const fn = vi.fn(async (signal: AbortSignal) => {
      capturedSignal = signal;
      return "ok";
    });

    await coal.dedupe("k", fn);
    expect(capturedSignal).toBeInstanceOf(AbortSignal);
    expect(capturedSignal.aborted).toBe(false);
  });

  it("works with AbortSignal.timeout pattern", async () => {
    const coal = new Coalescer();

    // A call that takes too long
    const fn = vi.fn(async () => {
      await delay(500);
      return "too slow";
    });

    // Abort after 20ms
    const signal = AbortSignal.timeout(20);

    await expect(
      coal.dedupe("k", fn, { signal })
    ).rejects.toThrow();
  });
});
