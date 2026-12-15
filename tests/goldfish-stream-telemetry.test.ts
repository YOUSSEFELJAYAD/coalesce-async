import { describe, expect, it, vi } from "vitest";
import { getEventListeners } from "node:events";
import { Coalescer, MetricsCollector, StreamFlight, TracedCoalescer } from "../src/index.js";

describe("stream subscriber boundaries", () => {
  it.each(["factory", "iterator"])("settles early subscribers when the %s throws synchronously", async (phase) => {
    const failure = new Error("start failed");
    const done = vi.fn();
    const flight = new StreamFlight<number>(1, done);
    const iterator = flight.subscribe()[Symbol.asyncIterator]();
    const pending = iterator.next();
    expect(() => flight.start(() => {
      if (phase === "factory") throw failure;
      return { [Symbol.asyncIterator]() { throw failure; } };
    }, new AbortController().signal)).toThrow(failure);
    expect(flight.joinable).toBe(false);
    expect(flight.subscriberCount).toBe(0);
    expect(done).toHaveBeenCalledOnce();
    await expect(pending).rejects.toBe(failure);
    expect((await iterator.next()).done).toBe(true);
  });

  it("rejects invalid bounds before starting a source", () => {
    const c = new Coalescer();
    const factory = vi.fn(async function* () { yield 1; });
    for (const options of [
      { replayBuffer: NaN }, { replayBuffer: -1 }, { replayBuffer: Infinity },
      { maxPendingChunks: 0 }, { maxPendingChunks: 0.5 }, { maxPendingChunks: NaN },
      { maxPendingChunks: Infinity },
    ]) {
      expect(() => c.dedupeStream("limits", factory, options)).toThrow(RangeError);
    }
    expect(factory).not.toHaveBeenCalled();
    expect(c.hasStream("limits")).toBe(false);
  });

  it("unblocks a stalled iterator on upstream abort, calls return once and rejects only once", async () => {
    const done = vi.fn();
    const flight = new StreamFlight<number>(1, done);
    const upstream = new AbortController();
    const stop = vi.fn(async () => ({ value: undefined, done: true as const }));
    flight.start(() => ({
      [Symbol.asyncIterator]: () => ({
        next: () => new Promise<IteratorResult<number>>(() => {}),
        return: stop,
      }),
    }), upstream.signal);
    const it = flight.subscribe()[Symbol.asyncIterator]();
    const pending = it.next();
    upstream.abort();
    await expect(pending).rejects.toMatchObject({ name: "AbortError" });
    expect((await it.next()).done).toBe(true);
    expect(stop).toHaveBeenCalledTimes(1);
    expect(done).toHaveBeenCalledTimes(1);
    expect(getEventListeners(upstream.signal, "abort")).toHaveLength(0);
  });

  it("does not register unused subscribers and gives every iterator its own queue", async () => {
    const flight = new StreamFlight<number>(2, () => {});
    const ac = new AbortController();
    const iterable = flight.subscribe(ac.signal);
    expect(flight.subscriberCount).toBe(0);
    expect(getEventListeners(ac.signal, "abort")).toHaveLength(0);
    const a = iterable[Symbol.asyncIterator]();
    const b = iterable[Symbol.asyncIterator]();
    expect(flight.subscriberCount).toBe(2);
    flight.start(async function* () { yield 1; yield 2; }, new AbortController().signal);
    expect((await a.next()).value).toBe(1);
    expect((await b.next()).value).toBe(1);
    await a.return!();
    expect((await b.next()).value).toBe(2);
    ac.abort();
    await expect(b.next()).rejects.toMatchObject({ name: "AbortError" });
    expect((await a.next()).done).toBe(true);
    expect((await b.next()).done).toBe(true);
  });

  it("does not count initial replay against live backlog", async () => {
    const { promise, resolve } = Promise.withResolvers<void>();
    const { promise: ready, resolve: notify } = Promise.withResolvers<void>();
    const { promise: end, resolve: done } = Promise.withResolvers<void>();
    const flight = new StreamFlight<number>(2, done);
    flight.start(async function* () {
      yield 1;
      yield 2;
      notify();
      await promise;
      yield 3;
    }, new AbortController().signal);
    await ready;
    const it = flight.subscribe(undefined, 1)[Symbol.asyncIterator]();
    resolve();
    await end;
    expect(flight.joinable).toBe(false);
    expect((await it.next()).value).toBe(1);
    expect((await it.next()).value).toBe(2);
    expect((await it.next()).value).toBe(3);
    expect((await it.next()).done).toBe(true);
  });

  it("honors a caller abort with unread chunks after an upstream error", async () => {
    const { promise, resolve } = Promise.withResolvers<void>();
    const flight = new StreamFlight<number>(1, resolve);
    const ac = new AbortController();
    const it = flight.subscribe(ac.signal)[Symbol.asyncIterator]();
    flight.start(async function* () { yield 1; throw new Error("down"); }, new AbortController().signal);
    await promise;
    ac.abort();
    await expect(it.next()).rejects.toMatchObject({ name: "AbortError" });
    expect((await it.next()).done).toBe(true);
  });
});

describe("observer failure isolation", () => {
  it("preserves results and unprintable rejections even when the tracer throws", async () => {
    const broken = vi.fn(() => { throw new Error("tracer unavailable"); });
    const end = vi.fn(() => { throw new Error("end failed"); });
    const tracer = { startSpan: () => ({
      setAttribute: broken, setStatus: broken, recordException: broken, end,
    }) };
    const c = new TracedCoalescer(new Coalescer(), { tracer });
    const sent = Object.create(null);
    await expect(c.dedupe("err", () => Promise.reject(sent))).rejects.toBe(sent);
    await expect(c.dedupe("ok", () => 42)).resolves.toBe(42);
    expect(end).toHaveBeenCalledTimes(2);
    const offline = new TracedCoalescer(new Coalescer(), { tracer: { startSpan: broken } });
    await expect(offline.dedupe("ok", () => 42)).resolves.toBe(42);
  });

  it("formats non-finite Prometheus gauges and terminates the last sample", () => {
    const text = new MetricsCollector().toPrometheus(Infinity, -Infinity, NaN);
    expect(text).toContain("coalesce_active_inflight +Inf\n");
    expect(text).toContain("coalesce_queue_size -Inf\n");
    expect(text.endsWith("coalesce_active_cache_entries NaN\n")).toBe(true);
  });
});
