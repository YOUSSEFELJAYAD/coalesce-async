import { getEventListeners } from "node:events";
import { runInNewContext } from "node:vm";
import { describe, expect, it, vi } from "vitest";
import { Batcher, Coalescer, coalescedFetch, coalescedGraphQL, graphqlKey, StreamFlight } from "../src/index.js";

describe("nested reads and caller lifetimes", () => {
  it("keeps immediate fire-and-forget work behind an unrelated write", async () => {
    const c = new Coalescer();
    let writing = false;
    const read = () => c.dedupe("a", () => writing);
    const b = c.dedupe("b", read);
    const m = c.mutate("a", async tx => {
      writing = true;
      void tx.dedupe("b", read);
      await new Promise(resolve => setTimeout(resolve, 0));
      writing = false;
    });
    await m;
    expect(await b).toBe(false);
  });

  it("detaches a nested last waiter synchronously before a new caller arrives", async () => {
    const c = new Coalescer();
    const a = new AbortController(), b = new AbortController();
    const joined = Promise.withResolvers<void>();
    const finish = Promise.withResolvers<string>();
    let group!: AbortSignal;
    const first = c.dedupe("k", signal => {
      group = signal;
      return finish.promise;
    }, { signal: a.signal });
    const nested = c.dedupe("other", (_, ctx) => {
      const result = ctx.dedupe("k", () => "unexpected", { signal: b.signal });
      joined.resolve();
      return result;
    });
    const done = Promise.allSettled([first, nested]);
    await joined.promise;
    a.abort();
    b.abort();
    const aborted = group.aborted;
    const next = c.dedupe("k", () => "new");
    finish.resolve("old");
    expect(await done).toMatchObject([{ status: "rejected" }, { status: "rejected" }]);
    expect(await next).toBe("new");
    expect(aborted).toBe(true);
  });

  it("rechecks the mutation barrier when a half-open observer starts writing", async () => {
    const order: string[] = [];
    let write!: Promise<void>;
    const c = new Coalescer({ circuitBreaker: {
      failureThreshold: 1, resetTimeoutMs: 0, onStateChange(state) {
        if (state === "HALF_OPEN") write = c.mutate("key", async () => {
          order.push("writing");
          await new Promise(resolve => setTimeout(resolve, 0));
          order.push("written");
        });
      },
    } });
    await expect(c.dedupe("trip", () => { throw Error("trip"); })).rejects.toThrow("trip");
    await c.dedupe("key", () => order.push("read"));
    await write;
    expect(order).toEqual(["writing", "written", "read"]);
  });

  it("allows cancellation while an asynchronous fallback is still running", async () => {
    const c = new Coalescer();
    const ac = new AbortController();
    const entered = Promise.withResolvers<void>(), release = Promise.withResolvers<string>();
    const pending = c.dedupe<string>("k", () => { throw Error("failed"); }, {
      signal: ac.signal, fallback: () => { entered.resolve(); return release.promise; },
    });
    await entered.promise;
    ac.abort();
    release.resolve("late");
    await expect(pending).rejects.toMatchObject({ name: "AbortError" });
  });

  it("adopts a thenable that re-enters the same key in its original async context", async () => {
    const c = new Coalescer();
    const thenable = { then(resolve: (v: Promise<number>) => void) { resolve(c.dedupe("a", () => 42)); } };
    await expect(c.dedupe("a", () => thenable as unknown as Promise<number>)).resolves.toBe(42);
  }, 1000);

  it("retains tags from callers joining in a cache predicate", async () => {
    let joined!: Promise<string>;
    const c = new Coalescer({ ttl: 1000, shouldCache() {
      joined = c.dedupe("key", () => "other", { tags: ["late"] });
      return true;
    } });
    expect(await c.dedupe("key", () => "shared")).toBe("shared");
    expect(await joined).toBe("shared");
    c.invalidateTag("late");
    expect(c.hasCached("key")).toBe(false);
  });
});

describe("batch identity and errors", () => {
  it("rejects a changed batch key without dispatching it or failing unrelated keys", async () => {
    const fn = vi.fn(async (keys: { tenant: string }[]) => keys.map(k => k.tenant));
    const b = new Batcher({ batchFn: fn });
    const key = { tenant: "a" };
    const first = b.load(key);
    key.tenant = "b";
    const others = [b.load({ tenant: "a" }), b.load({ tenant: "c" })];
    const results = await Promise.allSettled([first, ...others]);
    expect(results[0]).toMatchObject({ status: "rejected" });
    expect(results[1]).toMatchObject({ status: "fulfilled", value: "a" });
    expect(results[2]).toMatchObject({ status: "fulfilled", value: "c" });
    expect(fn.mock.calls.flat(2).map(k => k.tenant)).toEqual(["a", "c"]);
  });

  it("rejects a cross-realm Error for its corresponding key", async () => {
    const error = runInNewContext("new Error('foreign')");
    const b = new Batcher<number, string>({ batchFn: async () => [error, "ok"] });
    const [a, other] = await Promise.allSettled([b.load(1), b.load(2)]);
    expect(a).toMatchObject({ status: "rejected", reason: error });
    expect(other).toEqual({ status: "fulfilled", value: "ok" });
  });
});

describe("stream startup and byte ownership", () => {
  it("keeps the initiating subscriber alive when a reentrant subscriber leaves", async () => {
    const c = new Coalescer();
    const ac = new AbortController();
    const load = vi.fn(() => {
      c.dedupeStream("s", async function* () { yield "other"; }, { signal: ac.signal });
      ac.abort();
      return (async function* () { yield "first"; })();
    });
    const values: string[] = [];
    for await (const value of c.dedupeStream("s", load)) values.push(value);
    expect(values).toEqual(["first"]);
    expect(load).toHaveBeenCalledOnce();
  });

  it("returns an iterator acquired during synchronous abandonment", () => {
    const c = new AbortController();
    const f = new StreamFlight<number>(100, () => {});
    f.reserve(c.signal);
    const close = vi.fn(async () => ({ done: true as const, value: undefined }));
    f.start(() => {
      c.abort();
      return { [Symbol.asyncIterator]: () => ({ next: async () => ({ done: false, value: 1 }), return: close }) };
    }, new AbortController().signal);
    expect(close).toHaveBeenCalledOnce();
  });

  it.each([false, true])("isolates mutable Fetch chunks and cache bytes (signal %s)", async withSignal => {
    let source!: ReadableStreamDefaultController<Uint8Array>;
    const upstream = vi.fn(async () => new Response(new ReadableStream<Uint8Array>({ start(c) { source = c; } })));
    const f = coalescedFetch({ ttl: 5000 }, upstream);
    const read = () => f("https://example.test/", withSignal ? { signal: new AbortController().signal } : {});
    const [a, b] = await Promise.all([read(), read()]);
    const reader = a.body!.getReader();
    source.enqueue(Uint8Array.of(65));
    (await reader.read()).value![0] = 90;
    source.close();
    expect((await reader.read()).done).toBe(true);
    expect(await b.text()).toBe("A");
    expect(await (await read()).text()).toBe("A");
    expect(upstream).toHaveBeenCalledOnce();
  });
});

describe("GraphQL AST identity", () => {
  it("separates documents with a redacting toJSON at the root or in a selection", async () => {
    const doc = (field: string) => ({
      kind: "Document" as const, toJSON: () => ({}),
      definitions: [{ kind: "OperationDefinition", operation: "query", name: { value: field, toJSON: () => ({}) } }],
    });
    const query = vi.fn(async (req: { query: ReturnType<typeof doc> }) => req.query.definitions[0].name.value);
    const client = coalescedGraphQL({ query });
    const read = (field: string) => client.query({ query: doc(field) });
    expect(graphqlKey(doc("a"))).not.toBe(graphqlKey(doc("b")));
    expect(await Promise.all([read("a"), read("b"), read("a")])).toEqual(["a", "b", "a"]);
    expect(query).toHaveBeenCalledTimes(2);
  });

  it("passes through unrecognized document definitions", async () => {
    const query = vi.fn(async (_req: unknown) => 1);
    const client = coalescedGraphQL({ query });
    const req = { query: { kind: "Document", definitions: [{ kind: "Unknown" }] } };
    await Promise.all([client.query(req), client.query(req)]);
    expect(query).toHaveBeenCalledTimes(2);
  });
});

describe("reentrant execution and observation", () => {
  it("breaks a third dependency reached by a direct read", async () => {
    const c = new Coalescer();
    const joined = Promise.withResolvers<void>();
    const a = c.dedupe("a", (_, ctx) => ctx.dedupe("b", () => "unused"));
    const b = c.dedupe("b", (_, ctx) => ctx.dedupe("a", (_, direct) => {
      const next = direct.dedupe("c", () => "unused");
      joined.resolve();
      return next;
    }));
    const third = c.dedupe("c", async (_, ctx) => {
      await joined.promise;
      return ctx.dedupe("b", () => "fresh");
    });
    expect(await Promise.all([a, b, third])).toEqual(["fresh", "fresh", "fresh"]);
  }, 1000);

  it("rejects expired queue entries even if their timer has not yet run", async () => {
    vi.useFakeTimers();
    try {
      const c = new Coalescer({ maxInflight: 1, overflow: "queue", queueTimeoutMs: 10 });
      const first = c.dedupe("a", () => 1);
      const origin = vi.fn(() => 2);
      const late = c.dedupe("b", origin);
      vi.setSystemTime(Date.now() + 20);
      const survivor = c.dedupe("b", () => 3);
      expect(await first).toBe(1);
      await expect(late).rejects.toThrow(/queue timeout/);
      expect(await survivor).toBe(3);
      expect(origin).not.toHaveBeenCalled();
    } finally { vi.useRealTimers(); }
  });

  it("isolates throwing stream and rejected async lifecycle observers", async () => {
    const fail = vi.fn(async () => { throw Error("observer"); });
    const c = new Coalescer({ onSettle: fail, circuitBreaker: { failureThreshold: 1, onStateChange: fail },
      retry: { attempts: 2, onRetry: fail, backoffMs: 0 } });
    await expect(c.dedupe("k", () => { throw Error("origin"); })).rejects.toThrow("origin");
    expect(fail).toHaveBeenCalledTimes(3);
    const f = new StreamFlight<number>(1, () => { throw Error("completion"); });
    const reader = f.subscribe()[Symbol.asyncIterator]();
    f.start(async function* () { yield 1; }, new AbortController().signal);
    expect((await reader.next()).value).toBe(1);
    expect((await reader.next()).done).toBe(true);
    await new Promise(resolve => setTimeout(resolve, 0));
  });

  it("cleans up the stalled source even without a custom abandon hook", async () => {
    const f = new StreamFlight<number>(1, () => {});
    const reader = f.subscribe()[Symbol.asyncIterator]();
    const stop = new AbortController();
    const release = vi.fn(async () => ({ done: true as const, value: undefined }));
    f.start(() => ({
      [Symbol.asyncIterator]: () => ({ next: () => new Promise<IteratorResult<number>>(() => {}), return: release }),
    }), stop.signal);
    await reader.return!();
    expect(release).toHaveBeenCalledOnce();
    expect(getEventListeners(stop.signal, "abort")).toHaveLength(0);
  });

  it("fulfils concurrent next calls in order during reentrant pulls", async () => {
    const f = new StreamFlight<number>(2, () => {});
    const reader = f.subscribe()[Symbol.asyncIterator]();
    const first = reader.next();
    let second!: Promise<IteratorResult<number>>;
    let i = 0;
    f.start(() => ({
      [Symbol.asyncIterator]: () => ({ async next() {
        if (++i === 2) second = reader.next();
        return { done: i > 2, value: i };
      } }),
    }), new AbortController().signal);
    const one = await first;
    expect([one.value, (await second).value]).toEqual([1, 2]);
  });
});
