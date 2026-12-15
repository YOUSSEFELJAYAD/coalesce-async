import { setImmediate as tick } from "node:timers/promises";
import { describe, expect, it, vi } from "vitest";
import {
  Batcher, Coalescer, coalescedGraphQL, coalescedGrpc, compositeKey, createWebMiddleware, dedupeGrpcCall,
  graphqlKey, grpcKey,
} from "../src/index.js";

describe("a writer joining existing work", () => {
  it("cancels a blocked stream without opening its source or releasing another subscriber", async () => {
    const c = new Coalescer();
    const finish = Promise.withResolvers<void>();
    const write = c.mutate("row", () => finish.promise);
    const source = vi.fn(async function* () { yield "finished"; });
    const controller = new AbortController();
    const cancelled = c.dedupeStream("row", source, { signal: controller.signal })[Symbol.asyncIterator]().next();
    const survivor = c.dedupeStream("row", source)[Symbol.asyncIterator]();
    const first = survivor.next();
    await tick();
    controller.abort();
    await expect(cancelled).rejects.toMatchObject({ name: "AbortError" });
    expect(source).not.toHaveBeenCalled();
    finish.resolve();
    await write;
    expect(await first).toMatchObject({ value: "finished", done: false });
    expect((await survivor.next()).done).toBe(true);
    expect(source).toHaveBeenCalledTimes(1);
  });

  for (const wait of [false, true]) {
    for (const mode of ["scalar", "stream"]) {
      it(`${wait ? "awaited" : "unobserved"} join of a ${mode} reader preserves the barrier and one origin`, async () => {
        const c = new Coalescer();
        let row = "before";
        const read = vi.fn(() => row);
        const duplicate = vi.fn(() => "duplicate");
        const parent = c.dedupe("parent", async (_, ctx) => {
          if (mode === "scalar") return ctx.dedupe("row", read);
          for await (const result of ctx.dedupeStream("row", async function* () { yield read(); })) {
            return result;
          }
          throw new Error("missing stream value");
        });
        let joined!: Promise<string>;
        await c.mutate("row", async tx => {
          row = "writing";
          joined = tx.dedupe("parent", duplicate);
          if (wait) await joined;
          else await tick();
          row = "finished";
        });
        expect(await Promise.all([parent, joined])).toEqual(Array(2).fill(wait ? "writing" : "finished"));
        expect(read).toHaveBeenCalledTimes(1);
        expect(duplicate).not.toHaveBeenCalled();
      });
    }

    it(`${wait ? "awaited" : "unobserved"} join of a parent with a queued child`, async () => {
      const c = new Coalescer({ maxInflight: 2, overflow: "queue", queueTimeoutMs: 1000 });
      const release = Promise.withResolvers<void>();
      const queued = Promise.withResolvers<void>();
      const ready = Promise.withResolvers<void>();
      let row = "before";
      const read = vi.fn(() => row);
      const filler = c.dedupe("filler", () => release.promise);
      const parent = c.dedupe("parent", (_, ctx) => {
        const child = ctx.dedupe("row", read);
        queued.resolve();
        return child;
      });
      await queued.promise;
      let joined!: Promise<string>;
      const mutation = c.mutate("row", async tx => {
        row = "writing";
        await ready.promise;
        joined = tx.dedupe("parent", () => "duplicate");
        if (wait) await joined;
        else await tick();
        row = "finished";
      });
      release.resolve();
      await filler;
      expect(c.queueSize).toBe(1);
      ready.resolve();
      await mutation;
      expect(await Promise.all([parent, joined])).toEqual(Array(2).fill(wait ? "writing" : "finished"));
      expect(read).toHaveBeenCalledTimes(1);
      expect(c.queueSize).toBe(0);
    });
  }
});

describe("queue admission during a half-open transition", () => {
  it("retains the original deadline while a write blocks the trial", async () => {
    vi.useFakeTimers();
    const finish = Promise.withResolvers<void>();
    let mutation!: Promise<void>;
    try {
      const c = new Coalescer({ maxInflight: 1, overflow: "queue", queueTimeoutMs: 30,
        circuitBreaker: { failureThreshold: 1, resetTimeoutMs: 0, onStateChange(state) {
          if (state === "HALF_OPEN") mutation = c.mutate("row", () => finish.promise);
        } },
      });
      const origin = vi.fn(() => "late");
      const trip = expect(c.dedupe("trip", () => { throw new Error("trip"); })).rejects.toThrow("trip");
      const expired = Promise.allSettled([c.dedupe("row", origin)]);
      await trip;
      await vi.advanceTimersByTimeAsync(30);
      finish.resolve();
      await mutation;
      expect(await expired).toMatchObject([
        { status: "rejected", reason: { message: expect.stringContaining("queue timeout") } },
      ]);
      expect(origin).not.toHaveBeenCalled();
      expect(c.queueSize).toBe(0);
      expect(await c.dedupe("row", () => "fresh")).toBe("fresh");
    } finally {
      finish.resolve();
      vi.useRealTimers();
    }
  });

  it("rechecks an observer's new flight before rejecting the queue for a busy trial", async () => {
    let observer!: Promise<string>;
    const origin = vi.fn(() => "observer");
    const c = new Coalescer({ maxInflight: 2, overflow: "queue", ttl: 5000,
      circuitBreaker: { failureThreshold: 1, resetTimeoutMs: 0, onStateChange(state) {
        if (state === "HALF_OPEN") observer = c.dedupe("row", origin);
      } },
    });
    const release = Promise.withResolvers<void>();
    const busy = c.dedupe("busy", () => release.promise);
    const trip = expect(c.dedupe("trip", () => { throw new Error("trip"); })).rejects.toThrow("trip");
    const queued = c.dedupe("row", () => "duplicate", { shouldCache: () => false });
    const done = Promise.allSettled([queued]);
    await trip;
    release.resolve();
    await busy;
    expect(await done).toEqual([{ status: "fulfilled", value: "observer" }]);
    expect(await observer).toBe("observer");
    expect(origin).toHaveBeenCalledTimes(1);
    expect(c.hasCached("row")).toBe(false);
  });

  for (const synchronous of [true, false]) {
    it(`removes a queued vote when a follower aborts ${synchronous ? "inside" : "after"} onCoalesce`, async () => {
      const follower = new AbortController();
      const veto = vi.fn(() => false);
      const observed: number[] = [];
      const counts: number[] = [];
      let observer!: Promise<string>;
      const c = new Coalescer({
        maxInflight: 1, overflow: "queue", ttl: 5000,
        onCoalesce(key, waiters) {
          if (key !== "row") return;
          observed.push(waiters);
          if (synchronous) follower.abort();
          else queueMicrotask(() => follower.abort());
        },
        circuitBreaker: { failureThreshold: 1, resetTimeoutMs: 0, onStateChange(state) {
          if (state === "HALF_OPEN") observer = c.dedupe("row", async () => {
            await tick();
            counts.push(c.entries()[0].waiters);
            return "observer";
          });
        } },
      });
      const trip = expect(c.dedupe("trip", () => { throw new Error("trip"); })).rejects.toThrow("trip");
      const leader = c.dedupe("row", () => "duplicate");
      const aborted = expect(c.dedupe("row", () => "duplicate", {
        signal: follower.signal, shouldCache: veto,
      })).rejects.toMatchObject({ name: "AbortError" });
      await trip;
      await aborted;
      expect(await Promise.all([leader, observer])).toEqual(["observer", "observer"]);
      expect(observed).toEqual([3]);
      expect(counts).toEqual([2]);
      expect(veto).not.toHaveBeenCalled();
      expect(c.hasCached("row")).toBe(true);
      c.invalidate();
    });
  }

  it("cancels the actual upstream after a synchronous departure and both remaining callers leave", async () => {
    const [owner, leader, follower] = [new AbortController(), new AbortController(), new AbortController()];
    const started = Promise.withResolvers<AbortSignal>();
    const finish = Promise.withResolvers<void>();
    let ownerDone!: Promise<PromiseSettledResult<string>[]>;
    const c = new Coalescer({
      maxInflight: 1, overflow: "queue", ttl: 5000,
      onCoalesce() { follower.abort(); },
      circuitBreaker: { failureThreshold: 1, resetTimeoutMs: 0, onStateChange(state) {
        if (state === "HALF_OPEN") ownerDone = Promise.allSettled([
          c.dedupe("row", async signal => {
            started.resolve(signal);
            await finish.promise;
            return "obsolete";
          }, { signal: owner.signal }),
        ]);
      } },
    });
    const trip = expect(c.dedupe("trip", () => { throw new Error("trip"); })).rejects.toThrow("trip");
    const queued = Promise.allSettled([leader, follower].map(({ signal }) =>
      c.dedupe("row", () => "duplicate", { signal })));
    await trip;
    const upstream = await started.promise;
    leader.abort();
    expect(upstream.aborted).toBe(false);
    owner.abort();
    finish.resolve();
    for (const result of [...await queued, ...await ownerDone]) {
      expect(result).toMatchObject({ status: "rejected", reason: { name: "AbortError" } });
    }
    await tick();
    expect(upstream.aborted).toBe(true);
    expect(c.hasCached("row")).toBe(false);
    expect(await c.dedupe("row", () => "fresh")).toBe("fresh");
  });

  for (const cancel of ["neither", "leader", "follower", "both", "follower after dispatch"]) {
    it(`retains live waiters and their cache votes when cancelling ${cancel}`, async () => {
      const writing = Promise.withResolvers<void>();
      const finish = Promise.withResolvers<void>();
      const c = new Coalescer({
        ttl: 5000, maxInflight: 1, overflow: "queue",
        circuitBreaker: {
          failureThreshold: 1, resetTimeoutMs: 0,
          onStateChange(state) {
            if (state === "HALF_OPEN") void c.mutate("row", () => {
              writing.resolve();
              return finish.promise;
            });
          },
        },
      });
      const origins: [string, number | undefined][] = [];
      const started = Promise.withResolvers<void>();
      const settle = Promise.withResolvers<void>();
      const run = async (who: string) => {
        origins.push([who, c.entries().find(e => e.key === "row")?.waiters]);
        started.resolve();
        await settle.promise;
        return who;
      };
      const veto = vi.fn(() => false);
      const a = new AbortController(), b = new AbortController();
      const trip = expect(c.dedupe("trip", () => { throw new Error("trip"); })).rejects.toThrow("trip");
      const leader = c.dedupe("row", () => run("leader"), { signal: a.signal });
      const follower = c.dedupe("row", () => run("follower"), { signal: b.signal, shouldCache: veto });
      const done = Promise.allSettled([leader, follower]);
      expect(c.queueSize).toBe(2);
      await trip;
      await writing.promise;
      const initial = c.queueSize;
      if (cancel === "leader" || cancel === "both") a.abort();
      if (cancel === "follower" || cancel === "both") b.abort();
      const remaining = c.queueSize;
      finish.resolve();
      const live = Number(!a.signal.aborted) + Number(!b.signal.aborted);
      if (cancel === "follower after dispatch") {
        await started.promise;
        b.abort();
        expect(c.entries()).toMatchObject([{ key: "row", waiters: 1 }]);
      }
      settle.resolve();
      const results = await done;
      const elected = a.signal.aborted ? "follower" : "leader";
      for (const [i, controller] of [a, b].entries()) {
        expect(results[i]).toMatchObject(controller.signal.aborted
          ? { status: "rejected", reason: { name: "AbortError" } }
          : { status: "fulfilled", value: elected });
      }
      expect(origins).toEqual(live ? [[elected, live]] : []);
      expect(veto).toHaveBeenCalledTimes(b.signal.aborted ? 0 : 1);
      const cached = b.signal.aborted && !a.signal.aborted;
      expect(c.hasCached("row")).toBe(cached);
      expect([initial, remaining, c.queueSize]).toEqual([2, live, 0]);
      const fresh = vi.fn(() => "fresh");
      expect(await c.dedupe("row", fresh)).toBe(cached ? "leader" : "fresh");
      expect(fresh).toHaveBeenCalledTimes(cached ? 0 : 1);
      c.invalidate();
    });
  }
});

describe("adapter request equivalence", () => {
  for (const shape of ["hidden", "holes"]) {
    it(`delimits nested ${shape} index lists from siblings in batch and gRPC keys`, async () => {
      const inner = (both: boolean) => {
        const values = shape === "holes" ? [undefined, undefined] : [5, 6];
        for (const index of both ? [0, 1] : [0]) {
          if (shape === "holes") delete values[index];
          else Object.defineProperty(values, index, { enumerable: false });
        }
        return values;
      };
      const a = [inner(false), 1], b = [inner(true)];
      const value = (key: unknown[]) => key.length;
      const batchFn = vi.fn(async (keys: unknown[][]) => keys.map(value));
      const batch = new Batcher<unknown[], number>({ batchFn });
      expect(await batch.loadMany([a, b, a])).toEqual([2, 1, 2]);
      expect(batchFn).toHaveBeenCalledTimes(1);
      expect(batchFn.mock.calls[0][0]).toHaveLength(2);
      expect(grpcKey("service", "read", a)).not.toBe(grpcKey("service", "read", b));
      const read = vi.fn(async (_req: object, metadata: unknown[]) => value(metadata));
      const client = coalescedGrpc("service", { read }, { methods: ["read"], ttl: 5000 });
      expect(await Promise.all([client.read({}, a), client.read({}, b)])).toEqual([2, 1]);
      expect(await client.read({}, b)).toBe(1);
      expect(read).toHaveBeenCalledTimes(2);
    });
  }

  for (const both of [false, true]) {
    it(`respects extension method spelling with ${both ? "both methods" : "one method"} enabled`, async () => {
      const mw = createWebMiddleware({ methods: both ? ["REPORT", "Report"] : ["REPORT"], ttl: 5000 });
      const handler = vi.fn(async (r: Request) => { await tick(); return new Response(r.method); });
      const read = async (method: string) => {
        const req = new Request("https://example.invalid/resource", { method });
        return (await mw(req, () => handler(req))).text();
      };
      expect(await Promise.all(["Report", "REPORT", "REPORT"].map(read))).toEqual(["Report", "REPORT", "REPORT"]);
      expect(await read("REPORT")).toBe("REPORT");
      expect(await read("Report")).toBe("Report");
      expect(handler).toHaveBeenCalledTimes(both ? 2 : 3);
      mw.coalescer.invalidate();
    });
  }

  for (const [kind, create, field] of [
    ["named array", () => [], "tenant"], ["array index", () => [], "0"],
    ["symbol array", () => [], Symbol("tenant")], ["typed array", () => new Uint8Array(1), "tenant"],
    ["view", () => new DataView(new ArrayBuffer(1)), Symbol("tenant")],
  ] as const) {
    it(`keeps ${kind} metadata visibility in unary keys`, async () => {
      const read = vi.fn(async (_req: object, meta: object) => Reflect.get({ ...meta }, field) ?? "default");
      const client = coalescedGrpc("catalog", { read }, { methods: ["read"] });
      const call = (enumerable: boolean) => client.read({}, Object.defineProperty(create(), field, { value: "north", enumerable }));
      expect(await Promise.all([call(true), call(false), call(true)])).toEqual(["north", "default", "north"]);
      expect(read).toHaveBeenCalledTimes(2);
    });
  }

  it("preserves explicit undefined options while replacing gRPC caller signals", async () => {
    const read = vi.fn(async (_req: object, options: { signal: AbortSignal; tenant?: string }) =>
      Object.hasOwn(options, "tenant") ? "supplied" : "absent");
    const client = coalescedGrpc("catalog", { read }, { methods: ["read"] });
    const call = (extra: object) => client.read({}, { signal: new AbortController().signal, ...extra });
    expect(await Promise.all([call({}), call({ tenant: undefined }), call({})]))
      .toEqual(["absent", "supplied", "absent"]);
    expect(read).toHaveBeenCalledTimes(2);
  });

  it("distinguishes supplied undefined values when the GraphQL client tests field presence", async () => {
    const query = "{ value }";
    const client = coalescedGraphQL({
      async query(req: { query: string; variables?: object; context?: unknown }) {
        return [Object.hasOwn(req.variables ?? {}, "v"), Object.hasOwn(req, "context")];
      },
    });
    expect(await Promise.all([
      client.query({ query }), client.query({ query, variables: { v: undefined } }),
      client.query({ query, context: undefined }),
    ])).toEqual([[false, false], [true, false], [false, true]]);
    expect(graphqlKey(query, {})).toBe(graphqlKey(query));
  });

  it("keys inherited AST fields with own shadows and ignores location data", () => {
    const doc = (name: object) => ({ kind: "Document" as const, definitions: [{
      kind: "OperationDefinition", operation: "query", selectionSet: { selections: [{ kind: "Field", name }] },
    }] });
    const alpha = { kind: "Name", value: "alpha", loc: { start: 0 } };
    const beta = { ...alpha, value: "beta" };
    const name = Object.create(alpha);
    expect(graphqlKey(doc(name))).toBe(graphqlKey(doc(alpha)));
    expect(graphqlKey(doc(name))).not.toBe(graphqlKey(doc(Object.create(beta))));
    name.value = "beta";
    name.loc = { start: 20 };
    expect(graphqlKey(doc(name))).toBe(graphqlKey(doc(beta)));
  });
});

describe("oversized view identity", () => {
  it("retains sharing for fully compared views and explicit scope with exact byte ranges", () => {
    const small = new Uint8Array(65536);
    expect(compositeKey(small)).toBe(compositeKey(small));
    const big = Object.assign(new Uint8Array(65540).subarray(2, 65539), { tenant: "north" });
    const explicit = () => compositeKey(big.tenant, new DataView(big.buffer, big.byteOffset, big.byteLength));
    const north = explicit();
    expect(compositeKey(big)).not.toBe(compositeKey(big));
    expect(grpcKey("row", "get", { big })).not.toBe(grpcKey("row", "get", { big }));
    expect(graphqlKey("{viewer}", { big })).not.toBe(graphqlKey("{viewer}", { big }));
    new Uint8Array(big.buffer)[0] = 1;
    expect(explicit()).toBe(north);
    big.tenant = "south";
    const south = explicit();
    expect(south).not.toBe(north);
    big[0] = 1;
    expect(explicit()).not.toBe(south);
  });

  it("keeps oversized views separate in default batches while respecting a custom value key", async () => {
    const data = Object.assign(new Uint8Array(65537), { tenant: "north" });
    const batchFn = vi.fn(async (keys: typeof data[]) => keys.map(k => k.tenant));
    const plain = new Batcher({ batchFn });
    const scoped = new Batcher({ batchFn, keySerializer: k => k.tenant });
    expect(await plain.loadMany([data, data])).toEqual(["north", "north"]);
    expect(batchFn.mock.calls[0][0]).toHaveLength(2);
    expect(await scoped.loadMany([data, data])).toEqual(["north", "north"]);
    expect(batchFn.mock.calls[1][0]).toHaveLength(1);
  });

  it("does not reuse an earlier scope for the same large view in unary payloads, metadata or variables", async () => {
    const data = Object.assign(new Uint8Array(65537), { tenant: "north" });
    const rpc = coalescedGrpc("catalog", {
      async read(payload: typeof data) { return payload.tenant; },
      async lookup(_id: number, metadata: typeof data) { return metadata.tenant; },
    }, { methods: ["read", "lookup"], ttl: 5000 });
    const gql = coalescedGraphQL({
      async query(req: { query: string; variables: { data: typeof data } }) { return req.variables.data.tenant; },
    }, { ttl: 5000 });
    const c = new Coalescer({ ttl: 5000 });
    const load = () => Promise.all([rpc.read(data), rpc.lookup(1, data),
      dedupeGrpcCall(c, "catalog", "lookup", data, async () => data.tenant, { metadata: data }),
      gql.query({ query: "{ viewer }", variables: { data } })]);
    expect(await load()).toEqual(["north", "north", "north", "north"]);
    data.tenant = "south";
    expect(await load()).toEqual(["south", "south", "south", "south"]);
    c.invalidate();
  });
});
