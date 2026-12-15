/**
 * The three limits that used to be documented, and what became of them.
 * Each block shows the fix holding, how far it reaches, and what (if
 * anything) honestly remains.
 */
import { describe, it, expect, afterEach, vi } from "vitest";
import { createServer, request, type Server, type IncomingMessage, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { Coalescer, RedisDistributedCoalescer, createExpressMiddleware, type MiddlewareOptions } from "../src/index.js";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const HUNG = Symbol("hung");
const outcome = <T>(p: Promise<T>, ms = 200) => Promise.race([p, sleep(ms).then(() => HUNG as typeof HUNG)]);

// ══════════════════════════════════════════════════════════════════════
// Limit 1: dependencies formed before the middleware runs
// ══════════════════════════════════════════════════════════════════════

const servers: Server[] = [];
afterEach(async () => {
  await Promise.all(servers.splice(0).map((s) => new Promise((r) => s.close(() => r(null)))));
});

type Step = (req: any, res: ServerResponse, next: () => void) => void;

/** A tiny connect-style stack so middleware ORDER is explicit in each test. */
async function serve(...steps: Step[]): Promise<number> {
  const server = createServer((req: IncomingMessage, res: ServerResponse) => {
    let i = 0;
    const next = () => steps[i++]?.(req, res, next);
    next();
  });
  servers.push(server);
  return new Promise((r) => server.listen(0, "127.0.0.1", () => r((server.address() as AddressInfo).port)));
}

function get(port: number, path: string, headers: Record<string, string> = {}): Promise<string> {
  return new Promise((resolve, reject) => {
    const req = request({ host: "127.0.0.1", port, path, headers }, (res) => {
      let body = "";
      res.setEncoding("utf8");
      res.on("data", (c) => (body += c));
      res.on("end", () => resolve(body));
    });
    req.on("error", reject);
    req.end();
  });
}

describe("limit 1 (fixed): a dependency formed before the middleware runs", () => {
  // Earlier middleware reads a header and stores what it learned on the request.
  const resolveTenantInto = (prop: string): Step => (req, _res, next) => {
    req[prop] = { tenant: req.headers["x-tenant"] ?? "none" };
    next();
  };
  // The handler never touches the header itself, only the stored result.
  const handlerReading = (prop: string, counter: { n: number }): Step => (req, res) => {
    counter.n++;
    setTimeout(() => res.end(`data of ${req[prop].tenant}`), 25);
  };
  const coalesce = (opts: MiddlewareOptions = {}): Step => {
    const mw = createExpressMiddleware(opts);
    return (req, res, next) => mw(req, res, next);
  };
  const twoTenants = (port: number) =>
    Promise.all([get(port, "/data", { "x-tenant": "acme" }), sleep(5).then(() => get(port, "/data", { "x-tenant": "globex" }))]);

  it("FIXED: whatever property earlier middleware used, each tenant gets its own response", async () => {
    for (const prop of ["ctx", "account", "locals", "whateverItIsCalled", "user", "auth", "tenant"]) {
      const runs = { n: 0 };
      const port = await serve(resolveTenantInto(prop), coalesce(), handlerReading(prop, runs));
      expect(await twoTenants(port)).toEqual(["data of acme", "data of globex"]);
      expect(runs.n).toBe(2);
    }
  });

  it("FIXED for the cache too, and requests with the same state still share and cache", async () => {
    const runs = { n: 0 };
    const port = await serve(resolveTenantInto("ctx"), coalesce({ ttl: 500 }), handlerReading("ctx", runs));
    const call = (tenant: string) => get(port, "/data", { "x-tenant": tenant });
    expect(await Promise.all([call("acme"), call("acme"), call("globex"), call("globex")])).toEqual([
      "data of acme", "data of acme", "data of globex", "data of globex",
    ]);
    expect(runs.n).toBe(2);
    expect(await call("globex")).toBe("data of globex");
    expect(await call("acme")).toBe("data of acme");
    expect(runs.n).toBe(2); // both from cache
  });

  it("covers primitives, nested data, class instances with data, and several properties at once", async () => {
    class Principal { constructor(public id: string, public roles: string[]) {} }
    const attach: Array<(req: any, who: string) => void> = [
      (req, who) => { req.sessionID = who; },
      (req, who) => { req.flags = { beta: who === "acme", nested: { list: [who] } }; },
      (req, who) => { req.principal = new Principal(who, ["reader"]); },
      (req, who) => { req.a = 1; req.b = who; },
    ];
    for (const set of attach) {
      const runs = { n: 0 };
      const port = await serve(
        (req, _res, next) => { set(req, String(req.headers["x-tenant"])); req.seen = String(req.headers["x-tenant"]); next(); },
        coalesce(),
        (req, res) => { runs.n++; setTimeout(() => res.end(`data of ${req.seen}`), 25); }
      );
      expect(await twoTenants(port)).toEqual(["data of acme", "data of globex"]);
    }
  });

  it("does not split on plain bookkeeping, shared singletons, or properties you declare irrelevant", async () => {
    const pool = { name: "shared connection pool" };
    let seq = 0;
    const runs = { n: 0 };
    const port = await serve(
      (req, _res, next) => {
        req.id = `req-${++seq}`;        // built-in bookkeeping name
        req.log = { child: seq };       // built-in bookkeeping name
        req._startAt = process.hrtime(); // underscore-prefixed: private plumbing
        req.db = pool;                  // the same object for every request
        req.timer = { started: seq };   // declared irrelevant below
        next();
      },
      coalesce({ ignoreRequestProps: ["timer"] }),
      (_req, res) => { runs.n++; setTimeout(() => res.end("same for everyone"), 25); }
    );
    await Promise.all([get(port, "/x"), get(port, "/x"), get(port, "/x")]);
    expect(runs.n).toBe(1);
  });

  it("errs on the safe side: per-request state it cannot compare is never shared", async () => {
    const runs = { n: 0 };
    const port = await serve(
      // a closure created per request (e.g. a translator bound to the request's language)
      (req, _res, next) => { const lang = req.headers["accept-language"] ?? "en"; req.t = () => lang; next(); },
      coalesce(),
      (req, res) => { runs.n++; setTimeout(() => res.end(`lang ${req.t()}`), 25); }
    );
    expect(await Promise.all([
      get(port, "/x", { "accept-language": "fr" }),
      get(port, "/x", { "accept-language": "de" }),
    ])).toEqual(["lang fr", "lang de"]);
    expect(runs.n).toBe(2);
  });

  it("mounting the coalescer first still gives the most sharing (the read is observed precisely)", async () => {
    const runs = { n: 0 };
    const port = await serve(
      coalesce({ ttl: 500 }),
      (req, _res, next) => { const lang = req.headers["accept-language"] ?? "en"; req.t = () => lang; next(); },
      (req, res) => { runs.n++; setTimeout(() => res.end(`lang ${req.t()}`), 25); }
    );
    const call = (lang: string) => get(port, "/x", { "accept-language": lang });
    expect(await Promise.all([call("fr"), call("fr"), call("de")])).toEqual(["lang fr", "lang fr", "lang de"]);
    expect(runs.n).toBe(2);
    expect(await Promise.all([call("fr"), call("de")])).toEqual(["lang fr", "lang de"]);
    expect(runs.n).toBe(2);
  });

  it("REMAINS: state kept outside the request object (a side table keyed by the request) is invisible", async () => {
    const side = new WeakMap<object, string>();
    const runs = { n: 0 };
    const port = await serve(
      (req, _res, next) => { side.set(req, String(req.headers["x-tenant"])); next(); },
      coalesce(),
      (req, res) => { runs.n++; setTimeout(() => res.end(`data of ${side.get(req)}`), 25); }
    );
    expect(await twoTenants(port)).toEqual(["data of acme", "data of acme"]); // still shared
    // the same workarounds as before close it
    const port2 = await serve(
      (req, _res, next) => { side.set(req, String(req.headers["x-tenant"])); next(); },
      coalesce({ identity: (req) => side.get(req) }),
      (req, res) => { runs.n++; setTimeout(() => res.end(`data of ${side.get(req)}`), 25); }
    );
    expect(await twoTenants(port2)).toEqual(["data of acme", "data of globex"]);
  });
});

// ══════════════════════════════════════════════════════════════════════
// Limit 2: re-entrancy detection needs AsyncLocalStorage
// ══════════════════════════════════════════════════════════════════════

/** Load a private copy of the Coalescer as it behaves on a runtime without AsyncLocalStorage. */
async function loadWithoutAsyncContext(): Promise<typeof Coalescer> {
  const proc = process as unknown as { getBuiltinModule?: (id: string) => unknown };
  const original = proc.getBuiltinModule;
  proc.getBuiltinModule = (id: string) => (id === "node:async_hooks" ? undefined : original?.call(process, id));
  try {
    vi.resetModules();
    return (await import("../src/coalescer.js")).Coalescer;
  } finally {
    proc.getBuiltinModule = original;
    vi.resetModules();
  }
}

describe("limit 2 (fixed via the handle): re-entrancy without AsyncLocalStorage", () => {
  it("this runtime has it (so the detection tested elsewhere is active here)", () => {
    const proc = process as unknown as { getBuiltinModule?: (id: string) => any };
    expect(typeof proc.getBuiltinModule?.("node:async_hooks")?.AsyncLocalStorage).toBe("function");
  });

  it("FIXED without it: nested calls made before the function first awaits settle", async () => {
    const Bare = await loadWithoutAsyncContext();

    const a = new Bare();
    expect(await outcome(a.mutate("k", async () => a.dedupe("k", async () => 1)))).toBe(1);

    const b = new Bare();
    expect(await outcome(b.dedupe("k", async () => { await b.mutate("k", async () => {}); return 1; }))).toBe(1);

    const c = new Bare();
    expect(await outcome(c.mutate("k", async () => c.mutate("k", async () => 1)))).toBe(1);

    const d = new Bare();
    expect(await outcome(d.dedupe("k", async () => d.dedupe("k", async () => 1)))).toBe(1);
  });

  it("REMAINS without it: a nested call made AFTER an await, not through the handle, waits on itself", async () => {
    const Bare = await loadWithoutAsyncContext();
    const tick = () => new Promise((r) => setTimeout(r, 1));

    const a = new Bare();
    expect(await outcome(a.mutate("k", async () => { await tick(); return a.dedupe("k", async () => 1); }))).toBe(HUNG);
  });

  it("FIXED without it: a supplied asyncContext covers calls after an await too", async () => {
    const Bare = await loadWithoutAsyncContext();
    const { AsyncLocalStorage } = await import("node:async_hooks");
    const tick = () => new Promise((r) => setTimeout(r, 1));

    const a = new Bare({ asyncContext: new AsyncLocalStorage() });
    expect(await outcome(a.mutate("k", async () => { await tick(); return a.dedupe("k", async () => 1); }))).toBe(1);
  });

  it("WITH it, the same four shapes all settle", async () => {
    const a = new Coalescer();
    expect(await outcome(a.mutate("k", async () => a.dedupe("k", async () => 1)))).toBe(1);
    const b = new Coalescer();
    expect(await outcome(b.dedupe("k", async () => { await b.mutate("k", async () => {}); return 1; }))).toBe(1);
    const c = new Coalescer();
    expect(await outcome(c.mutate("k", async () => c.mutate("k", async () => 1)))).toBe(1);
    const d = new Coalescer();
    expect(await outcome(d.dedupe("k", async () => d.dedupe("k", async () => 1)))).toBe(1);
  });

  it("FIXED on every runtime: through the handle, the same four shapes settle without AsyncLocalStorage", async () => {
    const Bare = await loadWithoutAsyncContext();

    const a = new Bare({ ttl: 5_000 });
    let db = 1;
    await a.dedupe("k", async () => db);
    expect(await outcome(a.mutate("k", async (tx) => { db = 2; return tx.dedupe("k", async () => db); }))).toBe(2);
    expect(await a.dedupe("k", async () => db)).toBe(2);

    const b = new Bare({ ttl: 5_000 });
    expect(await outcome(b.dedupe("k", async (_signal, ctx) => { await ctx.mutate("k", async () => {}); return 1; }))).toBe(1);
    expect(b.hasCached("k")).toBe(false); // a read that mutated its own key is not cached

    const c = new Bare();
    expect(await outcome(c.mutate("k", async (tx) => tx.mutate("k", async () => 1)))).toBe(1);

    const d = new Bare();
    expect(await outcome(d.dedupe("k", async (_s, ctx) => (await ctx.dedupe("k", async () => 20)) + 1))).toBe(21);
    expect(d.size).toBe(0);
  });

  it("the handle follows the chain through other keys, and still coalesces what is not re-entrant", async () => {
    const Bare = await loadWithoutAsyncContext();
    const c = new Bare();

    // k (read) -> j (mutate) -> k again: recognised two levels down
    expect(await outcome(
      c.dedupe("k", (_s, ctx) => ctx.mutate("j", (tx) => tx.dedupe("k", async () => "deep")))
    )).toBe("deep");

    // a different key through the handle is an ordinary coalesced call
    let inner = 0;
    const slow = async () => { inner++; await sleep(15); return "v"; };
    const viaHandle = c.mutate("m", (tx) => Promise.all([tx.dedupe("other", slow), tx.dedupe("other", slow)]));
    const outside = c.dedupe("other", slow);
    expect(await Promise.all([viaHandle, outside])).toEqual([["v", "v"], "v"]);
    expect(inner).toBe(1);

    // outsiders are still held back while the handle's owner mutates
    let outsiderSawWrite = false;
    let writing = false;
    const m = c.mutate("w", async (tx) => { writing = true; await tx.dedupe("w", async () => 0); await sleep(25); writing = false; });
    await sleep(5);
    await c.dedupe("w", async () => { outsiderSawWrite = writing; });
    await m;
    expect(outsiderSawWrite).toBe(false);
  });

  it("NOT AFFECTED: everything that is not re-entrant works the same without it", async () => {
    const Bare = await loadWithoutAsyncContext();

    // coalescing + cache
    const c = new Bare({ ttl: 500 });
    let runs = 0;
    const fn = async () => { runs++; await sleep(10); return "v"; };
    expect(await Promise.all([c.dedupe("k", fn), c.dedupe("k", fn), c.dedupe("k", fn)])).toEqual(["v", "v", "v"]);
    expect(await c.dedupe("k", fn)).toBe("v");
    expect(runs).toBe(1);

    // mutate barrier + read-after-write
    let db = 1;
    let readDuringWrite = false;
    let writing = false;
    const m = c.mutate("k", async () => { writing = true; await sleep(20); db = 2; writing = false; });
    const r = c.dedupe("k", async () => { if (writing) readDuringWrite = true; return db; });
    expect(await r).toBe(2);
    await m;
    expect(readDuringWrite).toBe(false);

    // different keys nested inside each other are not re-entrant and never were a problem
    expect(await outcome(c.mutate("a", async () => c.dedupe("b", async () => "inner")))).toBe("inner");
    expect(await outcome(c.dedupe("x", async () => { await c.mutate("y", async () => {}); return "ok"; }))).toBe("ok");

    // queue + abort
    const q = new Bare({ maxInflight: 1, overflow: "queue" });
    const ac = new AbortController();
    const results = await Promise.allSettled([
      q.dedupe("1", () => sleep(15).then(() => 1)),
      q.dedupe("2", async () => 2),
      q.dedupe("3", async () => 3, { signal: ac.signal }),
      (async () => { await sleep(2); ac.abort(); })(),
    ]);
    expect(results.map((x) => x.status)).toEqual(["fulfilled", "fulfilled", "rejected", "fulfilled"]);
    expect(q.size + q.queueSize).toBe(0);
  });

  it("detection is not over-eager: only the same key on the same instance, in the same call chain", async () => {
    const c = new Coalescer();
    const other = new Coalescer();
    let runs = 0;
    const slow = async () => { runs++; await sleep(30); return runs; };

    // an unrelated caller arriving while a read is running still coalesces with it
    const first = c.dedupe("k", slow);
    await sleep(5);
    expect(await Promise.all([first, c.dedupe("k", slow)])).toEqual([1, 1]);

    // same key on ANOTHER instance, called from inside: independent, still coalesced there
    runs = 0;
    let otherRuns = 0;
    const inner = async () => { otherRuns++; await sleep(10); return "o"; };
    await c.dedupe("k", async () => Promise.all([other.dedupe("k", inner), other.dedupe("k", inner)]));
    expect(otherRuns).toBe(1);

    // a caller outside the mutation's call chain is held back by it, not treated as re-entrant
    let outsideSawWrite = false;
    let writing = false;
    const m = c.mutate("m", async () => { writing = true; await sleep(30); writing = false; });
    await sleep(5);
    await c.dedupe("m", async () => { outsideSawWrite = writing; });
    await m;
    expect(outsideSawWrite).toBe(false);

    // the call chain is followed across timers and awaits
    expect(await outcome(c.mutate("t", async () => {
      await sleep(5);
      return new Promise<number>((resolve) => setTimeout(() => resolve(c.dedupe("t", async () => 7)), 5));
    }))).toBe(7);
  });
});

// ══════════════════════════════════════════════════════════════════════
// Limit 3: the Redis freshness check compared pod clocks
// ══════════════════════════════════════════════════════════════════════

function fakeRedis(caps: { counter?: boolean } = {}) {
  const store = new Map<string, { v: string; exp: number }>();
  const listeners: Array<(ch: string, m: string) => void> = [];
  const live = (k: string) => { const e = store.get(k); return e && e.exp > Date.now() ? e : undefined; };
  const redis: any = {
    store,
    async get(k: string) { return live(k)?.v ?? null; },
    async set(k: string, v: string, _m: string, d: number, flag: string) {
      const e = live(k);
      if (flag === "XX" ? !e : e) return null;
      store.set(k, { v, exp: Date.now() + d });
      return "OK";
    },
    async publish(ch: string, m: string) { listeners.slice().forEach((l) => l(ch, m)); return 1; },
    async subscribe() {},
    async unsubscribe() {},
    on(_e: string, l: any) { listeners.push(l); return redis; },
    removeListener(_e: string, l: any) { const i = listeners.indexOf(l); if (i >= 0) listeners.splice(i, 1); return redis; },
  };
  if (caps.counter !== false) {
    redis.eval = async (script: string, _n: number, key: string, arg: string, ms?: string) => {
      if (script.includes('"incr"')) {
        const next = Number(live(key)?.v ?? 0) + 1;
        store.set(key, { v: String(next), exp: Date.now() + Number(arg) });
        return next;
      }
      const e = live(key);
      if (!e || e.v !== arg) return 0;
      if (script.includes("pexpire")) e.exp = Date.now() + Number(ms);
      else store.delete(key);
      return 1;
    };
  }
  return redis;
}

/**
 * Plays the part of another pod whose clock is off by `clockOffsetMs`. Like a
 * real pod it holds the lock, completes its work at `finishAfterMs`, reads the
 * arrival counter (reaching Redis `counterReadDelayMs` later), and gets the
 * outcome into Redis `announceDelayMs` after finishing, stamped with ITS clock.
 */
async function remotePod(
  redis: any,
  key: string,
  o: { clockOffsetMs: number; finishAfterMs: number; announceDelayMs: number; counterReadDelayMs?: number; counts?: boolean }
): Promise<{ finishedAt: number }> {
  const id = "remote-" + Math.random().toString(36).slice(2);
  await redis.set(`coalesce:${key}:lock`, id, "PX", 10_000, "NX");
  await sleep(o.finishAfterMs);
  const finishedAt = Date.now(); // true completion time
  const seqRead = (async () => {
    if (o.counts === false) return undefined;
    await sleep(o.counterReadDelayMs ?? 0);
    return Number((await redis.get(`coalesce:${key}:seq`)) ?? 0);
  })();
  void (async () => {
    await sleep(o.announceDelayMs);
    const payload = JSON.stringify({
      type: "success", id, at: finishedAt + o.clockOffsetMs, seq: await seqRead, data: "remote result",
    });
    await redis.set(`coalesce:${key}:result:${id}`, payload, "PX", 2_000, "NX");
    redis.store.delete(`coalesce:${key}:lock`);
    await redis.publish(`coalesce:pub:${key}`, payload);
  })();
  return { finishedAt };
}

describe("limit 3 (fixed via arrival order): a result that finished before the caller asked", () => {
  /** A caller that asks 10 ms after the remote work really finished, before that is visible in Redis. */
  async function lateCaller(o: {
    clockOffsetMs: number;
    clockSkewMs?: number;
    counter?: boolean;
    counterReadDelayMs?: number;
  }) {
    const redis = fakeRedis({ counter: o.counter });
    const local = new RedisDistributedCoalescer({ redis, pollIntervalMs: 3, waitTimeoutMs: 2_000, clockSkewMs: o.clockSkewMs });
    const { finishedAt } = await remotePod(redis, "k", {
      clockOffsetMs: o.clockOffsetMs, finishAfterMs: 20, announceDelayMs: 60,
      counterReadDelayMs: o.counterReadDelayMs, counts: o.counter,
    });
    await sleep(10);
    expect(Date.now()).toBeGreaterThan(finishedAt);
    return local.dedupe("k", async () => "fresh result");
  }

  it("FIXED: however far the other pod's clock runs ahead, the finished result is refused", async () => {
    for (const ahead of [0, 300, 60_000, 86_400_000]) {
      expect(await lateCaller({ clockOffsetMs: ahead })).toBe("fresh result");
    }
  });

  it("FIXED without any configuration: clockSkewMs is no longer needed for it", async () => {
    expect(await lateCaller({ clockOffsetMs: 300, clockSkewMs: 0 })).toBe("fresh result");
  });

  it("a caller that asked while the work was running still shares it (no extra executions)", async () => {
    for (const offset of [0, 300, 60_000]) {
      const redis = fakeRedis();
      const local = new RedisDistributedCoalescer({ redis, pollIntervalMs: 3, waitTimeoutMs: 2_000 });
      let localRuns = 0;
      const remote = remotePod(redis, "k", { clockOffsetMs: offset, finishAfterMs: 40, announceDelayMs: 5 });
      await sleep(10);
      expect(await local.dedupe("k", async () => { localRuns++; return "fresh result"; })).toBe("remote result");
      await remote;
      expect(localRuns).toBe(0);
    }
  });

  it("with arrival counter active, a clock running BEHIND still shares the result (no extra execution)", async () => {
    const redis = fakeRedis();
    const local = new RedisDistributedCoalescer({ redis, pollIntervalMs: 3, waitTimeoutMs: 2_000 });
    let localRuns = 0;
    const remote = remotePod(redis, "k", { clockOffsetMs: -300, finishAfterMs: 40, announceDelayMs: 5 });
    await sleep(10);
    expect(await local.dedupe("k", async () => { localRuns++; return "fresh result"; })).toBe("remote result");
    await remote;
    expect(localRuns).toBe(0);
  });

  it("real pods on both sides: no result ever predates its call, with clocks agreeing", async () => {
    const redis = fakeRedis();
    const opts = { redis, pollIntervalMs: 3, waitTimeoutMs: 2_000 };
    const a = new RedisDistributedCoalescer(opts);
    const b = new RedisDistributedCoalescer(opts);
    const finished: number[] = [];
    let runs = 0;
    const fn = async () => { const n = ++runs; await sleep(15); finished[n] = performance.now(); return n; };
    for (let i = 0; i < 25; i++) {
      const calls: Array<Promise<{ n: number; calledAt: number }>> = [];
      for (const pod of [a, b, a, b]) {
        await sleep(i % 7);
        const calledAt = performance.now();
        calls.push(pod.dedupe("k" + i, fn).then((n) => ({ n, calledAt })));
      }
      for (const { n, calledAt } of await Promise.all(calls)) {
        expect(finished[n]).toBeGreaterThan(calledAt);
      }
    }
    // the per-key counters exist and carry an expiry
    const counter = redis.store.get("coalesce:k0:seq");
    expect(Number(counter.v)).toBeGreaterThan(0);
    expect(counter.exp).toBeGreaterThan(Date.now());
  });

  it("REMAINS (a): a client that cannot count falls back to clocks alone, with clockSkewMs as before", async () => {
    expect(await lateCaller({ clockOffsetMs: 300, counter: false })).toBe("remote result");
    expect(await lateCaller({ clockOffsetMs: 300, counter: false, clockSkewMs: 500 })).toBe("fresh result");
    expect(await lateCaller({ clockOffsetMs: 0, counter: false })).toBe("fresh result");
  });

  it("REMAINS (b): when the executor's counter read reaches Redis after a late caller has taken its number", async () => {
    // the executor's read reaches Redis 30 ms late, after the late caller has already taken its number;
    // sequence-first trusts arrival <= seq regardless of pod clock offset or clockSkewMs
    expect(await lateCaller({ clockOffsetMs: 300, counterReadDelayMs: 30 })).toBe("remote result");
    expect(await lateCaller({ clockOffsetMs: 0, counterReadDelayMs: 30 })).toBe("remote result");
    expect(await lateCaller({ clockOffsetMs: 300, counterReadDelayMs: 30, clockSkewMs: 500 })).toBe("remote result");
    // when the executor's counter read finishes before the late caller arrives, the result is still refused
    expect(await lateCaller({ clockOffsetMs: 300, counterReadDelayMs: 0 })).toBe("fresh result");
  });
});

it("uses the AsyncContext.Variable interface when Node async hooks are unavailable", async () => {
  const { AsyncLocalStorage } = await import("node:async_hooks");
  const reads = vi.fn();
  class Variable {
    private storage = new AsyncLocalStorage<unknown>();
    get() { reads(); return this.storage.getStore(); }
    run<T>(value: unknown, fn: () => T) { return this.storage.run(value, fn); }
  }
  // Simulate the interface, without claiming a browser runtime test.
  vi.stubGlobal("AsyncContext", { Variable });
  try {
    const WithVariable = await loadWithoutAsyncContext();
    const c = new WithVariable();
    const result = c.mutate("item", async () => {
      await Promise.resolve();
      return c.dedupe("item", () => "inside");
    });
    expect(await outcome(result)).toBe("inside");
    expect(reads).toHaveBeenCalled();
  } finally {
    vi.unstubAllGlobals();
  }
});
