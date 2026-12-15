/**
 * Regression tests for the security / logic review findings.
 * Each test reproduces a bug that existed before the fix.
 */
import { describe, it, expect } from "vitest";
import { createHash } from "node:crypto";
import {
  Coalescer,
  StreamFlight,
  RedisDistributedCoalescer,
  coalescedFetch,
  coalescedGrpc,
  coalescedGraphQL,
  createExpressMiddleware,
  createWebMiddleware,
  canonicalHttpKey,
  grpcKey,
  graphqlKey,
  compositeKey,
  strongHash,
} from "../src/index.js";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

describe("keys are collision resistant", () => {
  it("strongHash is SHA-256", () => {
    for (const s of ["", "abc", "héllo wörld ✓", "x".repeat(55), "x".repeat(56), "x".repeat(64), "y".repeat(1000)]) {
      expect(strongHash(s)).toBe(createHash("sha256").update(s).digest("hex"));
    }
  });

  it("payloads that collide under djb2 get different keys", () => {
    expect(grpcKey("Svc", "GetUser", { id: "ab" })).not.toBe(grpcKey("Svc", "GetUser", { id: "bA" }));
    expect(graphqlKey("q", { id: "ab" })).not.toBe(graphqlKey("q", { id: "bA" }));
    expect(compositeKey("ab")).not.toBe(compositeKey("bA"));
  });

  it("is stable across key order and distinguishes Map / BigInt payloads", () => {
    expect(grpcKey("S", "M", { a: 1, b: 2 })).toBe(grpcKey("S", "M", { b: 2, a: 1 }));
    expect(grpcKey("S", "M", new Map([["id", 1]]))).not.toBe(grpcKey("S", "M", new Map([["id", 2]])));
    expect(grpcKey("S", "M", { id: 1n })).not.toBe(grpcKey("S", "M", { id: 2n }));
  });

  it("graphql whitespace normalisation leaves string literals alone", () => {
    expect(graphqlKey("{ a  }")).toBe(graphqlKey("{ a }"));
    expect(graphqlKey('{ a(x: "p  q") }')).not.toBe(graphqlKey('{ a(x: "p q") }'));
  });
});

describe("canonical HTTP key", () => {
  it("does not resolve paths differently from the router", () => {
    const real = canonicalHttpKey("GET", "/admin/users");
    expect(canonicalHttpKey("GET", "//evil.example/admin/users")).not.toBe(real);
    expect(canonicalHttpKey("GET", "/public/%2e%2e/admin/users")).not.toBe(real);
    expect(canonicalHttpKey("GET", "/public\\..\\admin/users")).not.toBe(real);
  });

  it("keeps meaningful query parameters", () => {
    expect(canonicalHttpKey("GET", "/quotes?symbol=EURUSD&timestamp=1700000000")).not.toBe(
      canonicalHttpKey("GET", "/quotes?symbol=EURUSD&timestamp=1600000000")
    );
  });

  it("never embeds header values in the key", () => {
    const key = canonicalHttpKey("GET", "/me", null, { authorization: "Bearer s3cret" }, { includeHeaders: ["authorization"] });
    expect(key).not.toContain("s3cret");
  });
});

function fakeRes() {
  const headers: Record<string, any> = {};
  const res: any = {
    statusCode: 200,
    headersSent: false,
    body: undefined as any,
    chunks: [] as string[],
    setHeader(k: string, v: any) { headers[k.toLowerCase()] = v; },
    getHeaders() { return { ...headers }; },
    status(c: number) { res.statusCode = c; return res; },
    write(chunk: any) { res.chunks.push(String(chunk)); res.headersSent = true; return true; },
    end(chunk?: any) { if (chunk != null) res.chunks.push(Buffer.from(chunk).toString()); res.headersSent = true; res.ended = true; return res; },
    // like Express: json -> send -> end
    send(b: any) { res.body = b; return res.end(typeof b === "string" ? b : JSON.stringify(b)); },
    json(b: any) { res.setHeader("content-type", "application/json"); return res.send(JSON.stringify(b)); },
  };
  return res;
}

describe("express middleware", () => {
  const handler = (req: any, res: any, counter: { n: number }) => {
    counter.n++;
    if (req.headers.authorization !== "Bearer alice") return res.status(401).json({ error: "unauthorized" });
    setTimeout(() => {
      res.setHeader("Set-Cookie", "sid=ALICE");
      res.json({ user: "alice" });
    }, 20);
  };

  it("never serves an authenticated response to a different caller", async () => {
    const mw = createExpressMiddleware({ ttl: 500 });
    const counter = { n: 0 };
    const run = (headers: any, url = "/me") => {
      const req = { method: "GET", url, headers };
      const res = fakeRes();
      mw(req, res, () => handler(req, res, counter));
      return res;
    };

    const alice1 = run({ authorization: "Bearer alice" });
    const alice2 = run({ authorization: "Bearer alice" });
    const anon = run({}, "/me?_t=1");
    await sleep(60);
    const anonLater = run({});
    await sleep(20);

    expect(JSON.parse(alice1.chunks.join(""))).toEqual({ user: "alice" });
    expect(JSON.parse(alice2.chunks.join(""))).toEqual({ user: "alice" });
    // a response that sets a cookie is made for one request: each ran its own handler
    expect(alice1.getHeaders()["set-cookie"]).toBe("sid=ALICE");
    expect(alice2.getHeaders()["set-cookie"]).toBe("sid=ALICE");
    expect(counter.n).toBe(4); // every request, authorised or not, ran its own handler

    expect(anon.statusCode).toBe(401);
    expect(anonLater.statusCode).toBe(401);
    expect(anon.chunks.join("")).not.toContain("alice");
    expect(anonLater.chunks.join("")).not.toContain("alice");
  });

  it("does not cache error responses or responses that set cookies", async () => {
    const mw = createExpressMiddleware({ ttl: 500 });
    let runs = 0;
    const run = () => {
      const req = { method: "GET", url: "/flaky", headers: {} };
      const res = fakeRes();
      mw(req, res, () => { runs++; res.status(500).json({ error: "boom" }); });
      return res;
    };
    run();
    await sleep(10);
    run();
    await sleep(10);
    expect(runs).toBe(2);
  });

  it("shares responses written with res.write() and ends the leader", async () => {
    const mw = createExpressMiddleware();
    let runs = 0;
    const run = () => {
      const req = { method: "GET", url: "/report", headers: {} };
      const res = fakeRes();
      mw(req, res, () => {
        runs++;
        res.write("part1,");
        setTimeout(() => { res.write("part2,"); res.end("part3"); }, 15);
      });
      return res;
    };
    const a = run();
    const b = run();
    await sleep(50);
    expect(runs).toBe(1);
    expect(a.ended).toBe(true);
    expect(a.chunks.join("")).toBe("part1,part2,part3");
    expect(b.chunks.join("")).toBe("part1,part2,part3");
  });

  it("releases waiting requests when the first handler never answers", async () => {
    const mw = createExpressMiddleware({ handlerTimeoutMs: 30 });
    let followerRan = false;
    const req = { method: "GET", url: "/stuck", headers: {} };
    mw(req, fakeRes(), () => { /* never responds */ });
    const res2 = fakeRes();
    mw(req, res2, () => { followerRan = true; res2.send("ok"); });
    await sleep(80);
    expect(followerRan).toBe(true);
  });
});

describe("web middleware", () => {
  it("separates identities and never shares a response that sets a cookie", async () => {
    const mw = createWebMiddleware();
    let calls = 0;
    const handler = (who: string) => async () => {
      calls++;
      await sleep(15);
      return new Response(who, { headers: { "set-cookie": `sid=${who}` } });
    };
    const req = (auth?: string) => ({ method: "GET", url: "https://x.test/me", headers: new Headers(auth ? { authorization: auth } : {}) });

    const [a1, a2, b] = await Promise.all([
      mw(req("alice"), handler("alice")),
      mw(req("alice"), handler("alice")),
      mw(req("bob"), handler("bob")),
    ]);
    expect(calls).toBe(3);
    expect(await a2.text()).toBe("alice");
    expect(await b.text()).toBe("bob");
    expect(a1.headers.get("set-cookie")).toBe("sid=alice");
    expect(a2.headers.get("set-cookie")).toBe("sid=alice");
  });
});

describe("coalescedFetch", () => {
  it("does not share responses across credentials or coalesce writes", async () => {
    let calls = 0;
    const base = (async (_input: any, init: any) => {
      calls++;
      await sleep(10);
      return new Response("for " + new Headers(init?.headers).get("authorization"));
    }) as typeof fetch;
    const f = coalescedFetch({}, base);

    const [a, a2, b] = await Promise.all([
      f("https://x/me", { headers: { authorization: "alice" } }),
      f("https://x/me", { headers: { authorization: "alice" } }),
      f("https://x/me", { headers: { authorization: "bob" } }),
    ]);
    expect(calls).toBe(2);
    expect(await a.text()).toBe("for alice");
    expect(await a2.text()).toBe("for alice");
    expect(await b.text()).toBe("for bob");

    calls = 0;
    await Promise.all([
      f("https://x/pay", { method: "POST", body: new URLSearchParams({ amount: "1" }) }),
      f("https://x/pay", { method: "POST", body: new URLSearchParams({ amount: "999" }) }),
      f("https://x/pay", { method: "POST", body: "same" }),
      f("https://x/pay", { method: "POST", body: "same" }),
    ]);
    expect(calls).toBe(4);

    calls = 0;
    await Promise.all([
      f(new Request("https://x/thing", { method: "DELETE" })),
      f(new Request("https://x/thing", { method: "DELETE" })),
    ]);
    expect(calls).toBe(2);
  });

  it("does not cache error responses", async () => {
    let calls = 0;
    const f = coalescedFetch({ ttl: 500 }, (async () => { calls++; return new Response("x", { status: 503 }); }) as typeof fetch);
    await f("https://x/a");
    await f("https://x/a");
    expect(calls).toBe(2);
  });
});

describe("coalescedGrpc", () => {
  const makeClient = () => {
    const state = { calls: 0 };
    const raw = {
      getUser: (req: any, o?: { signal?: AbortSignal; meta?: string }) =>
        new Promise((resolve, reject) => {
          state.calls++;
          const t = setTimeout(() => resolve(`user:${o?.meta ?? "-"}`), 40);
          o?.signal?.addEventListener("abort", () => { clearTimeout(t); reject(new Error("CANCELLED")); });
        }),
      close: () => "closed-sync",
    };
    return { raw, state };
  };

  it("one caller aborting does not cancel the shared call", async () => {
    const { raw } = makeClient();
    const client: any = coalescedGrpc("S", raw as any);
    const ac = new AbortController();
    const a = client.getUser({ id: 1 }, { signal: ac.signal });
    const b = client.getUser({ id: 1 });
    a.catch(() => {});
    await sleep(5);
    ac.abort();
    await expect(a).rejects.toThrow("aborted");
    await expect(b).resolves.toBe("user:-");
  });

  it("separates calls by metadata and leaves lifecycle methods alone", async () => {
    const { raw, state } = makeClient();
    const client: any = coalescedGrpc("S", raw as any);
    const [x, y] = await Promise.all([
      client.getUser({ id: 1 }, { meta: "token-A" }),
      client.getUser({ id: 1 }, { meta: "token-B" }),
    ]);
    expect(state.calls).toBe(2);
    expect(x).toBe("user:token-A");
    expect(y).toBe("user:token-B");
    expect(client.close()).toBe("closed-sync");
  });
});

describe("coalescedGraphQL", () => {
  it("never coalesces mutations", async () => {
    let calls = 0;
    const client = coalescedGraphQL({ query: async (_request: { query: string }) => { calls++; await sleep(10); return 1; } });
    await Promise.all([
      client.query({ query: "mutation { pay(amount: 1) }" }),
      client.query({ query: "mutation { pay(amount: 1) }" }),
    ]);
    expect(calls).toBe(2);
    calls = 0;
    await Promise.all([client.query({ query: "{ me }" }), client.query({ query: "{ me }" })]);
    expect(calls).toBe(1);
  });
});

describe("Coalescer core", () => {
  it("an aborted flight settling later does not evict the new flight", async () => {
    const c = new Coalescer();
    let runs = 0;
    const slow = (ms: number) => async () => { runs++; await sleep(ms); return runs; };
    const ac = new AbortController();
    c.dedupe("k", slow(40), { signal: ac.signal }).catch(() => {});
    await sleep(5);
    ac.abort();
    const p2 = c.dedupe("k", slow(150));
    await sleep(70);
    expect(c.has("k")).toBe(true);
    const p3 = c.dedupe("k", slow(10));
    await Promise.all([p2, p3]);
    expect(runs).toBe(2);
  });

  it("client aborts do not open the circuit breaker", async () => {
    const c = new Coalescer({ circuitBreaker: { failureThreshold: 2, resetTimeoutMs: 10_000 } });
    const fn = (s: AbortSignal) =>
      new Promise<string>((_, rej) => s.addEventListener("abort", () => rej(new DOMException("x", "AbortError"))));
    for (let i = 0; i < 3; i++) {
      const ac = new AbortController();
      const p = c.dedupe("k" + i, fn, { signal: ac.signal }).catch(() => {});
      await sleep(3);
      ac.abort();
      await p;
      await sleep(3);
    }
    await expect(c.dedupe("healthy", async () => "ok")).resolves.toBe("ok");
    expect(c.getMetrics().originErrors).toBe(0);
  });

  it("half-open admits a single trial at a time", async () => {
    const c = new Coalescer({ circuitBreaker: { failureThreshold: 1, resetTimeoutMs: 20 } });
    await c.dedupe("a", async () => { throw new Error("down"); }).catch(() => {});
    await sleep(30);
    let runs = 0;
    const results = await Promise.allSettled(
      ["x", "y", "z"].map((k) => c.dedupe(k, async () => { runs++; await sleep(10); return k; }))
    );
    expect(runs).toBe(1);
    expect(results.filter((r) => r.status === "rejected")).toHaveLength(2);
  });

  it("fallback values are not cached", async () => {
    const c = new Coalescer({ ttl: 5000 });
    await c.dedupe("f", async () => { throw new Error("down"); }, { fallback: () => "DEGRADED" });
    expect(await c.dedupe("f", async () => "REAL")).toBe("REAL");
  });

  it("queued callers of one key share one execution and nobody is stranded", async () => {
    for (const ttl of [0, 1000]) {
      const c = new Coalescer({ maxInflight: 1, overflow: "queue", ttl, queueTimeoutMs: 300 });
      let bRuns = 0;
      let cRuns = 0;
      const res = await Promise.allSettled([
        c.dedupe("A", async () => { await sleep(15); return "a"; }),
        ...Array.from({ length: 5 }, () => c.dedupe("B", async () => { bRuns++; await sleep(15); return "b"; })),
        c.dedupe("C", async () => { cRuns++; return "c"; }),
      ]);
      expect(res.map((r) => (r.status === "fulfilled" ? r.value : "ERR"))).toEqual(["a", "b", "b", "b", "b", "b", "c"]);
      expect(bRuns).toBe(1);
      expect(cRuns).toBe(1);
      expect(c.queueSize).toBe(0);
      expect(c.getMetrics().totalRequests).toBe(7);
    }
  });

  it("an aborted queued caller does not stall the queue", async () => {
    const c = new Coalescer({ maxInflight: 1, overflow: "queue", queueTimeoutMs: 300 });
    const ac = new AbortController();
    const a = c.dedupe("A", async () => { await sleep(20); return "a"; });
    const b = c.dedupe("B", async () => "b", { signal: ac.signal });
    const d = c.dedupe("D", async () => "d");
    b.catch(() => {});
    await sleep(2);
    ac.abort();
    await expect(b).rejects.toThrow("aborted");
    expect(await a).toBe("a");
    expect(await d).toBe("d");
  });

  it("concurrent mutations on one key are serialized and keep the barrier up", async () => {
    const c = new Coalescer();
    const order: string[] = [];
    const m1 = c.mutate("k", async () => { order.push("m1:start"); await sleep(20); order.push("m1:end"); });
    const m2 = c.mutate("k", async () => { order.push("m2:start"); await sleep(40); order.push("m2:end"); });
    await sleep(30);
    const read = c.dedupe("k", async () => { order.push("read"); });
    await Promise.all([m1, m2, read]);
    expect(order).toEqual(["m1:start", "m1:end", "m2:start", "m2:end", "read"]);
  });

  it("invalidate during an in-flight read prevents caching the old value", async () => {
    const c = new Coalescer({ ttl: 5000 });
    let db = "old";
    const read = async () => { const v = db; await sleep(20); return v; };
    const p = c.dedupe("k", read);
    await sleep(5);
    db = "new";
    c.invalidate("k");
    expect(await p).toBe("old");
    expect(c.hasCached("k")).toBe(false);
    expect(await c.dedupe("k", read)).toBe("new");
  });

  it("a throwing callback neither crashes nor skips caching", async () => {
    const unhandled: unknown[] = [];
    const onUnhandled = (e: unknown) => unhandled.push(e);
    process.on("unhandledRejection", onUnhandled);
    try {
      const c = new Coalescer({
        ttl: 1000,
        onSettle: () => { throw new Error("cb bug"); },
        onCoalesce: () => { throw new Error("cb bug"); },
      });
      await Promise.all([c.dedupe("k", async () => 1), c.dedupe("k", async () => 1)]);
      await sleep(10);
      expect(unhandled).toHaveLength(0);
      expect(c.hasCached("k")).toBe(true);
    } finally {
      process.off("unhandledRejection", onUnhandled);
    }
  });

  it("invalidatePattern works with global regexes", async () => {
    const c = new Coalescer({ ttl: 5000 });
    for (const k of ["user:1", "user:2", "user:3", "user:4"]) await c.dedupe(k, async () => 1);
    c.invalidatePattern(/user:/g);
    expect(c.cacheSize).toBe(0);
  });

  it("hasCached does not refresh LRU recency", async () => {
    const c = new Coalescer({ ttl: 5000, maxEntries: 2 });
    await c.dedupe("a", async () => 1);
    await c.dedupe("b", async () => 1);
    c.hasCached("a");
    await c.dedupe("c", async () => 1);
    expect(c.hasCached("a")).toBe(false);
    expect(c.hasCached("b")).toBe(true);
  });

  it("SWR background refresh survives the triggering caller's abort", async () => {
    const c = new Coalescer({ ttl: 10, swr: 5000 });
    let v = 1;
    await c.dedupe("k", async () => v);
    await sleep(20);
    v = 2;
    const ac = new AbortController();
    let refreshAborted = false;
    await c.dedupe("k", async (s) => { s.addEventListener("abort", () => (refreshAborted = true)); await sleep(15); return v; }, { signal: ac.signal });
    ac.abort();
    await sleep(40);
    expect(refreshAborted).toBe(false);
    expect(await c.dedupe("k", async () => 99)).toBe(2);
  });
});

describe("dedupeStream", () => {
  it("a late joiner always receives the complete stream", async () => {
    const c = new Coalescer();
    let starts = 0;
    async function* src() { starts++; for (let i = 0; i < 100; i++) { yield i; await sleep(1); } }
    const collect = async (it: AsyncIterable<number>) => { const out: number[] = []; for await (const x of it) out.push(x); return out; };
    const expected = Array.from({ length: 100 }, (_, i) => i);

    const p1 = collect(c.dedupeStream("s", src, { replayBuffer: 50 }));
    await sleep(20);
    const p2 = collect(c.dedupeStream("s", src, { replayBuffer: 50 })); // within buffer: joins
    await sleep(110);
    const p3 = collect(c.dedupeStream("s", src, { replayBuffer: 50 })); // buffer overflowed: fresh upstream
    expect(await p1).toEqual(expected);
    expect(await p2).toEqual(expected);
    expect(await p3).toEqual(expected);
    expect(starts).toBe(2);
  });

  it("a throwing factory does not poison the key", async () => {
    const c = new Coalescer();
    expect(() => c.dedupeStream("bad", () => { throw new Error("boom"); })).toThrow("boom");
    expect(c.hasStream("bad")).toBe(false);
    const out: number[] = [];
    for await (const x of c.dedupeStream("bad", async function* () { yield 1; })) out.push(x);
    expect(out).toEqual([1]);
  });

  it("aborts the upstream when every subscriber leaves, without evicting a newer flight", async () => {
    const c = new Coalescer();
    let aborted = 0;
    let produced = 0;
    const factory = (signal: AbortSignal) => {
      signal.addEventListener("abort", () => aborted++);
      return {
        [Symbol.asyncIterator]() {
          return { async next() { await sleep(5); produced++; return { done: false as const, value: produced }; } };
        },
      } as AsyncIterable<number>;
    };
    const ac = new AbortController();
    const first = (async () => { for await (const _ of c.dedupeStream("llm", factory, { signal: ac.signal })) { /* drain */ } })().catch(() => {});
    await sleep(20);
    ac.abort();
    await first;
    expect(aborted).toBe(1);

    const ac2 = new AbortController();
    const second = (async () => { for await (const _ of c.dedupeStream("llm", factory, { signal: ac2.signal })) { /* drain */ } })().catch(() => {});
    await sleep(30); // the abandoned first flight's pump finishes in this window
    expect(c.hasStream("llm")).toBe(true);
    ac2.abort();
    await second;
    expect(c.hasStream("llm")).toBe(false);
  });

  it("drops a subscriber that falls too far behind instead of buffering forever", async () => {
    const flight = new StreamFlight<number>(10, () => {});
    async function* src() { for (let i = 0; i < 50; i++) { yield i; await Promise.resolve(); } }
    flight.start(src, new AbortController().signal);
    const slow = flight.subscribe(undefined, 5)[Symbol.asyncIterator]();
    await sleep(20);
    await expect((async () => { for (;;) { const r = await slow.next(); if (r.done) return; } })()).rejects.toThrow("behind");
  });

  it("a subscriber joining an errored flight sees the error", async () => {
    const flight = new StreamFlight<number>(10, () => {});
    flight.start(async function* () { yield 1; throw new Error("upstream died"); }, new AbortController().signal);
    await sleep(10);
    await expect((async () => { for await (const _ of flight.subscribe()) { /* drain */ } })()).rejects.toThrow("upstream died");
  });
});

describe("RedisDistributedCoalescer", () => {
  function fakeRedis(withRelease: boolean) {
    const clock = { now: 0 };
    const store = new Map<string, { v: string; exp: number }>();
    const listeners: Array<(ch: string, m: string) => void> = [];
    const live = (k: string) => { const e = store.get(k); return e && e.exp > clock.now ? e : undefined; };
    const redis: any = {
      async get(k: string) { return live(k)?.v ?? null; },
      async set(k: string, v: string, _m: string, d: number) { if (live(k)) return null; store.set(k, { v, exp: clock.now + d }); return "OK"; },
      async publish(ch: string, m: string) { queueMicrotask(() => listeners.slice().forEach((l) => l(ch, m))); return 1; },
      async subscribe() {},
      async unsubscribe() {},
      on(_e: string, l: any) { listeners.push(l); return redis; },
      removeListener(_e: string, l: any) { const i = listeners.indexOf(l); if (i >= 0) listeners.splice(i, 1); return redis; },
    };
    if (withRelease) {
      redis.eval = async (_script: string, _n: number, key: string, id: string) => {
        if (live(key)?.v === id) { store.delete(key); return 1; }
        return 0;
      };
    }
    return { redis, clock, store, listeners };
  }

  for (const withRelease of [true, false]) {
    it(`later calls never time out behind a finished flight (release=${withRelease})`, async () => {
      const { redis, clock, listeners } = fakeRedis(withRelease);
      const d = new RedisDistributedCoalescer({ redis, waitTimeoutMs: 300, pollIntervalMs: 10, allowNonRenewableLocks: true });
      let runs = 0;
      const fn = async () => ++runs;
      expect(await d.dedupe("k", fn)).toBe(1);
      for (const advance of [1000, 5000, 3000]) {
        clock.now += advance;
        const r = await d.dedupe("k", fn);
        expect(typeof r).toBe("number");
      }
      // with a releasable lock every sequential call runs fresh
      if (withRelease) expect(runs).toBe(4);
      expect(listeners).toHaveLength(0);
    });
  }

  it("a successful fn stays successful even if its result cannot be serialised", async () => {
    const { redis } = fakeRedis(true);
    const d = new RedisDistributedCoalescer({ redis });
    expect(await d.dedupe("big", async () => ({ id: 10n }))).toEqual({ id: 10n });
  });

  it("a successful fn stays successful even if publish fails", async () => {
    const { redis } = fakeRedis(true);
    redis.publish = async () => { throw new Error("redis down"); };
    const d = new RedisDistributedCoalescer({ redis });
    expect(await d.dedupe("k", async () => "ok")).toBe("ok");
  });

  it("a waiting pod that misses the publish still gets the outcome, errors included", async () => {
    const { redis } = fakeRedis(false); // lock stays held, as with a client lacking eval/del
    redis.publish = async () => 0; // the broadcast is lost
    const podA = new RedisDistributedCoalescer({ redis, pollIntervalMs: 10, allowNonRenewableLocks: true });
    const podB = new RedisDistributedCoalescer({ redis, pollIntervalMs: 10, waitTimeoutMs: 500, allowNonRenewableLocks: true });
    let runs = 0;
    const a = podA.dedupe("k", async () => { runs++; await sleep(30); throw new Error("payment failed"); });
    a.catch(() => {});
    await sleep(5);
    await expect(podB.dedupe("k", async () => { runs++; return "x"; })).rejects.toThrow("payment failed");
    await expect(a).rejects.toThrow("payment failed");
    expect(runs).toBe(1);
  });

});
