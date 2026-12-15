/**
 * Third round: findings from two independent reviews (security + concurrency).
 */
import { describe, it, expect, afterEach } from "vitest";
import { createServer, request, type Server, type IncomingMessage, type ServerResponse } from "node:http";
import { gzipSync, gunzipSync } from "node:zlib";
import type { AddressInfo } from "node:net";
import {
  Coalescer,
  StreamFlight,
  RedisDistributedCoalescer,
  coalescedFetch,
  coalescedGraphQL,
  coalescedGrpc,
  createExpressMiddleware,
  createWebMiddleware,
  canonicalHttpKey,
  normalizeUrlQuery,
  graphqlKey,
  stableStringify,
  strongHash,
  type MiddlewareOptions,
} from "../src/index.js";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

const servers: Server[] = [];
afterEach(async () => {
  await Promise.all(servers.splice(0).map((s) => new Promise((r) => s.close(() => r(null)))));
});

type Handler = (req: IncomingMessage, res: ServerResponse) => void;

async function serve(handler: Handler): Promise<number> {
  const server = createServer(handler);
  servers.push(server);
  return new Promise((r) => server.listen(0, "127.0.0.1", () => r((server.address() as AddressInfo).port)));
}

function withMiddleware(opts: MiddlewareOptions | Coalescer, route: Handler, before?: (req: any, res: any) => void): Handler {
  const mw = createExpressMiddleware(opts as any);
  return (req, res) => {
    before?.(req, res);
    mw(req, res, () => route(req, res));
  };
}

function rawGet(port: number, path: string, headers: Record<string, string> = {}) {
  return new Promise<{ status: number; body: Buffer; headers: Record<string, any> }>((resolve, reject) => {
    const req = request({ host: "127.0.0.1", port, path, headers }, (res) => {
      const chunks: Buffer[] = [];
      res.on("data", (c) => chunks.push(c));
      res.on("end", () => resolve({ status: res.statusCode ?? 0, body: Buffer.concat(chunks), headers: res.headers }));
    });
    req.on("error", reject);
    req.end();
  });
}

// ─── Security ─────────────────────────────────────────────────────────

describe("HTTP middleware keys", () => {
  it("keys on Host, so one host never receives or poisons another host's response", async () => {
    let runs = 0;
    const port = await serve(withMiddleware({ ttl: 300 }, (req, res) => {
      runs++;
      setTimeout(() => res.end(`site=${req.headers.host}`), 20);
    }));
    const get = (host: string) => rawGet(port, "/", { host }).then((r) => r.body.toString());

    expect(await Promise.all([get("evil.test"), get("bank.example"), get("bank.example")])).toEqual([
      "site=evil.test", "site=bank.example", "site=bank.example",
    ]);
    expect(runs).toBe(2);
    expect(await get("bank.example")).toBe("site=bank.example");
    expect(await get("evil.test")).toBe("site=evil.test");
  });

  it("URL text cannot imitate another caller's identity suffix", async () => {
    let served = 0;
    const port = await serve(withMiddleware({ ttl: 500, identity: (req) => req.headers["x-user"] }, (req, res) => {
      served++;
      if (req.url !== "/me") { res.statusCode = 404; res.end("no such page"); return; }
      res.end(`secret of ${req.headers["x-user"] ?? "nobody"}`);
    }));
    expect((await rawGet(port, "/me", { "x-user": "42" })).body.toString()).toBe("secret of 42");

    const idHash = strongHash(stableStringify([null, "42"]));
    for (const forged of [`/me:id:${idHash}`, `/me%20id:${idHash}`, `/me id:${idHash}`.replace(" ", "+")]) {
      const r = await rawGet(port, forged);
      expect(r.body.toString()).not.toContain("secret of 42");
    }
    expect(served).toBeGreaterThan(1);
  });

  it("keeps query encodings and trailing slashes the server can tell apart", () => {
    expect(normalizeUrlQuery("/item?id=%fe")).not.toBe(normalizeUrlQuery("/item?id=%ff"));
    expect(normalizeUrlQuery("/docs")).not.toBe(normalizeUrlQuery("/docs/"));
    expect(normalizeUrlQuery("/a?b=2&a=1&a=0")).toBe("/a?a=1&a=0&b=2");
    expect(normalizeUrlQuery("HTTPS://Example.COM/A?b=1&a=2")).toBe("https://example.com/A?a=2&b=1");
    expect(canonicalHttpKey("GET", "https://x.test/a/../b")).not.toBe(canonicalHttpKey("GET", "https://x.test/b"));
  });
});

describe("responses that must not be reused", () => {
  it("max-age=0, Pragma: no-cache and an expired Expires are not cached", async () => {
    let runs = 0;
    const port = await serve(withMiddleware({ ttl: 500 }, (req, res) => {
      runs++;
      if (req.url === "/a") res.setHeader("Cache-Control", "max-age=0, must-revalidate");
      if (req.url === "/b") res.setHeader("Pragma", "no-cache");
      if (req.url === "/c") res.setHeader("Expires", "0");
      if (req.url === "/d") res.setHeader("Cache-Control", "public, max-age=60");
      res.end("ok");
    }));
    for (const path of ["/a", "/a", "/b", "/b", "/c", "/c"]) await rawGet(port, path);
    expect(runs).toBe(6);
    runs = 0;
    for (const path of ["/d", "/d", "/d"]) await rawGet(port, path);
    expect(runs).toBe(1);
  });

  it("a Cache-Control given twice to writeHead is honoured", async () => {
    let runs = 0;
    const port = await serve(withMiddleware({ ttl: 500 }, (_req, res) => {
      runs++;
      res.writeHead(200, ["Cache-Control", "private", "Cache-Control", "max-age=5"]);
      res.end("ok");
    }));
    await rawGet(port, "/x");
    await rawGet(port, "/x");
    expect(runs).toBe(2);
  });

  it("bounds the cache by default and does not cache large bodies", async () => {
    const mw = createExpressMiddleware({ ttl: 60_000, maxCachedBodyBytes: 100 });
    const coal = new Coalescer({ ttl: 60_000 });
    let runs = 0;
    const port = await serve((req, res) => mw(req, res, () => { runs++; res.end(req.url!.startsWith("/big") ? "x".repeat(500) : "small"); }));
    for (let i = 0; i < 3; i++) await rawGet(port, "/big");
    expect(runs).toBe(3);
    for (let i = 0; i < 3; i++) await rawGet(port, "/small");
    expect(runs).toBe(4);
    expect(coal.cacheSize).toBe(0);
  });
});

describe("playing well with other middleware", () => {
  /** A minimal compression layer, wrapping res.write/end the way real ones do. */
  const compress = (req: any, res: any) => {
    if (!/gzip/.test(String(req.headers["accept-encoding"] ?? ""))) return;
    const end = res.end.bind(res);
    const chunks: Buffer[] = [];
    res.write = (c: any) => { chunks.push(Buffer.from(c)); return true; };
    res.end = (c?: any) => {
      if (c) chunks.push(Buffer.from(c));
      const zipped = gzipSync(Buffer.concat(chunks));
      res.setHeader("Content-Encoding", "gzip");
      res.setHeader("Content-Length", zipped.length);
      return end(zipped);
    };
  };

  it("with compression mounted before it, every request gets a correctly encoded body", async () => {
    let runs = 0;
    const port = await serve(withMiddleware({}, (_req, res) => {
      runs++;
      setTimeout(() => { res.setHeader("Content-Type", "text/plain"); res.end("hello ".repeat(50)); }, 25);
    }, compress));

    const results = await Promise.all([0, 5, 10].map((d) => sleep(d).then(() => rawGet(port, "/t", { "accept-encoding": "gzip" }))));
    expect(runs).toBe(1);
    for (const r of results) {
      expect(r.headers["content-encoding"]).toBe("gzip");
      expect(gunzipSync(r.body).toString()).toBe("hello ".repeat(50));
    }
  });

  it("does not remove a wrapper another middleware installed after it", async () => {
    const mw = createExpressMiddleware({ handlerTimeoutMs: 20 });
    let wrapperCalls = 0;
    const port = await serve((req, res) =>
      mw(req, res, () => {
        // a later middleware wraps end(), then the handler answers after our timeout fired
        const inner = res.end.bind(res);
        (res as any).end = (...args: any[]) => { wrapperCalls++; return (inner as any)(...args); };
        setTimeout(() => res.end("late answer"), 60);
      })
    );
    expect((await rawGet(port, "/slow")).body.toString()).toBe("late answer");
    expect(wrapperCalls).toBe(1);
  });
});

describe("web middleware limits", () => {
  const req = (path = "/x") => ({ method: "GET", url: `https://x.test${path}`, headers: new Headers() });

  it("a failing first handler does not fail the requests waiting behind it", async () => {
    const mw = createWebMiddleware();
    let n = 0;
    const handler = async () => { const mine = ++n; await sleep(15); if (mine === 1) throw new Error("boom"); return new Response("ok " + mine); };
    const results = await Promise.allSettled([mw(req(), handler), mw(req(), handler), mw(req(), handler)]);
    expect(results[0].status).toBe("rejected");
    expect(results.slice(1).map((r) => r.status)).toEqual(["fulfilled", "fulfilled"]);
  });

  it("a hung first handler releases the others after handlerTimeoutMs", async () => {
    const mw = createWebMiddleware({ handlerTimeoutMs: 30 });
    void mw(req(), () => new Promise<Response>(() => {}));
    const t0 = Date.now();
    const second = await mw(req(), async () => new Response("own"));
    expect(await second.text()).toBe("own");
    expect(Date.now() - t0).toBeLessThan(500);
  });

  it("does not buffer or cache bodies beyond maxBodyBytes, yet delivers them intact", async () => {
    const coal = new Coalescer({ ttl: 60_000 });
    const mw = createWebMiddleware(coal);
    const total = 3 * 1024 * 1024;
    let runs = 0;
    const big = async () => {
      runs++;
      let sent = 0;
      return new Response(new ReadableStream({
        pull(c) { if (sent >= total) c.close(); else { c.enqueue(new Uint8Array(64 * 1024).fill(7)); sent += 64 * 1024; } },
      }));
    };
    const sizes = await Promise.all([mw(req("/big"), big), mw(req("/big"), big)].map(async (p) => {
      const buf = new Uint8Array(await (await p).arrayBuffer());
      expect(buf.every((b) => b === 7)).toBe(true);
      return buf.byteLength;
    }));
    expect(sizes).toEqual([total, total]);
    expect(runs).toBe(2);
    expect(coal.cacheSize).toBe(0);
  });

  it("small responses are shared and cached, with independent bodies", async () => {
    const mw = createWebMiddleware({ ttl: 500 });
    let runs = 0;
    const handler = async () => { runs++; await sleep(10); return new Response(JSON.stringify({ n: runs }), { status: 201, headers: { "content-type": "application/json", "x-a": "1" } }); };
    const rs = await Promise.all([mw(req(), handler), mw(req(), handler)]);
    rs.push(await mw(req(), handler));
    for (const r of rs) {
      expect(r.status).toBe(201);
      expect(r.headers.get("x-a")).toBe("1");
      expect(await r.json()).toEqual({ n: 1 });
    }
    expect(runs).toBe(1);
  });
});

describe("stableStringify never equates observably different values", () => {
  it("opaque and exotic values", () => {
    class Cred { #secret: string; constructor(s: string) { this.#secret = s; } get() { return this.#secret; } }
    const pairs: Array<[unknown, unknown]> = [
      [new Headers({ authorization: "A" }), new Headers({ authorization: "B" })],
      [{ gen: () => "A" }, { gen: () => "B" }],
      [new Cred("A"), new Cred("B")],
      [new Error("a"), new Error("b")],
      [new Number(1), new Number(2)],
      [new URLSearchParams("u=1"), new URLSearchParams("u=2")],
      [new Uint8Array([1, 0]), new Uint16Array([1])],
      [Symbol("s"), Symbol("s")],
    ];
    for (const [a, b] of pairs) expect(stableStringify(a)).not.toBe(stableStringify(b));

    const fn = () => 1;
    expect(stableStringify({ fn })).toBe(stableStringify({ fn }));
    expect(stableStringify(new Headers({ a: "1", b: "2" }))).toBe(stableStringify(new Headers({ b: "2", a: "1" })));
    expect(stableStringify(Symbol.for("x"))).toBe(stableStringify(Symbol.for("x")));
  });

  it("gRPC calls with Headers-style or closure credentials are not shared", async () => {
    const raw = { whoami: async (_req: unknown, opts: any) => { await sleep(10); return opts.headers ? opts.headers.get("authorization") : opts.creds(); } };
    const client: any = coalescedGrpc("S", raw as any);
    expect(await Promise.all([
      client.whoami({}, { headers: new Headers({ authorization: "alice" }) }),
      client.whoami({}, { headers: new Headers({ authorization: "mallory" }) }),
    ])).toEqual(["alice", "mallory"]);
    expect(await Promise.all([client.whoami({}, { creds: () => "alice" }), client.whoami({}, { creds: () => "mallory" })])).toEqual(["alice", "mallory"]);
  });
});

describe("coalescedFetch keys on what is actually sent", () => {
  it("separates any differing header, ignores tracing headers, and does not cache no-store", async () => {
    let calls = 0;
    const f = coalescedFetch({ ttl: 300 }, (async (_i: any, init: any) => {
      calls++;
      await sleep(10);
      const h = new Headers(init?.headers);
      return new Response(`tenant ${h.get("x-tenant")}`, { headers: h.get("x-mode") === "nostore" ? { "cache-control": "no-store" } : {} });
    }) as typeof fetch);

    const texts = await Promise.all([
      f("https://x/t", { headers: { "x-tenant": "1", traceparent: "00-aaa" } }),
      f("https://x/t", { headers: { "x-tenant": "1", traceparent: "00-bbb" } }),
      f("https://x/t", { headers: { "x-tenant": "2" } }),
    ].map((p) => p.then((r) => r.text())));
    expect(texts).toEqual(["tenant 1", "tenant 1", "tenant 2"]);
    expect(calls).toBe(2);

    calls = 0;
    await f("https://x/n", { headers: { "x-mode": "nostore" } });
    await f("https://x/n", { headers: { "x-mode": "nostore" } });
    expect(calls).toBe(2);
  });
});

describe("GraphQL document handling", () => {
  it("comments and strings are understood, in linear time", () => {
    expect(graphqlKey("{ me { id # note\n secret } }")).not.toBe(graphqlKey("{ me { id # note secret } }"));
    expect(graphqlKey("{ a # it's \"quoted\n b(x: \"p  q\") }")).not.toBe(graphqlKey("{ a # it's \"quoted\n b(x: \"p q\") }"));
    expect(graphqlKey("{ a,  b }")).toBe(graphqlKey("{ a b }"));
    expect(graphqlKey('{ a(x: """block  "q" text""") }')).not.toBe(graphqlKey('{ a(x: """block "q" text""") }'));

    const hostile = '{ a(x: "' + '\\"'.repeat(200_000);
    const t0 = Date.now();
    graphqlKey(hostile);
    expect(Date.now() - t0).toBeLessThan(500);
  });

  it("detects mutations however they are separated, without being fooled by strings or field names", async () => {
    let calls = 0;
    const client = coalescedGraphQL({ query: async (_request: { query: string }) => { calls++; await sleep(5); return 1; } });
    const twice = async (query: string) => { calls = 0; await Promise.all([client.query({ query }), client.query({ query })]); return calls; };
    expect(await twice("query A{a}mutation B{pay}")).toBe(2);
    expect(await twice("# first\nmutation{pay}")).toBe(2);
    expect(await twice("subscription{ticks}")).toBe(2);
    expect(await twice('{ search(text: "mutation {x}") }')).toBe(1);
    expect(await twice("{ user { mutationCount } }")).toBe(1);
  });
});

// ─── Concurrency ──────────────────────────────────────────────────────

describe("mutate", () => {
  it("no read executes during a mutation, even when a second mutation follows the first immediately", async () => {
    for (const cfg of [{}, { maxInflight: 1, overflow: "queue" as const }]) {
      const c = new Coalescer(cfg);
      let db = 0;
      let mutating = false;
      let readDuringMutation = false;
      const read = async () => { if (mutating) readDuringMutation = true; const v = db; await sleep(5); return v; };
      const write = async () => { mutating = true; await sleep(15); db++; mutating = false; };

      const blocker = c.dedupe("other", () => sleep(10)); // occupies the slot in the queue config
      const m1 = c.mutate("k", write);
      const blocked = c.dedupe("k", read); // waits behind m1
      await m1;
      const m2 = c.mutate("k", write); // raised in the very tick the blocked read wakes up
      await m2;
      const after = await c.dedupe("k", read);
      await Promise.all([blocked, blocker]);

      expect(readDuringMutation).toBe(false);
      expect(after).toBe(2);
    }
  });

  it("waits for a read whose callers all left but whose work is still running", async () => {
    const c = new Coalescer();
    let readRunning = false;
    let overlapped = false;
    const ac = new AbortController();
    c.dedupe("k", async () => { readRunning = true; await sleep(40); readRunning = false; }, { signal: ac.signal }).catch(() => {});
    await sleep(5);
    ac.abort();
    await c.mutate("k", async () => { overlapped = readRunning; });
    expect(overlapped).toBe(false);
  });

  it("a caller waiting behind a mutation can still abort", async () => {
    const c = new Coalescer();
    const m = c.mutate("k", () => sleep(80));
    const ac = new AbortController();
    const t0 = Date.now();
    const p = c.dedupe("k", async () => 1, { signal: ac.signal });
    setTimeout(() => ac.abort(), 5);
    await expect(p).rejects.toThrow("aborted");
    expect(Date.now() - t0).toBeLessThan(50);
    await m;
  });
});

describe("background refresh obeys the same limits as any execution", () => {
  it("maxInflight", async () => {
    const c = new Coalescer({ ttl: 5, swr: 5_000, maxInflight: 1 });
    for (const k of ["a", "b", "c"]) await c.dedupe(k, async () => k);
    await sleep(15);
    let concurrent = 0;
    let max = 0;
    const slow = async () => { concurrent++; max = Math.max(max, concurrent); await sleep(20); concurrent--; return "new"; };
    expect(await Promise.all(["a", "b", "c"].map((k) => c.dedupe(k, slow)))).toEqual(["a", "b", "c"]);
    expect(max).toBe(1);
    await sleep(40);
  });

  it("the circuit breaker", async () => {
    const c = new Coalescer({ ttl: 5, swr: 5_000, circuitBreaker: { failureThreshold: 1, resetTimeoutMs: 10_000 } });
    await c.dedupe("stale", async () => "old");
    await c.dedupe("down", async () => { throw new Error("down"); }).catch(() => {});
    await sleep(15);
    let originCalls = 0;
    expect(await c.dedupe("stale", async () => { originCalls++; return "new"; })).toBe("old");
    await sleep(10);
    expect(originCalls).toBe(0);
  });
});

describe("circuit breaker trial slot", () => {
  it("is not freed by an older execution that never held it", async () => {
    const c = new Coalescer({ circuitBreaker: { failureThreshold: 1, resetTimeoutMs: 20, halfOpenSuccessThreshold: 5 } });
    const oldCtl = new AbortController();
    const old = c.dedupe("old", (s) => new Promise((_, rej) => s.addEventListener("abort", () => rej(new Error("aborted")))), { signal: oldCtl.signal });
    old.catch(() => {});
    await sleep(2);
    await c.dedupe("x", async () => { throw new Error("down"); }).catch(() => {});
    await sleep(30); // half-open now

    let concurrentTrials = 0;
    let maxTrials = 0;
    const trial = async () => { concurrentTrials++; maxTrials = Math.max(maxTrials, concurrentTrials); await sleep(30); concurrentTrials--; return "ok"; };
    const t1 = c.dedupe("t1", trial);
    await sleep(2);
    oldCtl.abort(); // the pre-existing flight ends while the trial is running
    await sleep(2);
    const t2 = await c.dedupe("t2", trial).catch((e: Error) => e.name);
    await t1;
    expect(t2).toBe("CircuitBreakerOpenError");
    expect(maxTrials).toBe(1);
  });
});

describe("overflow queue", () => {
  it("cancels the shared work when every caller of a dispatched group has left", async () => {
    const c = new Coalescer({ maxInflight: 1, overflow: "queue" });
    let aborted = false;
    const blocker = c.dedupe("a", () => sleep(15));
    const acs = [new AbortController(), new AbortController()];
    const work = (s: AbortSignal) => new Promise<string>((res, rej) => {
      const t = setTimeout(() => res("done"), 200);
      s.addEventListener("abort", () => { aborted = true; clearTimeout(t); rej(new Error("cancelled")); });
    });
    const callers = acs.map((ac) => c.dedupe("b", work, { signal: ac.signal }).catch((e: Error) => e.name));
    await blocker;
    await sleep(10); // group "b" is executing now
    acs[0].abort();
    await sleep(2);
    expect(aborted).toBe(false); // one caller still waiting
    acs[1].abort();
    expect(await Promise.all(callers)).toEqual(["AbortError", "AbortError"]);
    await sleep(5);
    expect(aborted).toBe(true);
    expect(c.size).toBe(0);
  });
});

describe("per-caller options on a shared execution", () => {
  it("each caller gets its own fallback, and nobody gets someone else's", async () => {
    const c = new Coalescer({ ttl: 500 });
    const failing = async () => { await sleep(10); throw new Error("origin down"); };
    const [a, b] = await Promise.allSettled([
      c.dedupe("k", failing, { fallback: () => "A's default" }),
      c.dedupe("k", failing),
    ]);
    expect(a).toEqual({ status: "fulfilled", value: "A's default" });
    expect(b.status).toBe("rejected");

    const [x, y] = await Promise.allSettled([
      c.dedupe("k2", failing),
      c.dedupe("k2", failing, { fallback: () => "Y's default" }),
    ]);
    expect(x.status).toBe("rejected");
    expect(y).toEqual({ status: "fulfilled", value: "Y's default" });
    expect(c.cacheSize).toBe(0);
  });

  it("tags of every caller sharing a flight are indexed", async () => {
    const c = new Coalescer({ ttl: 5_000 });
    const fn = async () => { await sleep(10); return 1; };
    await Promise.all([c.dedupe("k", fn, { tags: ["t1"] }), c.dedupe("k", fn, { tags: ["t2"] })]);
    c.invalidateTag("t2");
    expect(c.hasCached("k")).toBe(false);

    const flight = Promise.all([c.dedupe("j", fn, { tags: ["t1"] }), c.dedupe("j", fn, { tags: ["t2"] })]);
    c.invalidateTag("t2"); // mid-flight
    await flight;
    expect(c.hasCached("j")).toBe(false);
  });
});

describe("long cache lifetimes", () => {
  it("an entry with a lifetime beyond setTimeout's range is still cached", async () => {
    const c = new Coalescer({ ttl: 2 ** 31 + 1000 });
    let runs = 0;
    await c.dedupe("k", async () => ++runs);
    await sleep(20);
    expect(await c.dedupe("k", async () => ++runs)).toBe(1);
    c.invalidate();
  });
});

describe("streams", () => {
  it("two concurrent next() calls on one subscriber both settle", async () => {
    const flight = new StreamFlight<number>(10, () => {});
    flight.start(async function* () { await sleep(5); yield 1; await sleep(5); yield 2; }, new AbortController().signal);
    const it = flight.subscribe()[Symbol.asyncIterator]();
    const both = await Promise.race([Promise.all([it.next(), it.next()]), sleep(300).then(() => "hung")]);
    expect(both).toEqual([{ value: 1, done: false }, { value: 2, done: false }]);
  });
});

describe("RedisDistributedCoalescer", () => {
  function fakeRedis(latencyMs = 0) {
    const store = new Map<string, { v: string; exp: number }>();
    const listeners: Array<(ch: string, m: string) => void> = [];
    const live = (k: string) => { const e = store.get(k); return e && e.exp > Date.now() ? e : undefined; };
    const lag = () => (latencyMs ? sleep(latencyMs) : Promise.resolve());
    const redis: any = {
      async get(k: string) { await lag(); return live(k)?.v ?? null; },
      async set(k: string, v: string, _m: string, d: number, flag: string) {
        await lag();
        const e = live(k);
        if (flag === "NX" ? e : !e) return null;
        store.set(k, { v, exp: Date.now() + d });
        return "OK";
      },
      async eval(script: string, _n: number, key: string, id: string, ms?: string) {
        await lag();
        const e = live(key);
        if (!e || e.v !== id) return 0;
        if (script.includes("pexpire")) e.exp = Date.now() + Number(ms);
        else store.delete(key);
        return 1;
      },
      async publish(ch: string, m: string) { await lag(); listeners.slice().forEach((l) => l(ch, m)); return 1; },
      async subscribe() {},
      async unsubscribe() {},
      on(_e: string, l: any) { listeners.push(l); return redis; },
      removeListener(_e: string, l: any) { const i = listeners.indexOf(l); if (i >= 0) listeners.splice(i, 1); return redis; },
    };
    return redis;
  }

  it("a waiting pod never runs the work again just because the lock was freed before the broadcast arrived", async () => {
    for (let round = 0; round < 15; round++) {
      const redis = fakeRedis(2);
      const opts = { redis, pollIntervalMs: 3, waitTimeoutMs: 2_000 };
      const pods = [1, 2, 3].map(() => new RedisDistributedCoalescer(opts));
      let runs = 0;
      const fn = async () => { runs++; await sleep(20 + round); return "v"; };
      const first = pods[0].dedupe("k", fn);
      await sleep(8);
      expect(await Promise.all([first, pods[1].dedupe("k", fn), pods[2].dedupe("k", fn)])).toEqual(["v", "v", "v"]);
      expect(runs).toBe(1);
    }
  });

  it("a local caller arriving after the work finished gets a fresh execution, not the finished one", async () => {
    const redis = fakeRedis(10); // slow Redis: announcing takes a while
    const pod = new RedisDistributedCoalescer({ redis, pollIntervalMs: 3, waitTimeoutMs: 2_000 });
    let runs = 0;
    const fn = async () => ++runs;
    expect(await pod.dedupe("k", fn)).toBe(1);
    expect(await pod.dedupe("k", fn)).toBe(2); // called while the first is still being announced
  });

  it("only accepts broadcasts that identify the execution it is waiting for", async () => {
    const redis = fakeRedis();
    const a = new RedisDistributedCoalescer({ redis, pollIntervalMs: 10 });
    const b = new RedisDistributedCoalescer({ redis, pollIntervalMs: 10, waitTimeoutMs: 2_000 });
    const first = a.dedupe("g", async () => { await sleep(60); return "real"; });
    await sleep(10);
    const second = b.dedupe("g", async () => "own");
    await sleep(10);
    for (const junk of ["null", "{}", '{"type":"success"}', '{"type":"success","id":"someone-else","data":"forged"}']) {
      await redis.publish("coalesce:pub:g", junk);
    }
    expect(await Promise.all([first, second])).toEqual(["real", "real"]);
  });
});
