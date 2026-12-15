/**
 * Regressions from the fifth review round.
 */
import { describe, it, expect, afterEach } from "vitest";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import express from "express";
import {
  Batcher,
  Coalescer,
  CircuitBreaker,
  TracedCoalescer,
  executeWithRetry,
  createExpressMiddleware,
  createWebMiddleware,
  coalescedFetch,
  coalescedGraphQL,
  coalescedGrpc,
  normalizeUrlQuery,
  stableStringify,
  strongHash,
  grpcKey,
  RedisDistributedCoalescer,
} from "../src/index.js";
import { inspect } from "node:util";
import { RespRedis, startRedisServer, waitUntilReady } from "./helpers/resp-redis.js";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const within = <T>(p: Promise<T>, ms = 500) =>
  Promise.race([p, sleep(ms).then(() => Promise.reject(new Error("did not settle")))]);

describe("Batcher", () => {
  it("does not hand one key's result to a different key of another type", async () => {
    const b = new Batcher<unknown, string>({ batchFn: async (keys) => keys.map((k) => `${typeof k}:${String(k)}`) });
    const [a, c] = await Promise.all([b.load("1"), b.load(1)]);
    expect(a).toBe("string:1");
    expect(c).toBe("number:1");
  });

  it("tells apart keys that JSON.stringify collapses", async () => {
    const b = new Batcher<Map<string, number>, string>({
      batchFn: async (keys) => keys.map((k) => [...k.keys()].join()),
    });
    const [a, c] = await Promise.all([b.load(new Map([["a", 1]])), b.load(new Map([["b", 2]]))]);
    expect([a, c]).toEqual(["a", "b"]);
  });

  it("still merges equal object keys whatever their property order", async () => {
    let sent = 0;
    const b = new Batcher<Record<string, number>, number>({
      batchFn: async (keys) => ((sent += keys.length), keys.map((k) => k.a)),
    });
    await Promise.all([b.load({ a: 1, b: 2 }), b.load({ b: 2, a: 1 })]);
    expect(sent).toBe(1);
  });

  it("accepts BigInt keys instead of hanging the batch", async () => {
    const b = new Batcher<unknown, string>({ batchFn: async (keys) => keys.map(String) });
    expect(await within(Promise.all([b.load(10n), b.load("x")]))).toEqual(["10", "x"]);
  });

  it("rejects only the caller whose key cannot be serialised", async () => {
    const b = new Batcher<string, string>({
      batchFn: async (keys) => keys,
      keySerializer: (k) => {
        if (k === "bad") throw new Error("ser");
        return k;
      },
    });
    const bad = b.load("bad");
    const good = b.load("good");
    await expect(within(bad)).rejects.toThrow("ser");
    expect(await within(good)).toBe("good");
  });

  it("drains with a nonsensical maxBatchSize", async () => {
    for (const size of [0, -1, NaN]) {
      const b = new Batcher<string, string>({ batchFn: async (keys) => keys, maxBatchSize: size });
      expect(await within(b.load("a"))).toBe("a");
    }
  });

  it("gives a load after a full batch its own full delay", async () => {
    const b = new Batcher<string, number>({
      batchFn: async (keys) => keys.map(() => performance.now()),
      maxBatchSize: 2,
      delayMs: 80,
    });
    void b.load("a");
    void b.load("b"); // batch full: sent now, the 80 ms timer must not linger
    await sleep(50);
    const asked = performance.now();
    const sentAt = await b.load("c");
    expect(sentAt - asked).toBeGreaterThanOrEqual(70);
  });

  it("splits more keys than maxBatchSize into several calls and answers all", async () => {
    const sizes: number[] = [];
    const b = new Batcher<number, number>({
      batchFn: async (keys) => (sizes.push(keys.length), keys.map((k) => k * 2)),
      maxBatchSize: 3,
    });
    const out = await within(b.loadMany([1, 2, 3, 4, 5, 6, 7]));
    expect(out).toEqual([2, 4, 6, 8, 10, 12, 14]);
    expect(Math.max(...sizes)).toBeLessThanOrEqual(3);
    expect(sizes.reduce((a, c) => a + c, 0)).toBe(7);
  });
});

describe("executeWithRetry", () => {
  it("runs once when attempts is not a number", async () => {
    expect(await executeWithRetry(async () => 1, { attempts: NaN })).toBe(1);
  });

  it("keeps retrying and keeps the real error when onRetry throws", async () => {
    let calls = 0;
    await expect(
      executeWithRetry(
        async () => {
          calls++;
          throw new Error("orig");
        },
        {
          attempts: 3,
          backoffMs: 1,
          onRetry: () => {
            throw new Error("observer");
          },
        }
      )
    ).rejects.toThrow("orig");
    expect(calls).toBe(3);
  });
});

describe("TracedCoalescer", () => {
  it("passes the re-entrancy handle through to the callback", async () => {
    const span = {
      setAttribute() {
        return this;
      },
      recordException() {},
      setStatus() {
        return this;
      },
      end() {},
      spanContext: () => ({ traceId: "t", spanId: "s" }),
    };
    const traced = new TracedCoalescer(new Coalescer(), { tracer: { startSpan: () => span } });
    const out = await within(
      traced.dedupe("outer", (_signal, ctx) => ctx.dedupe("inner", () => "nested"))
    );
    expect(out).toBe("nested");
  });
});

describe("Coalescer", () => {
  it("does not deadlock when a read mutates its own key while another mutation arrives", async () => {
    for (const viaHandle of [true, false]) {
      const c = new Coalescer();
      const order: string[] = [];
      const read = c.dedupe("k", async (_s, ctx) => {
        await sleep(20); // the outside mutation arrives meanwhile
        await (viaHandle ? ctx : c).mutate("k", async () => void order.push("inner"));
        return "read-done";
      });
      await sleep(5);
      const outside = c.mutate("k", async () => (order.push("outer"), "outer-done"));
      expect(await within(read)).toBe("read-done");
      expect(await within(outside)).toBe("outer-done");
      expect(order).toEqual(["inner", "outer"]);
      expect(await within(c.dedupe("k", async () => "fresh"))).toBe("fresh");
    }
  });

  it("gives a caller that arrives after invalidate() a fresh read, not the flight in progress", async () => {
    const c = new Coalescer();
    let db = "v1";
    const read = async () => {
      const seen = db;
      await sleep(30);
      return seen;
    };
    const early = c.dedupe("k", read);
    await sleep(5);
    db = "v2";
    c.invalidate("k");
    const late = c.dedupe("k", read);
    expect(await early).toBe("v1");
    expect(await within(late)).toBe("v2");
  });

  it("stops treating work left behind by a finished execution as re-entrant", async () => {
    const c = new Coalescer();
    let runs = 0;
    let later!: Promise<number[]>;
    await c.dedupe("cfg", async () => {
      later = sleep(10).then(() =>
        Promise.all([1, 2, 3].map(() => c.dedupe("cfg", async () => (await sleep(10), ++runs))))
      );
      return 0;
    });
    expect(await later).toEqual([1, 1, 1]); // coalesced again: one execution
  });

  it("a kept handle no longer bypasses a later mutation", async () => {
    const c = new Coalescer();
    let saved!: Parameters<Parameters<Coalescer["mutate"]>[1]>[0];
    await c.mutate("k", async (tx) => void (saved = tx));
    let writing = false;
    const m = c.mutate("k", async () => {
      writing = true;
      await sleep(30);
      writing = false;
    });
    await sleep(5);
    const saw = await within(saved.dedupe("k", async () => writing));
    await m;
    expect(saw).toBe(false);
  });

  it("reports prime() truthfully and indexes tags named on a cache hit", async () => {
    expect(new Coalescer().prime("k", undefined)).toBe(false); // caching is off
    const c = new Coalescer({ ttl: 10_000 });
    expect(c.prime("n", NaN)).toBe(true);
    let n = 0;
    await c.dedupe("k", async () => ++n);
    await c.dedupe("k", async () => ++n, { tags: ["t"] }); // cache hit
    c.invalidateTag("t");
    expect(await c.dedupe("k", async () => ++n)).toBe(2);
  });

  it("does not let an older in-flight read overwrite a primed value", async () => {
    const c = new Coalescer({ ttl: 10_000 });
    const slow = c.dedupe("k", async () => (await sleep(20), "old"));
    await sleep(5);
    c.prime("k", "new");
    await slow;
    expect(await c.dedupe("k", async () => "refetched")).toBe("new");
  });

  it("keeps a queued caller's place while a mutation holds its key", async () => {
    const c = new Coalescer({ maxInflight: 1, overflow: "queue", maxQueueSize: 1 });
    const a = c.dedupe("a", async () => (await sleep(30), "a"));
    const k = c.dedupe("k", async () => "k"); // queued behind a
    const m = c.mutate("k", async () => void (await sleep(60)));
    await a; // slot free, but k is held by the mutation
    const z = c.dedupe("z", async () => (await sleep(80), "z")); // takes the slot
    expect(await within(k, 1000)).toBe("k");
    await Promise.all([m, z]);
  });
});

describe("CircuitBreaker", () => {
  it("ignores a report from a trial that was given up on", async () => {
    const b = new CircuitBreaker({ failureThreshold: 1, resetTimeoutMs: 20, halfOpenSuccessThreshold: 1 });
    b.recordFailure();
    await sleep(25);
    const t1 = b.acquire(); // never reports in time
    await sleep(25);
    const t2 = b.acquire(); // slot expired: a new trial takes over
    expect(t1).not.toBe(t2);
    b.recordSuccess(t1); // stale
    expect(b.getState()).toBe("HALF_OPEN");
    expect(() => b.acquire()).toThrow(); // t2 still holds the slot
    b.recordSuccess(t2);
    expect(b.getState()).toBe("CLOSED");
  });
});

describe("keys", () => {
  it("tells apart strings that differ only in an unpaired surrogate", () => {
    const hashes = new Set(["a\ud800b", "a\udfffb", "a\ufffdb"].map(strongHash));
    expect(hashes.size).toBe(3);
    expect(strongHash("h\u00e9\ud83d\ude00")).toBe(strongHash("h\u00e9\u{1f600}"));
  });

  it("tells apart shapes that used to serialise alike", () => {
    const sym = Symbol.for("k");
    const root: any = { a: {} };
    root.a.p = root;
    const parent: any = { a: {} };
    parent.a.p = parent.a;
    expect(stableStringify([])).not.toBe(stableStringify(new Array(1)));
    expect(stableStringify(root)).not.toBe(stableStringify(parent));
    expect(stableStringify({ [sym]: 1 })).not.toBe(stableStringify({ [sym]: 2 }));
    class Hidden {
      constructor(v: string) {
        Object.defineProperty(this, "v", { value: v, enumerable: false });
        (this as any).shown = 1;
      }
    }
    expect(stableStringify(new Hidden("a"))).not.toBe(stableStringify(new Hidden("b")));
  });

  it("keeps bracket parameters in order and credentials case-sensitive", () => {
    expect(normalizeUrlQuery("/s?a[]=1&a=3")).not.toBe(normalizeUrlQuery("/s?a=3&a[]=1"));
    expect(normalizeUrlQuery("/s?b=2&a=1")).toBe(normalizeUrlQuery("/s?a=1&b=2"));
    expect(normalizeUrlQuery("http://Bob:SeCrEt@H.test/a")).toBe("http://Bob:SeCrEt@h.test/a");
  });
});

describe("Express middleware (real server)", () => {
  let server: Server | undefined;
  afterEach(() => new Promise<void>((r) => (server ? server.close(() => r()) : r())));

  const listen = async (app: express.Express) => {
    server = createServer(app);
    await new Promise<void>((r) => server!.listen(0, "127.0.0.1", () => r()));
    return `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  };
  const both = (a: Promise<Response>, b: Promise<Response>) =>
    Promise.all([a, b].map((p) => p.then((r) => r.text())));

  it("never shares between requests whose bodies have not been read yet", async () => {
    const app = express();
    app.use(createExpressMiddleware({ methods: ["GET", "POST"], ttl: 5000 }));
    app.post("/pay", express.json(), async (req, res) => {
      await sleep(30);
      res.json(req.body);
    });
    const base = await listen(app);
    const post = (to: string) =>
      fetch(`${base}/pay`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ to }) });
    expect(await both(post("alice"), post("mallory"))).toEqual(['{"to":"alice"}', '{"to":"mallory"}']);
  });

  it("keys on the URL the router sees when earlier middleware rewrote it", async () => {
    const app = express();
    app.use((req, _res, next) => {
      if (req.headers["x-api-version"] === "2") req.url = "/v2" + req.url;
      next();
    });
    app.use(createExpressMiddleware({ ttl: 5000 }));
    app.get("/thing", async (_q, res) => (await sleep(20), res.send("v1")));
    app.get("/v2/thing", async (_q, res) => (await sleep(20), res.send("v2")));
    const base = await listen(app);
    const get = (v: string) => fetch(`${base}/thing`, { headers: { "x-api-version": v } });
    expect(await both(get("1"), get("2"))).toEqual(["v1", "v2"]);
  });

  it("sees state left under any kind of property, in the session, the query or res.locals", async () => {
    const sym = Symbol("tenant");
    const ways: Array<(req: any, res: any, t: string) => void> = [
      (req, _res, t) => (req._tenant = t),
      (req, _res, t) => (req[sym] = t),
      (req, _res, t) => Object.defineProperty(req, "tenant", { value: t, enumerable: false }),
      (req, _res, t) => (req.session = { cookie: { expires: new Date() }, tenant: t }),
      (req, _res, t) => (req.query.tenant = t),
      (_req, res, t) => (res.locals.tenant = t),
    ];
    for (const attach of ways) {
      const app = express();
      let current = "";
      app.use((req, res, next) => {
        attach(req, res, (current = String(req.headers["x-t"])));
        (req as any).seen = undefined;
        next();
      });
      app.use(createExpressMiddleware({ ttl: 5000, ignoreHeaders: ["x-t"], headerMode: "listed" }));
      app.get("/me", async (req, res) => {
        const t = req.headers["x-t"];
        await sleep(20);
        res.send(`tenant=${t}`);
      });
      const base = await listen(app);
      const get = (t: string) => fetch(`${base}/me`, { headers: { "x-t": t } });
      expect(await both(get("acme"), get("evil"))).toEqual(["tenant=acme", "tenant=evil"]);
      void current;
      await new Promise<void>((r) => server!.close(() => r()));
      server = undefined;
    }
  });

  it("leaves each request the response headers its own earlier middleware set", async () => {
    const app = express();
    app.use((req, res, next) => {
      res.setHeader("x-request-id", String(req.headers["x-rid"]));
      next();
    });
    app.use(createExpressMiddleware({ ttl: 5000, ignoreHeaders: ["x-rid"] }));
    let runs = 0;
    app.get("/d", async (_q, res) => (runs++, await sleep(20), res.set("x-from-handler", "h").send("data")));
    const base = await listen(app);
    const get = (rid: string) => fetch(`${base}/d`, { headers: { "x-rid": rid } });
    const [a, b] = await Promise.all([get("one"), get("two")]);
    const c = await get("three"); // cache hit
    expect(runs).toBe(1);
    expect([a, b, c].map((r) => r.headers.get("x-request-id"))).toEqual(["one", "two", "three"]);
    expect([a, b, c].map((r) => r.headers.get("x-from-handler"))).toEqual(["h", "h", "h"]);
  });

  it("answers alone, without failing, when attached state cannot be keyed", async () => {
    const app = express();
    app.use((req, _res, next) => {
      let deep: any = {};
      const top = deep;
      for (let i = 0; i < 30_000; i++) deep = deep.next = {};
      (req as any).ctx = top;
      Object.defineProperty(req, "lazy", { enumerable: true, get: () => { throw new Error("not loaded"); } });
      next();
    });
    app.use(createExpressMiddleware());
    app.get("/x", (_q, res) => res.send("ok"));
    const base = await listen(app);
    const r = await fetch(`${base}/x`);
    expect([r.status, await r.text()]).toEqual([200, "ok"]);
  });
});

describe("Web middleware", () => {
  it("keys on the Forwarded header and does not share requests that carry a body", async () => {
    const mw = createWebMiddleware({ ttl: 5000 });
    const page = (req: Request) => async () => {
      await sleep(10);
      return new Response(`${req.headers.get("forwarded") ?? "-"}|${req.body ? await req.clone().text() : ""}`);
    };
    const call = (init: RequestInit) => {
      const req = new Request("https://shop.test/p", init);
      return mw(req, page(req)).then((r) => r.text());
    };
    expect(await call({ headers: { forwarded: "host=evil.test" } })).toBe("host=evil.test|");
    expect(await call({})).toBe("-|");
    const post = createWebMiddleware({ methods: ["POST"] });
    const send = (body: string) => {
      const req = new Request("https://shop.test/p", { method: "POST", body });
      return post(req, page(req)).then((r) => r.text());
    };
    expect(await Promise.all([send("cats"), send("dogs")])).toEqual(["-|cats", "-|dogs"]);
  });
});

describe("coalescedFetch", () => {
  const streamOf = (parts: string[], gapMs: number, failAfter = Infinity) =>
    new ReadableStream<Uint8Array>({
      async start(controller) {
        for (let i = 0; i < parts.length; i++) {
          if (i >= failAfter) return controller.error(new Error("connection lost"));
          controller.enqueue(new TextEncoder().encode(parts[i]));
          await sleep(gapMs);
        }
        controller.close();
      },
    });

  it("cannot be made to answer one URL with another URL's response", async () => {
    const seen: string[] = [];
    const keys: string[] = [];
    const f = coalescedFetch({ ttl: 5000, onSettle: (key) => void keys.push(key) }, (async (input: any, init: any) => {
      seen.push(String(input));
      return new Response(`${input}|${new Headers(init?.headers).get("accept-language") ?? "*"}`);
    }) as typeof fetch);
    await (await f("http://h/doc", { headers: { "accept-language": "fr" } })).text();
    // The real key of that request, turned back into a URL string: "http://h/doc h:<hash>"
    expect(keys[0]).toMatch(/^GET:http:\/\/h\/doc h:[0-9a-f]{64}$/);
    const forged = keys[0].slice("GET:".length);
    const body = await (await f(forged)).text();
    expect(seen.length).toBe(2); // fetched for real, not answered from the other entry
    expect(body.endsWith("|*")).toBe(true);
  });

  it("does not keep max-age=0 or a body that failed mid-transfer", async () => {
    let hits = 0;
    const f = coalescedFetch({ ttl: 5000 }, (async (input: any) => {
      hits++;
      return String(input).endsWith("/zero")
        ? new Response("x", { headers: { "cache-control": "max-age=0, must-revalidate" } })
        : new Response(streamOf(["a", "b", "c"], 5, 1));
    }) as typeof fetch);
    await (await f("http://h/zero")).text();
    await (await f("http://h/zero")).text();
    expect(hits).toBe(2);
    await expect((await f("http://h/broken")).text()).rejects.toThrow();
    await sleep(20);
    await expect((await f("http://h/broken")).text()).rejects.toThrow();
    expect(hits).toBe(4); // refetched, not served broken from the cache
  });

  it("lets one caller abort while it is reading the body", async () => {
    const f = coalescedFetch({}, (async () => new Response(streamOf(["1", "2", "3", "4"], 30))) as typeof fetch);
    const ctrl = new AbortController();
    const [mine, other] = await Promise.all([f("http://h/s", { signal: ctrl.signal }), f("http://h/s")]);
    setTimeout(() => ctrl.abort(), 20);
    await expect(mine.text()).rejects.toThrow(/abort/i);
    expect(await other.text()).toBe("1234");
  });
});

describe("coalescedGraphQL", () => {
  const client = () => {
    let calls = 0;
    const raw = { query: async (req: any) => (await sleep(10), { n: ++calls, q: req.query }) };
    return { raw, wrapped: coalescedGraphQL(raw as any), calls: () => calls };
  };
  const doc = (operation: string, name: string) => ({
    kind: "Document",
    definitions: [{ kind: "OperationDefinition", operation, name: { kind: "Name", value: name }, loc: { start: 0, end: 9 } }],
  });

  it("handles parsed documents: different ones are separate, mutations are never shared", async () => {
    const a = client();
    await Promise.all([a.wrapped.query({ query: doc("query", "A") as any }), a.wrapped.query({ query: doc("query", "B") as any })]);
    expect(a.calls()).toBe(2);
    const same = client();
    await Promise.all([same.wrapped.query({ query: doc("query", "A") as any }), same.wrapped.query({ query: doc("query", "A") as any })]);
    expect(same.calls()).toBe(1);
    const m = client();
    await Promise.all([m.wrapped.query({ query: doc("mutation", "Pay") as any }), m.wrapped.query({ query: doc("mutation", "Pay") as any })]);
    expect(m.calls()).toBe(2);
  });

  it("passes through what it cannot read, and mutations behind a description", async () => {
    const p = client();
    const persisted = { extensions: { persistedQuery: { sha256Hash: "abc" } } } as any;
    await Promise.all([p.wrapped.query(persisted), p.wrapped.query(persisted)]);
    expect(p.calls()).toBe(2);
    const d = client();
    await Promise.all([d.wrapped.query({ query: '"pays"mutation{pay}' }), d.wrapped.query({ query: '"pays"mutation{pay}' })]);
    expect(d.calls()).toBe(2);
  });
});

describe("coalescedGrpc", () => {
  it("keeps argument positions apart and works on a frozen client", async () => {
    let calls = 0;
    const raw = { getUser: async (_req: unknown, ..._rest: unknown[]) => (await sleep(10), ++calls) };
    const c = coalescedGrpc("svc", raw as any) as any;
    const meta = { tenant: "a" };
    await Promise.all([c.getUser({ id: 1 }, meta, undefined), c.getUser({ id: 1 }, undefined, meta)]);
    expect(calls).toBe(2);
    const frozen = coalescedGrpc("svc", Object.freeze({ getUser: async () => "ok" }) as any) as any;
    expect(await frozen.getUser({})).toBe("ok");
  });
});

describe("wait cycles between keys", () => {
  it("a mutation that joins a read which reads the mutated key does not deadlock", async () => {
    const c = new Coalescer();
    let open!: () => void;
    const gate = new Promise<void>((r) => (open = r));
    const b = c.dedupe("B", async () => (await gate, `B:${await c.dedupe("A", async () => "a")}`));
    await sleep(5);
    const m = c.mutate("A", async () => {
      const joined = c.dedupe("B", async () => "never");
      open();
      return `mut:${await joined}`;
    });
    expect(await within(m)).toBe("mut:B:a");
    expect(await within(b)).toBe("B:a");
  });

  it("two reads that join each other do not deadlock, through the handle as well", async () => {
    for (const viaHandle of [false, true]) {
      const c = new Coalescer();
      let open!: () => void;
      const gate = new Promise<void>((r) => (open = r));
      const b = c.dedupe("B", async (_s, ctx) => (await gate, `B<${await (viaHandle ? ctx : c).dedupe("A", async () => "a")}>`));
      await sleep(5);
      const a = c.dedupe("A", async (_s, ctx) => {
        const joined = (viaHandle ? ctx : c).dedupe("B", async () => "never");
        open();
        return `A<${await joined}>`;
      });
      expect(await within(a)).toBe("A<B<a>>");
      expect(await within(b)).toBe("B<a>");
    }
  });

  it("still makes an unrelated read wait for a mutation", async () => {
    const c = new Coalescer();
    let writing = false;
    const m = c.mutate("y", async () => {
      writing = true;
      await sleep(30);
      writing = false;
    });
    const seen = await c.dedupe("y", async () => writing);
    await m;
    expect(seen).toBe(false);
  });
});

describe("streams and mutations", () => {
  it("a stream opened during a mutation starts after it, and later callers get a new stream", async () => {
    const c = new Coalescer();
    let version = 1;
    let sources = 0;
    const source = async function* () {
      sources++;
      const v = version;
      yield `v${v}`;
      await sleep(40);
      yield "end";
    };
    const read = async (it: AsyncIterable<string>) => {
      const out: string[] = [];
      for await (const x of it) out.push(x);
      return out.join(",");
    };
    const before = read(c.dedupeStream("s", source));
    await sleep(5);
    const m = c.mutate("s", async () => {
      await sleep(10);
      version = 2;
    });
    const during = read(c.dedupeStream("s", source));
    await m;
    expect(await before).toBe("v1,end");
    expect(await during).toBe("v2,end");
    expect(sources).toBe(2);
  });
});

describe("keys, continued", () => {
  it("serialises very deep and heavily shared values", () => {
    let deep: any = {};
    const top = deep;
    for (let i = 0; i < 100_000; i++) deep = deep.next = { i };
    expect(typeof stableStringify(top)).toBe("string");

    let shared: any = { leaf: 1 };
    for (let i = 0; i < 60; i++) shared = { a: shared, b: shared }; // 2^60 paths
    const started = Date.now();
    expect(stableStringify(shared).length).toBeLessThan(5000);
    expect(Date.now() - started).toBeLessThan(1000);

    const copy = (n: number): any => (n === 0 ? { leaf: 1 } : { a: copy(n - 1), b: copy(n - 1), pad: "x".repeat(300) });
    let dag: any = { leaf: 1 };
    for (let i = 0; i < 8; i++) dag = { a: dag, b: dag, pad: "x".repeat(300) };
    expect(stableStringify(dag)).toBe(stableStringify(copy(8))); // sharing does not change the key
  });

  it("keys a class instance with private members by instance, others by value", () => {
    class Secret {
      #token: string;
      label = "same";
      constructor(token: string) {
        this.#token = token;
      }
      get token() {
        return this.#token;
      }
    }
    class Open {
      constructor(public id: number) {}
    }
    class SecretChild extends Secret {}
    const one = new Secret("a");
    expect(stableStringify(one)).toBe(stableStringify(one));
    expect(stableStringify(new Secret("a"))).not.toBe(stableStringify(new Secret("b")));
    expect(stableStringify(new SecretChild("a"))).not.toBe(stableStringify(new SecretChild("b")));
    expect(stableStringify(new Open(1))).toBe(stableStringify(new Open(1)));
  });

  it("keeps gRPC service and method apart", () => {
    expect(grpcKey("a/b", "c")).not.toBe(grpcKey("a", "b/c"));
    expect(grpcKey("my.Service", "Get")).toBe("grpc:my.Service/Get");
  });
});

describe("header tracking", () => {
  let server: Server | undefined;
  afterEach(() => new Promise<void>((r) => (server ? server.close(() => r()) : r())));

  it("counts printing req.headers as reading them", async () => {
    const app = express();
    app.use(createExpressMiddleware({ ttl: 5000 }));
    app.get("/v", async (req, res) => {
      const printed = inspect(req.headers);
      await sleep(20);
      res.send(/x-variant': '(\w+)'/.exec(printed)?.[1] ?? "none");
    });
    server = createServer(app);
    await new Promise<void>((r) => server!.listen(0, "127.0.0.1", () => r()));
    const base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
    const get = (v: string) => fetch(`${base}/v`, { headers: { "x-variant": v } }).then((r) => r.text());
    expect(await Promise.all([get("AAA"), get("BBB")])).toEqual(["AAA", "BBB"]);
  });
});

describe("RedisDistributedCoalescer (real Redis)", () => {
  it("lets a burst of local joiners share Redis round-trips for their arrival numbers", async ({ skip, onTestFinished }) => {
    const redisServer = startRedisServer();
    if (!redisServer) return skip("No disposable Redis available");
    onTestFinished(() => redisServer.stop());
    await waitUntilReady(redisServer.port);
    const main = new RespRedis(redisServer.port);
    const sub = new RespRedis(redisServer.port);
    onTestFinished(() => { main.close(); sub.close(); });
    let counted = 0;
    const realEval = main.eval!.bind(main);
    main.eval = ((script: string, ...rest: unknown[]) => {
      if (script.includes("incr")) counted++;
      return (realEval as any)(script, ...rest);
    }) as typeof main.eval;
    const pod = new RedisDistributedCoalescer({ redis: main, subscriberRedis: sub, prefix: `r5-${Date.now()}:` });
    onTestFinished(() => pod.close());
    let runs = 0;
    const calls = Array.from({ length: 300 }, () => pod.dedupe("k", async () => (await sleep(40), ++runs)));
    expect(new Set(await Promise.all(calls))).toEqual(new Set([1]));
    expect(counted).toBeLessThan(10);
  }, 30_000);
});
