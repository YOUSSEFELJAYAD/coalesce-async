/**
 * Fourth round: the limits that remained after the independent reviews.
 *  - responses depending on request headers nobody announced
 *  - re-entrant mutate / dedupe
 *  - a Redis outcome must have finished after the caller asked
 *  - a Redis client that cannot renew a lock is refused, not silently unsafe
 */
import { describe, it, expect, afterEach } from "vitest";
import { createServer, request, type Server, type IncomingMessage, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import {
  Coalescer,
  RedisDistributedCoalescer,
  createExpressMiddleware,
  createWebMiddleware,
  type MiddlewareOptions,
} from "../src/index.js";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const express: any = await import("express").then((m) => m.default, () => null);

const servers: Server[] = [];
afterEach(async () => {
  await Promise.all(servers.splice(0).map((s) => new Promise((r) => s.close(() => r(null)))));
});

type Handler = (req: IncomingMessage, res: ServerResponse) => void;

async function serveNode(opts: MiddlewareOptions, route: Handler, before?: (req: any) => void): Promise<number> {
  const mw = createExpressMiddleware(opts);
  const server = createServer((req, res) => {
    before?.(req);
    mw(req, res, () => route(req, res));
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

describe("headers a handler reads are part of the response's identity", () => {
  it("separates requests by a header the handler read, without Vary or configuration", async () => {
    let runs = 0;
    const port = await serveNode({ ttl: 500 }, (req, res) => {
      runs++;
      const tenant = req.headers["x-tenant"] ?? "default";
      setTimeout(() => res.end(`data of ${tenant}`), 20);
    });
    const call = (tenant?: string) => get(port, "/data", tenant ? { "x-tenant": tenant } : {});

    // first sight of the route: nothing is known about it yet
    expect(await Promise.all([call("acme"), call("acme"), call("globex"), call()])).toEqual([
      "data of acme", "data of acme", "data of globex", "data of default",
    ]);
    expect(runs).toBe(3);

    // known now: each variant is coalesced and cached on its own
    runs = 0;
    expect(await Promise.all([call("acme"), call("globex"), call(), call("initech"), call("initech")])).toEqual([
      "data of acme", "data of globex", "data of default", "data of initech", "data of initech",
    ]);
    expect(runs).toBe(1); // only initech was new
  });

  it("caches from the very first response, even though the dependency was only just discovered", async () => {
    let runs = 0;
    const port = await serveNode({ ttl: 500 }, (req, res) => {
      runs++;
      res.end(`lang ${req.headers["accept-language"] ?? "-"}`);
    });
    for (let i = 0; i < 4; i++) expect(await get(port, "/page", { "accept-language": "fr" })).toBe("lang fr");
    expect(runs).toBe(1);
    expect(await get(port, "/page", { "accept-language": "de" })).toBe("lang de");
    expect(runs).toBe(2);
  });

  it("a handler that looks at all headers is keyed on all of them", async () => {
    for (const read of [
      (req: IncomingMessage) => JSON.stringify(req.headers),
      (req: IncomingMessage) => req.rawHeaders.join("|"),
      (req: IncomingMessage) => Object.keys(req.headers).map((k) => `${k}=${req.headers[k]}`).join("&"),
    ]) {
      let runs = 0;
      const port = await serveNode({}, (req, res) => {
        runs++;
        const seen = read(req);
        setTimeout(() => res.end(/secret-b/.test(seen) ? "B" : "A"), 20);
      });
      expect(await Promise.all([
        get(port, "/", { "x-whatever": "secret-a" }),
        get(port, "/", { "x-whatever": "secret-a" }),
        get(port, "/", { "x-whatever": "secret-b" }),
      ])).toEqual(["A", "A", "B"]);
      expect(runs).toBe(2);
    }
  });

  it("does not split on headers read only after the response (logging) or on tracing headers", async () => {
    let runs = 0;
    const logged: string[] = [];
    const port = await serveNode({}, (req, res) => {
      runs++;
      res.on("finish", () => logged.push(String(req.headers["user-agent"])));
      void req.headers["x-request-id"]; // read, but declared irrelevant below
      setTimeout(() => res.end("same for everyone"), 20);
    });
    servers.length; // (server registered by serveNode)
    const port2 = await serveNode({ ignoreHeaders: ["x-request-id"] }, (req, res) => {
      runs++;
      void req.headers["x-request-id"];
      setTimeout(() => res.end("same for everyone"), 20);
    });

    await Promise.all([get(port, "/", { "user-agent": "A" }), get(port, "/", { "user-agent": "B" })]);
    expect(logged).toHaveLength(1);

    runs = 0;
    await Promise.all([
      get(port2, "/", { "x-request-id": "1", "user-agent": "A", traceparent: "00-1" }),
      get(port2, "/", { "x-request-id": "2", "user-agent": "B", traceparent: "00-2" }),
    ]);
    expect(runs).toBe(1);
  });

  it('headerMode "all" keys on every header; "listed" restores the old behaviour', async () => {
    const run = async (opts: MiddlewareOptions) => {
      let runs = 0;
      const port = await serveNode(opts, (_req, res) => { runs++; setTimeout(() => res.end("x"), 20); });
      await Promise.all([get(port, "/", { "x-a": "1" }), get(port, "/", { "x-a": "2" }), get(port, "/", { "x-a": "2" })]);
      return runs;
    };
    expect(await run({ headerMode: "all" })).toBe(2);
    expect(await run({ headerMode: "listed" })).toBe(1);
    expect(await run({})).toBe(1); // auto: this handler reads nothing
  });

  it("keys on what earlier middleware attached to the request (req.user)", async () => {
    let runs = 0;
    const port = await serveNode(
      {},
      (req, res) => { runs++; setTimeout(() => res.end(`inbox of ${(req as any).user.id}`), 20); },
      (req) => { req.user = { id: new URL(req.url, "http://x").searchParams.get("as") }; }
    );
    const mwOpts = (as: string) => get(port, `/inbox?as=${as}&_t=${as}`.replace(`as=${as}&`, `as=${as}&`));
    // same path once the differing query param is stripped would collide; identity keeps them apart
    const port2 = await serveNode(
      { stripQueryParams: ["as"] },
      (req, res) => { runs++; setTimeout(() => res.end(`inbox of ${(req as any).user.id}`), 20); },
      (req) => { req.user = { id: new URL(req.url, "http://x").searchParams.get("as") }; }
    );
    void mwOpts;
    runs = 0;
    expect(await Promise.all([get(port2, "/inbox?as=alice"), get(port2, "/inbox?as=alice"), get(port2, "/inbox?as=bob")])).toEqual([
      "inbox of alice", "inbox of alice", "inbox of bob",
    ]);
    expect(runs).toBe(2);
  });

  it.skipIf(!express)("works through Express accessors (req.get) and still caches", async () => {
    const app = express();
    let runs = 0;
    app.use(createExpressMiddleware({ ttl: 500 }));
    app.get("/price", (req: any, res: any) => {
      runs++;
      setTimeout(() => res.json({ currency: req.get("X-Currency") ?? "USD" }), 15);
    });
    const server: Server = await new Promise((r) => { const s = app.listen(0, "127.0.0.1", () => r(s)); });
    servers.push(server);
    const port = (server.address() as AddressInfo).port;
    const price = (currency?: string) => get(port, "/price", currency ? { "x-currency": currency } : {}).then((b) => JSON.parse(b).currency);

    expect(await Promise.all([price("EUR"), price("EUR"), price("GBP"), price()])).toEqual(["EUR", "EUR", "GBP", "USD"]);
    expect(runs).toBe(3);
    expect(await Promise.all([price("EUR"), price("GBP"), price()])).toEqual(["EUR", "GBP", "USD"]);
    expect(runs).toBe(3); // all three variants served from cache
  });

  it("web middleware keys on every request header by default", async () => {
    const mw = createWebMiddleware({ ttl: 500 });
    let runs = 0;
    const call = (headers: Record<string, string>) =>
      mw({ method: "GET", url: "https://x.test/p", headers: new Headers(headers) }, async () => {
        runs++;
        await sleep(10);
        return new Response("for " + (headers["x-unannounced"] ?? "-"));
      }).then((r) => r.text());

    expect(await Promise.all([
      call({ "x-unannounced": "1", traceparent: "00-a" }),
      call({ "x-unannounced": "1", traceparent: "00-b" }),
      call({ "x-unannounced": "2" }),
    ])).toEqual(["for 1", "for 1", "for 2"]);
    expect(runs).toBe(2);
    expect(await call({ "x-unannounced": "2", "x-request-id": "zzz" })).toBe("for 2");
    expect(runs).toBe(2);
  });
});

describe("re-entrant calls do not wait on themselves", () => {
  const settles = <T>(p: Promise<T>) => Promise.race([p, sleep(500).then(() => { throw new Error("DEADLOCK"); })]);

  it("dedupe(key) inside mutate(key) sees the mutation's own writes", async () => {
    const c = new Coalescer({ ttl: 5_000 });
    let db = 1;
    await c.dedupe("k", async () => db); // cached: 1
    const seenInside = await settles(c.mutate("k", async () => {
      db = 2;
      return c.dedupe("k", async () => db);
    }));
    expect(seenInside).toBe(2);
    expect(await c.dedupe("k", async () => db)).toBe(2);
  });

  it("mutate(key) inside a read of the same key", async () => {
    const c = new Coalescer({ ttl: 5_000 });
    let db = 1;
    const read = await settles(c.dedupe("k", async () => {
      const before = db;
      await c.mutate("k", async () => { db = 2; });
      return before;
    }));
    expect(read).toBe(1);
    expect(c.hasCached("k")).toBe(false); // the read's value predates its own mutation
    expect(await c.dedupe("k", async () => db)).toBe(2);
  });

  it("nested mutate(key) and a read of the key from inside itself", async () => {
    const c = new Coalescer();
    const order: string[] = [];
    await settles(c.mutate("k", async () => {
      order.push("outer");
      await c.mutate("k", async () => { order.push("inner"); });
      order.push("outer-end");
    }));
    expect(order).toEqual(["outer", "inner", "outer-end"]);

    expect(await settles(c.dedupe("r", async () => (await c.dedupe("r", async () => 20)) + 1))).toBe(21);
    expect(c.size).toBe(0);
  });

  it("other callers are still held back by the barrier and still coalesce", async () => {
    const c = new Coalescer();
    let db = 1;
    let outsideRanDuringMutation = false;
    let mutating = false;
    const m = c.mutate("k", async () => {
      mutating = true;
      await c.dedupe("k", async () => db); // re-entrant read
      await sleep(30);
      db = 2;
      mutating = false;
    });
    await sleep(5);
    let runs = 0;
    const outside = () => c.dedupe("k", async () => { runs++; if (mutating) outsideRanDuringMutation = true; return db; });
    expect(await Promise.all([outside(), outside(), m.then(() => 0)])).toEqual([2, 2, 0]);
    expect(outsideRanDuringMutation).toBe(false);
    expect(runs).toBe(1);
  });
});

// ─── Redis ────────────────────────────────────────────────────────────

function fakeRedis(opts: { latencyMs?: number; xx?: boolean; eval?: boolean } = {}) {
  const store = new Map<string, { v: string; exp: number }>();
  const listeners: Array<(ch: string, m: string) => void> = [];
  const live = (k: string) => { const e = store.get(k); return e && e.exp > Date.now() ? e : undefined; };
  const lag = () => (opts.latencyMs ? sleep(opts.latencyMs) : Promise.resolve());
  const redis: any = {
    async get(k: string) { await lag(); return live(k)?.v ?? null; },
    async set(k: string, v: string, _m: string, d: number, flag: string) {
      await lag();
      const e = live(k);
      const wantXX = opts.xx !== false && flag === "XX";
      if (wantXX ? !e : e) return null;
      store.set(k, { v, exp: Date.now() + d });
      return "OK";
    },
    async publish(ch: string, m: string) { await lag(); listeners.slice().forEach((l) => l(ch, m)); return 1; },
    async subscribe() {},
    async unsubscribe() {},
    on(_e: string, l: any) { listeners.push(l); return redis; },
    removeListener(_e: string, l: any) { const i = listeners.indexOf(l); if (i >= 0) listeners.splice(i, 1); return redis; },
  };
  if (opts.eval) {
    redis.eval = async (script: string, _n: number, key: string, id: string, ms?: string) => {
      await lag();
      const e = live(key);
      if (!e || e.v !== id) return 0;
      if (script.includes("pexpire")) e.exp = Date.now() + Number(ms);
      else store.delete(key);
      return 1;
    };
  }
  return redis;
}

describe("a Redis outcome is only used by callers who asked before it finished", () => {
  for (const caps of [{ eval: true }, { xx: true }]) {
    it(`a pod calling just after the work finished gets a fresh execution (${Object.keys(caps)[0]})`, async () => {
      for (let round = 0; round < 12; round++) {
        const redis = fakeRedis({ latencyMs: 4, ...caps }); // slow Redis: announcing takes a while
        const opts = { redis, pollIntervalMs: 3, waitTimeoutMs: 3_000 };
        const a = new RedisDistributedCoalescer(opts);
        const b = new RedisDistributedCoalescer(opts);
        const finished: number[] = [];
        let runs = 0;
        const fn = async () => { const n = ++runs; await sleep(15); finished[n] = Date.now(); return n; };

        let late!: Promise<{ value: number; calledAt: number }>;
        const first = a.dedupe("k", async () => {
          const n = await fn();
          // another pod asks right after the work is done, while it is still being announced
          setTimeout(() => {
            const calledAt = Date.now();
            late = b.dedupe("k", fn).then((value) => ({ value, calledAt }));
          }, 1 + (round % 4));
          return n;
        });
        expect(await first).toBe(1);
        await sleep(10);
        const { value, calledAt } = await late;
        expect(finished[value]).toBeGreaterThan(calledAt);
        expect(value).toBe(2);
      }
    });
  }

  it("a caller joining a pod-local wait after the work finished gets a fresh execution too", async () => {
    for (let round = 0; round < 10; round++) {
      const redis = fakeRedis({ latencyMs: 4, eval: true });
      const opts = { redis, pollIntervalMs: 3, waitTimeoutMs: 3_000 };
      const a = new RedisDistributedCoalescer(opts);
      const b = new RedisDistributedCoalescer(opts);
      const finished: number[] = [];
      let runs = 0;
      const fn = async () => { const n = ++runs; await sleep(25); finished[n] = Date.now(); return n; };

      let late!: Promise<{ value: number; calledAt: number }>;
      const first = a.dedupe("k", async () => {
        const n = await fn();
        // pod B is still waiting for this outcome; a new caller joins B's wait now
        setTimeout(() => {
          const calledAt = Date.now();
          late = b.dedupe("k", fn).then((value) => ({ value, calledAt }));
        }, 1 + (round % 3));
        return n;
      });
      await sleep(8);
      const waiter = b.dedupe("k", fn); // asked while the work was running: shares it
      expect(await Promise.all([first, waiter])).toEqual([1, 1]);
      await sleep(10);
      const { value, calledAt } = await late;
      expect(finished[value]).toBeGreaterThan(calledAt);
    }
  });

  it("a pod that was already waiting still shares the execution", async () => {
    const redis = fakeRedis({ latencyMs: 2, eval: true });
    const opts = { redis, pollIntervalMs: 3, waitTimeoutMs: 3_000 };
    const pods = [1, 2, 3].map(() => new RedisDistributedCoalescer(opts));
    let runs = 0;
    const fn = async () => { runs++; await sleep(40); return "v"; };
    const first = pods[0].dedupe("k", fn);
    await sleep(10);
    expect(await Promise.all([first, pods[1].dedupe("k", fn), pods[2].dedupe("k", fn)])).toEqual(["v", "v", "v"]);
    expect(runs).toBe(1);
  });

  it("clockSkewMs demands a margin: an outcome finishing too soon after the call is not trusted", async () => {
    const redis = fakeRedis({ eval: true });
    const a = new RedisDistributedCoalescer({ redis, pollIntervalMs: 3 });
    const b = new RedisDistributedCoalescer({ redis, pollIntervalMs: 3, clockSkewMs: 10_000, waitTimeoutMs: 3_000 });
    let runs = 0;
    const fn = async () => { const n = ++runs; await sleep(40); return n; };
    const first = a.dedupe("k", fn);
    await sleep(10);
    expect(await Promise.all([first, b.dedupe("k", fn)])).toEqual([1, 2]);
  });
});

describe("a Redis client that cannot renew a lock", () => {
  it("is refused with a clear error instead of silently risking two executions", async () => {
    const d = new RedisDistributedCoalescer({ redis: fakeRedis({ xx: false }) });
    let runs = 0;
    await expect(d.dedupe("k", async () => ++runs)).rejects.toThrow(/cannot renew a lock/);
    await expect(d.dedupe("k2", async () => ++runs)).rejects.toThrow(/allowNonRenewableLocks/);
    expect(runs).toBe(0);
  });

  it("is accepted when explicitly allowed", async () => {
    const d = new RedisDistributedCoalescer({ redis: fakeRedis({ xx: false }), allowNonRenewableLocks: true });
    expect(await d.dedupe("k", async () => "ok")).toBe("ok");
  });

  it("a client with a working SET XX needs nothing else, and its lease is renewed", async () => {
    const redis = fakeRedis({ xx: true });
    const opts = { redis, pollIntervalMs: 5, lockTimeoutMs: 45, waitTimeoutMs: 2_000 };
    const a = new RedisDistributedCoalescer(opts);
    const b = new RedisDistributedCoalescer(opts);
    let runs = 0;
    const slow = async () => { runs++; await sleep(220); return "done"; };
    const first = a.dedupe("k", slow);
    await sleep(120);
    expect(await Promise.all([first, b.dedupe("k", slow)])).toEqual(["done", "done"]);
    expect(runs).toBe(1);
  });
});
