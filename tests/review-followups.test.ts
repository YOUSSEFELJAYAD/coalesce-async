/**
 * Follow-up hardening: per-call cache rules, Vary / mTLS / custom identity,
 * lock succession without DEL, lease renewal, and a real Express server.
 */
import { describe, it, expect, afterEach } from "vitest";
import type { AddressInfo } from "node:net";
import type { Server } from "node:http";
import {
  Coalescer,
  RedisDistributedCoalescer,
  createExpressMiddleware,
  createWebMiddleware,
} from "../src/index.js";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

// Express is a dev-only convenience: without it these tests skip, and the
// node:http / https tests in tests/http-e2e.test.ts still cover a real server.
const express: any = await import("express").then((m) => m.default, () => null);

// ─── Real Express server ──────────────────────────────────────────────

const servers: Server[] = [];
afterEach(async () => {
  await Promise.all(servers.splice(0).map((s) => new Promise((r) => s.close(() => r(null)))));
});

async function serve(build: (app: any) => void): Promise<string> {
  const app = express();
  build(app);
  const server = await new Promise<Server>((resolve) => {
    const s = app.listen(0, "127.0.0.1", () => resolve(s));
  });
  servers.push(server);
  return `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
}

describe.skipIf(!express)("createExpressMiddleware on a real Express server", () => {
  it("coalesces concurrent GETs and replays status, headers and body", async () => {
    let runs = 0;
    const base = await serve((app) => {
      app.use(createExpressMiddleware());
      app.get("/stats", (_req: any, res: any) => {
        runs++;
        setTimeout(() => res.status(201).set("X-Custom", "yes").json({ n: runs, text: "héllo" }), 40);
      });
    });

    const responses = await Promise.all(Array.from({ length: 6 }, () => fetch(`${base}/stats?b=2&a=1`)));
    const bodies = await Promise.all(responses.map((r) => r.json()));

    expect(runs).toBe(1);
    for (const r of responses) {
      expect(r.status).toBe(201);
      expect(r.headers.get("x-custom")).toBe("yes");
      expect(r.headers.get("content-type")).toContain("application/json");
    }
    for (const b of bodies) expect(b).toEqual({ n: 1, text: "héllo" });
  });

  it("keeps credentials apart and never shares or caches a response that sets a cookie", async () => {
    let runs = 0;
    const base = await serve((app) => {
      app.use(createExpressMiddleware({ ttl: 300 }));
      app.use((req: any, res: any, next: any) => {
        if (!req.headers.authorization) return res.status(401).json({ error: "unauthorized" });
        next();
      });
      app.get("/me", (req: any, res: any) => {
        runs++;
        setTimeout(() => res.cookie("sid", "S-" + req.headers.authorization).json({ user: req.headers.authorization }), 30);
      });
    });

    const get = (auth?: string) => fetch(`${base}/me`, { headers: auth ? { authorization: auth } : {} });
    const [a1, a2, bob, anon] = await Promise.all([get("alice"), get("alice"), get("bob"), get()]);

    expect(runs).toBe(3); // a cookie-setting response is made for one request: each ran its own handler
    expect(await a1.json()).toEqual({ user: "alice" });
    expect(await a2.json()).toEqual({ user: "alice" });
    expect(await bob.json()).toEqual({ user: "bob" });
    expect(anon.status).toBe(401);

    expect(a1.headers.get("set-cookie")).toContain("S-alice");
    expect(a2.headers.get("set-cookie")).toContain("S-alice");
    expect(bob.headers.get("set-cookie")).toContain("S-bob");

    // nor cached: a later request runs the handler again
    await (await get("alice")).json();
    expect(runs).toBe(4);

    const anonLater = await get();
    expect(anonLater.status).toBe(401);
  });

  it("shares streamed (res.write) responses and completes every request", async () => {
    let runs = 0;
    const base = await serve((app) => {
      app.use(createExpressMiddleware());
      app.get("/report", (_req: any, res: any) => {
        runs++;
        res.type("text/plain");
        res.write("part1,");
        setTimeout(() => { res.write("part2,"); res.end("part3"); }, 30);
      });
    });

    const texts = await Promise.all(
      Array.from({ length: 4 }, () => fetch(`${base}/report`).then((r) => r.text()))
    );
    expect(runs).toBe(1);
    expect(texts).toEqual(Array(4).fill("part1,part2,part3"));
  });

  it("handles HEAD, binary bodies, 404s and non-coalesced methods", async () => {
    let posts = 0;
    const base = await serve((app) => {
      app.use(createExpressMiddleware({ ttl: 200 }));
      app.get("/bin", (_req, res) => setTimeout(() => res.type("application/octet-stream").send(Buffer.from([0, 1, 2, 255])), 20));
      app.post("/write", (_req, res) => { posts++; setTimeout(() => res.json({ posts }), 20); });
    });

    const bins = await Promise.all([fetch(`${base}/bin`), fetch(`${base}/bin`)].map((p) => p.then((r) => r.arrayBuffer())));
    for (const b of bins) expect(Array.from(new Uint8Array(b))).toEqual([0, 1, 2, 255]);

    const head = await fetch(`${base}/bin`, { method: "HEAD" });
    expect(head.status).toBe(200);
    expect(head.headers.get("content-length")).toBe("4");

    const missing = await Promise.all([fetch(`${base}/nope`), fetch(`${base}/nope`)]);
    expect(missing.map((r) => r.status)).toEqual([404, 404]);

    await Promise.all([fetch(`${base}/write`, { method: "POST" }), fetch(`${base}/write`, { method: "POST" })]);
    expect(posts).toBe(2);
  });

  it("a path that only looks like another route cannot poison its cache entry", async () => {
    let runs = 0;
    const base = await serve((app) => {
      app.use(createExpressMiddleware({ ttl: 500 }));
      app.get("/admin/users", (_req, res) => { runs++; res.json({ ok: true }); });
    });
    // raw request line: fetch() would normalise the dot segments away
    const { request } = await import("node:http");
    const url = new URL(base);
    const status = await new Promise<number>((resolve, reject) => {
      const r = request({ host: url.hostname, port: url.port, path: "/public/%2e%2e/admin/users", method: "GET" }, (res) => {
        res.resume();
        resolve(res.statusCode ?? 0);
      });
      r.on("error", reject);
      r.end();
    });
    expect(status).toBe(404);
    const real = await fetch(`${base}/admin/users`);
    expect(real.status).toBe(200);
    expect(runs).toBe(1);
  });

  it("applies cache rules to a Coalescer instance supplied by the caller", async () => {
    let runs = 0;
    const base = await serve((app) => {
      app.use(createExpressMiddleware(new Coalescer({ ttl: 500 })));
      app.get("/flaky", (_req, res) => { runs++; res.status(503).json({ error: "down" }); });
      app.get("/private", (_req, res) => { runs++; res.set("Cache-Control", "private").json({ ok: 1 }); });
      app.get("/public", (_req, res) => { runs++; res.json({ ok: 1 }); });
    });
    for (const path of ["/flaky", "/flaky", "/private", "/private"]) await (await fetch(base + path)).text();
    expect(runs).toBe(4);
    runs = 0;
    for (const path of ["/public", "/public", "/public"]) await (await fetch(base + path)).text();
    expect(runs).toBe(1);
  });

  it("honours Vary: a response is not given to a request that differs in a varied header", async () => {
    let runs = 0;
    const base = await serve((app) => {
      app.use(createExpressMiddleware({ ttl: 300 }));
      app.get("/tenant", (req, res) => {
        runs++;
        setTimeout(() => res.vary("X-Tenant").json({ tenant: req.headers["x-tenant"] ?? null }), 25);
      });
      app.get("/never", (_req, res) => { runs++; setTimeout(() => res.vary("*").json({ r: Math.random() }), 25); });
    });
    const get = (tenant: string) => fetch(`${base}/tenant`, { headers: { "x-tenant": tenant } }).then((r) => r.json());

    const [a1, a2, b] = await Promise.all([get("acme"), get("acme"), get("globex")]);
    expect(a1).toEqual({ tenant: "acme" });
    expect(a2).toEqual({ tenant: "acme" });
    expect(b).toEqual({ tenant: "globex" });
    expect(runs).toBe(2);

    // The route's Vary is known now, so each tenant is coalesced AND cached on its own
    runs = 0;
    const wave = await Promise.all([get("initech"), get("initech"), get("umbrella"), get("umbrella"), get("umbrella")]);
    expect(wave).toEqual([
      { tenant: "initech" }, { tenant: "initech" },
      { tenant: "umbrella" }, { tenant: "umbrella" }, { tenant: "umbrella" },
    ]);
    expect(runs).toBe(2);

    expect(await get("initech")).toEqual({ tenant: "initech" });
    expect(await get("umbrella")).toEqual({ tenant: "umbrella" });
    expect(runs).toBe(2); // both served from their own cache entry

    runs = 0;
    const never = await Promise.all([fetch(`${base}/never`), fetch(`${base}/never`)].map((p) => p.then((r) => r.json())));
    expect(runs).toBe(2);
    expect(never[0]).not.toEqual(never[1]);
  });

  it("separates callers by the identity option (e.g. session user, client IP)", async () => {
    let runs = 0;
    const base = await serve((app) => {
      app.use((req, _res, next) => { (req as any).user = { id: req.query.as }; next(); });
      app.use(createExpressMiddleware({
        identity: (req) => req.user?.id,
        stripQueryParams: ["as"],
      }));
      app.get("/inbox", (req, res) => { runs++; setTimeout(() => res.json({ inboxOf: (req as any).user.id }), 25); });
    });
    const get = (as: string) => fetch(`${base}/inbox?as=${as}`).then((r) => r.json());
    const [a1, a2, b] = await Promise.all([get("alice"), get("alice"), get("bob")]);
    expect([a1, a2, b]).toEqual([{ inboxOf: "alice" }, { inboxOf: "alice" }, { inboxOf: "bob" }]);
    expect(runs).toBe(2);
  });

  it("keys on the TLS client certificate when one is presented", async () => {
    const mw = createExpressMiddleware();
    let runs = 0;
    const run = (fingerprint: string) =>
      new Promise<any>((resolve) => {
        const req = { method: "GET", url: "/me", headers: {}, socket: { getPeerCertificate: () => ({ fingerprint256: fingerprint }) } };
        const res: any = { statusCode: 200, setHeader() {}, status() { return res; }, json: resolve, send: resolve };
        mw(req, res, () => { runs++; setTimeout(() => res.json({ cert: fingerprint }), 15); });
      });
    const [a1, a2, b] = await Promise.all([run("AA:01"), run("AA:01"), run("BB:02")]);
    expect([a1, a2, b]).toEqual([{ cert: "AA:01" }, { cert: "AA:01" }, { cert: "BB:02" }]);
    expect(runs).toBe(2);
  });
});

describe("createWebMiddleware", () => {
  it("honours Vary and applies cache rules to a supplied Coalescer", async () => {
    const mw = createWebMiddleware(new Coalescer({ ttl: 300 }));
    let runs = 0;
    const call = (path: string, tenant: string, status = 200) =>
      mw({ method: "GET", url: `https://x.test${path}`, headers: new Headers({ "x-tenant": tenant }) }, async () => {
        runs++;
        await sleep(15);
        return new Response(tenant, { status, headers: { vary: "X-Tenant" } });
      }).then((r) => r.text());

    expect(await Promise.all([call("/t", "acme"), call("/t", "acme"), call("/t", "globex")])).toEqual(["acme", "acme", "globex"]);
    expect(runs).toBe(2);

    // Vary learned: variants are now coalesced and cached separately
    runs = 0;
    expect(await Promise.all([call("/t", "initech"), call("/t", "initech"), call("/t", "umbrella")])).toEqual(["initech", "initech", "umbrella"]);
    expect(runs).toBe(2);
    expect(await call("/t", "initech")).toBe("initech");
    expect(runs).toBe(2);

    runs = 0;
    await call("/err", "acme", 500);
    await call("/err", "acme", 500);
    expect(runs).toBe(2);
  });
});

// ─── Redis ────────────────────────────────────────────────────────────

function fakeRedis(caps: { eval?: boolean; pexpire?: boolean } = {}) {
  const store = new Map<string, { v: string; exp: number }>();
  const listeners: Array<(ch: string, m: string) => void> = [];
  const live = (k: string) => {
    const e = store.get(k);
    return e && e.exp > Date.now() ? e : undefined;
  };
  const redis: any = {
    async get(k: string) { return live(k)?.v ?? null; },
    async set(k: string, v: string, _m: string, d: number) { if (live(k)) return null; store.set(k, { v, exp: Date.now() + d }); return "OK"; },
    async publish(ch: string, m: string) { queueMicrotask(() => listeners.slice().forEach((l) => l(ch, m))); return 1; },
    async subscribe() {},
    async unsubscribe() {},
    on(_e: string, l: any) { listeners.push(l); return redis; },
    removeListener(_e: string, l: any) { const i = listeners.indexOf(l); if (i >= 0) listeners.splice(i, 1); return redis; },
  };
  if (caps.eval) {
    redis.eval = async (script: string, _n: number, key: string, id: string, ms?: string) => {
      const e = live(key);
      if (!e || e.v !== id) return 0;
      if (script.includes("pexpire")) e.exp = Date.now() + Number(ms);
      else store.delete(key);
      return 1;
    };
  }
  if (caps.pexpire) {
    redis.pexpire = async (key: string, ms: number) => { const e = live(key); if (e) e.exp = Date.now() + ms; return e ? 1 : 0; };
  }
  return { redis, store };
}

describe("RedisDistributedCoalescer lock handling", () => {
  it("without eval/del: later callers still dedupe across pods and never reuse a finished result", async () => {
    const { redis } = fakeRedis();
    const opts = { redis, pollIntervalMs: 5, lockTimeoutMs: 5_000, waitTimeoutMs: 1_000, allowNonRenewableLocks: true };
    const pods = [1, 2, 3].map(() => new RedisDistributedCoalescer(opts));
    let runs = 0;
    const fn = async () => { const n = ++runs; await sleep(25); return n; };

    expect(await Promise.all(pods.map((p) => p.dedupe("k", fn)))).toEqual([1, 1, 1]);

    // The first lock is still held (it cannot be deleted). A second wave must
    // run ONE fresh execution between them, not reuse result 1 and not run 3 times.
    await sleep(10);
    expect(await Promise.all(pods.map((p) => p.dedupe("k", fn)))).toEqual([2, 2, 2]);

    await sleep(10);
    expect(await Promise.all(pods.map((p) => p.dedupe("k", fn)))).toEqual([3, 3, 3]);
    expect(runs).toBe(3);
  });

  for (const caps of [{ eval: true }, { pexpire: true }]) {
    it(`renews the lease while fn runs (${Object.keys(caps)[0]})`, async () => {
      const { redis } = fakeRedis(caps);
      const opts = { redis, pollIntervalMs: 5, lockTimeoutMs: 45, waitTimeoutMs: 2_000 };
      const podA = new RedisDistributedCoalescer(opts);
      const podB = new RedisDistributedCoalescer(opts);
      let runs = 0;
      const slow = async () => { runs++; await sleep(220); return "done"; }; // ~5 leases long

      const a = podA.dedupe("k", slow);
      await sleep(120); // well past the original lease
      const b = podB.dedupe("k", slow);
      expect(await Promise.all([a, b])).toEqual(["done", "done"]);
      expect(runs).toBe(1);
    });
  }

  it("stops renewing after maxLockHoldMs so a hung fn cannot hold the key forever", async () => {
    const { redis } = fakeRedis({ eval: true });
    const opts = { redis, pollIntervalMs: 5, lockTimeoutMs: 30, maxLockHoldMs: 60, waitTimeoutMs: 2_000 };
    const podA = new RedisDistributedCoalescer(opts);
    const podB = new RedisDistributedCoalescer(opts);
    podA.dedupe("k", () => new Promise(() => {})); // never settles
    await sleep(10);
    expect(await podB.dedupe("k", async () => "recovered")).toBe("recovered");
  });
});
