/**
 * Regression tests for src/middleware.ts fixes:
 * - #1 (Decision 1A): Web SWR background capture & stream cancellation; Express SWR foreground refresh, 0ms stale followers & error propagation
 * - #2: ignoreIdentityHeaders: true still keys attached request state (req.body, req.query, res.locals, custom props)
 * - #9a: Gate VaryIndex "*" learning for personal/Vary:* responses on status < 400
 * - #9b: Capture encodingAtFirstWrite in patched.writeHead before orig.writeHead
 * - #9c: Restore own vs inherited rawHeaders / headersDistinct descriptors in trackHeaderReads
 * - #9d: Guard onClose with !ending & enforce maxBodyBytes/maxCachedBodyBytes on res.json / res.send fallbacks
 * - #9e: Catch UnkeyableRequest in middleware entry paths & race reader.read() against timeout in createWebMiddleware
 */
import { describe, it, expect } from "vitest";
import { EventEmitter } from "node:events";
import { Duplex } from "node:stream";
import { createServer, request as httpRequest, type IncomingMessage, type ServerResponse } from "node:http";
import { gzipSync, gunzipSync } from "node:zlib";
import express from "express";
import { Coalescer, createExpressMiddleware, createWebMiddleware } from "../src/index.js";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const within = <T>(p: Promise<T>, ms = 1000) =>
  Promise.race([p, sleep(ms).then(() => Promise.reject(new Error(`timed out after ${ms}ms`)))]);

/**
 * In-memory full-duplex socket pair driving real node:http Server + ClientRequest
 * (real HTTP/1.1 framing, real IncomingMessage/ServerResponse, real Express stacks)
 * without requiring TCP port binding.
 */
class MemorySocket extends Duplex {
  peer!: MemorySocket;
  remoteAddress = "127.0.0.1";
  remotePort = 12345;
  localAddress = "127.0.0.1";
  localPort = 80;
  encrypted = false;
  override _read() {}
  override _write(chunk: any, _enc: BufferEncoding, cb: (err?: Error | null) => void) {
    const copy = Buffer.isBuffer(chunk) ? Buffer.from(chunk) : chunk;
    setImmediate(() => {
      if (!this.peer.destroyed) this.peer.push(copy);
    });
    cb();
  }
  override _final(cb: (err?: Error | null) => void) {
    setImmediate(() => {
      if (!this.peer.destroyed) this.peer.push(null);
    });
    cb();
  }
  override _destroy(err: Error | null, cb: (err?: Error | null) => void) {
    if (this.peer && !this.peer.destroyed) this.peer.push(null);
    cb(err);
  }
  setTimeout() { return this; }
  setNoDelay() { return this; }
  setKeepAlive() { return this; }
  ref() { return this; }
  unref() { return this; }
}

function memoryPair(): [MemorySocket, MemorySocket] {
  const a = new MemorySocket();
  const b = new MemorySocket();
  a.peer = b;
  b.peer = a;
  return [a, b];
}

interface HttpResult {
  status: number;
  body: Buffer;
  text: () => string;
  json: () => any;
  headers: Record<string, any>;
}

function createInProcessHttp(handlerOrApp: any) {
  const server = createServer(handlerOrApp);
  const send = (opts: { method?: string; path: string; headers?: Record<string, string>; body?: string }) =>
    new Promise<HttpResult>((resolve, reject) => {
      const [clientSock, serverSock] = memoryPair();
      server.emit("connection", serverSock);
      const headers: Record<string, string> = { connection: "close", ...(opts.headers ?? {}) };
      if (opts.body !== undefined && !Object.keys(headers).some((k) => k.toLowerCase() === "content-length")) {
        headers["content-length"] = String(Buffer.byteLength(opts.body));
      }
      const req = httpRequest(
        {
          method: opts.method ?? "GET",
          host: "127.0.0.1",
          path: opts.path,
          headers,
          createConnection: () => clientSock as any,
        },
        (res) => {
          const chunks: Buffer[] = [];
          res.on("data", (c) => chunks.push(c));
          res.on("end", () => {
            const buf = Buffer.concat(chunks);
            resolve({
              status: res.statusCode ?? 0,
              body: buf,
              text: () => buf.toString("utf8"),
              json: () => JSON.parse(buf.toString("utf8")),
              headers: res.headers,
            });
          });
        }
      );
      req.on("error", reject);
      if (opts.body !== undefined) req.write(opts.body);
      req.end();
    });

  const get = (path: string, headers?: Record<string, string>) => send({ method: "GET", path, headers });
  const post = (path: string, body: string, headers?: Record<string, string>) =>
    send({ method: "POST", path, body, headers });

  return { server, send, get, post };
}

// ══════════════════════════════════════════════════════════════════════
// #1 (Decision 1A): Web middleware SWR
// ══════════════════════════════════════════════════════════════════════

describe("#1 Web middleware SWR (Decision 1A)", () => {
  const mkReq = (path = "/item", headers?: Record<string, string>) => ({
    method: "GET",
    url: `https://api.test${path}`,
    headers: new Headers(headers),
  });

  it("serves 0ms stale Response immediately while revalidating in background, then serves fresh", async () => {
    const coalescer = new Coalescer({ ttl: 60, swr: 1000 });
    const mw = createWebMiddleware(coalescer);

    let version = 0;
    let resolveV2!: () => void;
    const v2Done = new Promise<void>((r) => (resolveV2 = r));
    const handler = async () => {
      const v = ++version;
      await sleep(v === 1 ? 5 : 90);
      if (v === 2) resolveV2();
      return new Response(`v${v}`, { headers: { "x-ver": String(v) } });
    };

    // Cold request populates cache with v1
    const r1 = await mw(mkReq(), handler);
    expect(await r1.text()).toBe("v1");
    expect(version).toBe(1);

    // Wait past ttl into SWR window
    await sleep(75);

    // 1st stale hit: must return v1 immediately (not block 90ms for v2)
    const t0 = Date.now();
    const r2 = await mw(mkReq(), handler);
    const elapsed2 = Date.now() - t0;
    expect(await r2.text()).toBe("v1");
    expect(r2.headers.get("x-ver")).toBe("1");
    expect(elapsed2).toBeLessThan(60);

    // Concurrent follower during background revalidation also gets 0ms stale v1 without extra origin call
    const t1 = Date.now();
    const r3 = await mw(mkReq(), handler);
    expect(await r3.text()).toBe("v1");
    expect(Date.now() - t1).toBeLessThan(60);
    expect(version).toBe(2);

    // Wait right until v2 finishes and settles into cache (well within 60ms TTL)
    await v2Done;
    await sleep(10);
    const r4 = await mw(mkReq(), handler);
    expect(await r4.text()).toBe("v2");
    expect(r4.headers.get("x-ver")).toBe("2");
    expect(version).toBe(2);
    expect(coalescer.size).toBe(0);
  });

  it("cancels upstream reader cleanly when background revalidation overflows maxBodyBytes", async () => {
    const mw = createWebMiddleware({ ttl: 25, swr: 500, maxBodyBytes: 64 });

    let calls = 0;
    let readerCancelled = false;
    let pulls = 0;

    const handler = async () => {
      calls++;
      if (calls === 1) return new Response("small-v1");
      // 2nd call (background SWR): endless stream exceeding maxBodyBytes
      return new Response(
        new ReadableStream<Uint8Array>({
          pull(controller) {
            pulls++;
            controller.enqueue(new Uint8Array(40).fill(65));
          },
          cancel() {
            readerCancelled = true;
          },
        })
      );
    };

    expect(await (await mw(mkReq("/stream"), handler)).text()).toBe("small-v1");
    await sleep(40);

    // Trigger SWR background refresh
    const stale = await mw(mkReq("/stream"), handler);
    expect(await stale.text()).toBe("small-v1");

    // Background reader hits > 64 bytes after 2 chunks (80 bytes) and cancels upstream cleanly
    await sleep(40);
    expect(calls).toBe(2);
    expect(readerCancelled).toBe(true);
    expect(pulls).toBeLessThanOrEqual(4);
  });

  it("cancels upstream body cleanly when background revalidation hits event-stream or declared oversized passthrough", async () => {
    for (const mode of ["sse", "declared-big"] as const) {
      const mw = createWebMiddleware({ ttl: 20, swr: 500, maxBodyBytes: 64 });
      let calls = 0;
      let bodyCancelled = false;

      const handler = async () => {
        calls++;
        if (calls === 1) return new Response("cached-v1");
        const stream = new ReadableStream<Uint8Array>({
          start() {
            // stays open until cancelled
          },
          cancel() {
            bodyCancelled = true;
          },
        });
        return new Response(stream, {
          headers:
            mode === "sse"
              ? { "content-type": "text/event-stream" }
              : { "content-length": "999999" },
        });
      };

      expect(await (await mw(mkReq(`/${mode}`), handler)).text()).toBe("cached-v1");
      await sleep(35);

      const stale = await mw(mkReq(`/${mode}`), handler);
      expect(await stale.text()).toBe("cached-v1");

      await sleep(30);
      expect(calls).toBe(2);
      expect(bodyCancelled).toBe(true);
    }
  });

  it("swallows background revalidation failure cleanly without unhandled rejections or poisoning stale cache", async () => {
    const unhandled: unknown[] = [];
    const onUnhandled = (e: unknown) => unhandled.push(e);
    process.on("unhandledRejection", onUnhandled);
    try {
      const mw = createWebMiddleware({ ttl: 20, swr: 500 });
      let calls = 0;
      const handler = async () => {
        calls++;
        if (calls === 1) return new Response("v1");
        await sleep(10);
        throw new Error("upstream dead");
      };

      expect(await (await mw(mkReq("/fail"), handler)).text()).toBe("v1");
      await sleep(35);
      expect(await (await mw(mkReq("/fail"), handler)).text()).toBe("v1");
      await sleep(30);
      // Stale v1 still intact, no unhandled rejection
      expect(calls).toBe(2);
      expect(unhandled).toHaveLength(0);
    } finally {
      process.off("unhandledRejection", onUnhandled);
    }
  });
});

// ══════════════════════════════════════════════════════════════════════
// #1 (Decision 1A): Express middleware SWR
// ══════════════════════════════════════════════════════════════════════

describe("#1 Express middleware SWR (Decision 1A)", () => {
  it("runs foreground refresh on 1st stale hit while concurrent followers get 0ms stale, then caches refreshed value", async () => {
    const coalescer = new Coalescer({ ttl: 35, swr: 600 });
    const app = express();
    app.use(createExpressMiddleware(coalescer));

    let version = 0;
    app.get("/feed", async (_req, res) => {
      const v = ++version;
      await sleep(v === 1 ? 5 : 70);
      res.set("X-Ver", String(v)).json({ v });
    });

    const http = createInProcessHttp(app);
    const get = () => http.get("/feed").then((r) => ({ status: r.status, ver: r.headers["x-ver"], body: r.json() }));

    // Cold fetch -> v1 cached
    expect(await get()).toEqual({ status: 200, ver: "1", body: { v: 1 } });
    expect(version).toBe(1);

    // Wait past ttl into SWR stale window
    await sleep(50);

    // 1st stale hit starts foreground refresh (takes 70ms, gets v2)
    const firstStale = get();
    await sleep(15);

    // Concurrent followers arriving while refresh is in-flight get 0ms stale v1
    const t0 = Date.now();
    const [follower1, follower2] = await Promise.all([get(), get()]);
    const followerElapsed = Date.now() - t0;
    expect(follower1).toEqual({ status: 200, ver: "1", body: { v: 1 } });
    expect(follower2).toEqual({ status: 200, ver: "1", body: { v: 1 } });
    expect(followerElapsed).toBeLessThan(45);

    // 1st stale caller completes with fresh v2 (no double-write, no hang)
    expect(await firstStale).toEqual({ status: 200, ver: "2", body: { v: 2 } });
    expect(version).toBe(2);
    expect(coalescer.size).toBe(0);

    // Subsequent caller gets cached v2 without invoking handler again
    expect(await get()).toEqual({ status: 200, ver: "2", body: { v: 2 } });
    expect(version).toBe(2);
  });

  it("propagates next(err) in real Express on 1st stale hit so res never hangs and stale cache stays intact", async () => {
    const coalescer = new Coalescer({ ttl: 25, swr: 600 });
    const app = express();
    app.use(createExpressMiddleware(coalescer));

    let calls = 0;
    app.get("/flaky", (_req, res, next) => {
      calls++;
      if (calls === 1) {
        res.json({ v: 1 });
        return;
      }
      setTimeout(() => next(new Error("downstream-express-err")), 35);
    });
    app.use((err: Error, _req: any, res: any, _next: any) => {
      res.status(502).json({ error: err.message });
    });

    const http = createInProcessHttp(app);
    const get = () => http.get("/flaky").then((r) => ({ status: r.status, body: r.json() }));

    expect(await get()).toEqual({ status: 200, body: { v: 1 } });
    await sleep(40);

    const firstStale = within(get(), 500);
    await sleep(10);
    const follower = await within(get(), 200);
    expect(follower).toEqual({ status: 200, body: { v: 1 } });

    expect(await firstStale).toEqual({ status: 502, body: { error: "downstream-express-err" } });
    expect(calls).toBe(2);
    expect(coalescer.size).toBe(0);
  });

  it("propagates synchronous and async thrown errors from next() on 1st stale hit without hanging res or leaking flights", async () => {
    for (const mode of ["sync", "async"] as const) {
      const coalescer = new Coalescer({ ttl: 20, swr: 500 });
      const mw = createExpressMiddleware(coalescer);
      let calls = 0;

      const http = createInProcessHttp((req: IncomingMessage, res: ServerResponse) => {
        mw(req, res, (err?: unknown) => {
          if (err) {
            res.statusCode = 500;
            res.end(`err:${(err as Error).message}`);
            return;
          }
          calls++;
          if (calls === 1) {
            res.end("ok-v1");
            return;
          }
          if (mode === "sync") {
            throw new Error("sync-boom");
          }
          return (async () => {
            await sleep(25);
            throw new Error("async-boom");
          })();
        });
      });

      const get = () => http.get("/boom").then((r) => ({ status: r.status, body: r.text() }));

      expect(await get()).toEqual({ status: 200, body: "ok-v1" });
      await sleep(35);

      if (mode === "async") {
        const firstStale = within(get(), 500);
        await sleep(8);
        const follower = await within(get(), 200);
        expect(follower).toEqual({ status: 200, body: "ok-v1" });
        expect(await firstStale).toEqual({ status: 500, body: "err:async-boom" });
      } else {
        expect(await within(get(), 500)).toEqual({ status: 500, body: "err:sync-boom" });
      }

      expect(calls).toBe(2);
      expect(coalescer.size).toBe(0);
    }
  });

  it("handles Express SWR with VaryIndex variant resolution cleanly per variant", async () => {
    const coalescer = new Coalescer({ ttl: 30, swr: 600 });
    const app = express();
    app.use(createExpressMiddleware(coalescer));

    const versions: Record<string, number> = {};
    app.get("/price", async (req, res) => {
      const cur = String(req.headers["x-currency"] ?? "USD");
      const v = (versions[cur] = (versions[cur] ?? 0) + 1);
      await sleep(v === 1 ? 5 : 60);
      res.json({ cur, v });
    });

    const http = createInProcessHttp(app);
    const get = (cur: string) => http.get("/price", { "x-currency": cur }).then((r) => r.json());

    // Prime EUR variant
    expect(await get("EUR")).toEqual({ cur: "EUR", v: 1 });
    await sleep(45);

    // 1st stale EUR hit triggers refresh; concurrent EUR follower gets 0ms stale; GBP misses independently
    const eurRefresh = get("EUR");
    await sleep(10);
    const [eurFollower, gbpFresh] = await Promise.all([get("EUR"), get("GBP")]);
    expect(eurFollower).toEqual({ cur: "EUR", v: 1 });
    expect(gbpFresh).toEqual({ cur: "GBP", v: 1 });
    expect(await eurRefresh).toEqual({ cur: "EUR", v: 2 });

    // Cached fresh EUR v2
    expect(await get("EUR")).toEqual({ cur: "EUR", v: 2 });
    expect(versions).toEqual({ EUR: 2, GBP: 1 });
    expect(coalescer.size).toBe(0);
  });

  it("serves 0ms stale when Express SWR revalidation is skipped due to maxInflight", async () => {
    const coalescer = new Coalescer({ ttl: 20, swr: 500, maxInflight: 1 });
    const mw = createExpressMiddleware(coalescer);
    let runs = 0;

    const http = createInProcessHttp((req: IncomingMessage, res: ServerResponse) => {
      mw(req, res, () => {
        runs++;
        setTimeout(() => res.end(`v${runs}`), req.url === "/blocker" ? 80 : 5);
      });
    });

    expect((await http.get("/item")).text()).toBe("v1");
    await sleep(35);

    // Occupy the single in-flight slot with /blocker
    const blocker = http.get("/blocker");
    await sleep(10);

    // Stale hit on /item cannot start a refresh because maxInflight is 1: must replay stale v1 cleanly
    const stale = await within(http.get("/item"), 300);
    expect(stale.text()).toBe("v1");
    await blocker;
    expect(coalescer.size).toBe(0);
  });
});

// ══════════════════════════════════════════════════════════════════════
// #2: ignoreIdentityHeaders: true still keys attached request state
// ══════════════════════════════════════════════════════════════════════

describe("#2 ignoreIdentityHeaders: true keeps attached request state keyed", () => {
  it("ignores Authorization/Cookie/X-Api-Key/TLS cert when ignoreIdentityHeaders is true, while keeping req.body, req.query, res.locals, and custom props keyed", async () => {
    // 1. Different identity headers coalesce when attached state is identical
    {
      let runs = 0;
      const app = express();
      app.use(createExpressMiddleware({ ignoreIdentityHeaders: true, ttl: 500 }));
      app.get("/public", async (_req, res) => {
        runs++;
        await sleep(25);
        res.send(`run=${runs}`);
      });
      const http = createInProcessHttp(app);
      const [a, b, c] = await Promise.all([
        http.get("/public", { authorization: "Bearer alice", cookie: "sid=1" }).then((r) => r.text()),
        http.get("/public", { authorization: "Bearer bob", "x-api-key": "k2" }).then((r) => r.text()),
        http.get("/public").then((r) => r.text()),
      ]);
      expect([a, b, c]).toEqual(["run=1", "run=1", "run=1"]);
      expect(runs).toBe(1);
    }

    // 2. TLS client cert is ignored when ignoreIdentityHeaders: true
    {
      const mw = createExpressMiddleware({ ignoreIdentityHeaders: true });
      let runs = 0;
      const runWithCert = (fp: string) =>
        new Promise<any>((resolve) => {
          const req = { method: "GET", url: "/pub", headers: {}, socket: { getPeerCertificate: () => ({ fingerprint256: fp }) } };
          const res: any = { statusCode: 200, setHeader() {}, status() { return res; }, json: resolve, send: resolve };
          mw(req, res, () => {
            runs++;
            setTimeout(() => res.json({ runs }), 20);
          });
        });
      const [r1, r2] = await Promise.all([runWithCert("AA:11"), runWithCert("BB:22")]);
      expect([r1, r2]).toEqual([{ runs: 1 }, { runs: 1 }]);
      expect(runs).toBe(1);
    }

    // 3. req.body (after express.json) remains keyed even with ignoreIdentityHeaders: true
    {
      let runs = 0;
      const app = express();
      app.use(express.json());
      app.use(createExpressMiddleware({ methods: ["POST"], ignoreIdentityHeaders: true, ttl: 500 }));
      app.post("/search", async (req, res) => {
        runs++;
        await sleep(25);
        res.json({ q: req.body.q, runs });
      });
      const http = createInProcessHttp(app);
      const post = (q: string, auth: string) =>
        http
          .post("/search", JSON.stringify({ q }), { "content-type": "application/json", authorization: auth })
          .then((r) => r.json());

      const [cats1, cats2, dogs] = await Promise.all([
        post("cats", "Bearer alice"),
        post("cats", "Bearer bob"), // same body, different auth -> shares!
        post("dogs", "Bearer alice"), // different body -> separate!
      ]);
      expect(cats1.q).toBe("cats");
      expect(cats2.q).toBe("cats");
      expect(cats1.runs).toBe(cats2.runs);
      expect(dogs.q).toBe("dogs");
      expect(runs).toBe(2);
    }

    // 4. req.query (mutated by earlier middleware), res.locals, and custom attached props stay keyed
    const ways: Array<{ name: string; attach: (req: any, res: any, val: string) => void; read: (req: any, res: any) => string }> = [
      { name: "req.query", attach: (req, _res, v) => { req.query.tenant = v; }, read: (req) => String(req.query.tenant) },
      { name: "res.locals", attach: (_req, res, v) => { res.locals.tenant = v; }, read: (_req, res) => String(res.locals.tenant) },
      { name: "custom prop", attach: (req, _res, v) => { req.tenantCtx = { id: v }; }, read: (req) => String(req.tenantCtx.id) },
    ];

    for (const { attach, read } of ways) {
      let runs = 0;
      const app = express();
      app.use((req, res, next) => {
        attach(req, res, String(req.headers["x-tag"] ?? "none"));
        next();
      });
      app.use(createExpressMiddleware({ ignoreIdentityHeaders: true, headerMode: "listed", ttl: 500 }));
      app.get("/state", async (req, res) => {
        runs++;
        await sleep(20);
        res.send(`state=${read(req, res)}`);
      });
      const http = createInProcessHttp(app);
      const get = (tag: string, auth: string) =>
        http.get("/state", { "x-tag": tag, authorization: auth }).then((r) => r.text());

      const [a1, a2, b] = await Promise.all([get("acme", "Bearer 1"), get("acme", "Bearer 2"), get("globex", "Bearer 1")]);
      expect([a1, a2, b]).toEqual(["state=acme", "state=acme", "state=globex"]);
      expect(runs).toBe(2);
    }
  });
});

// ══════════════════════════════════════════════════════════════════════
// #9a: Gate VaryIndex "*" learning for personal responses on status < 400
// ══════════════════════════════════════════════════════════════════════

describe("#9a Gate VaryIndex '*' learning on status < 400", () => {
  it("Express: 4xx/5xx responses with Cache-Control: no-store / private / Set-Cookie / Vary: * do not poison VaryIndex", async () => {
    const errorVariants = [
      { status: 503, headers: { "Cache-Control": "no-store" } },
      { status: 500, headers: { "Cache-Control": "private" } },
      { status: 401, headers: { "Set-Cookie": "err=1" } },
      { status: 429, headers: { Vary: "*" } },
    ];

    for (const variant of errorVariants) {
      let failOnce = true;
      let runs = 0;
      const app = express();
      app.use(createExpressMiddleware({ ttl: 500 }));
      app.get("/catalog", async (_req, res) => {
        runs++;
        if (failOnce) {
          failOnce = false;
          for (const [k, v] of Object.entries(variant.headers)) res.set(k, v);
          res.status(variant.status).send("transient-error");
          return;
        }
        await sleep(20);
        res.status(200).send(`ok-${runs}`);
      });

      const http = createInProcessHttp(app);
      const get = () => http.get("/catalog").then((r) => ({ status: r.status, body: r.text() }));

      // Transient error does not cache and must not poison VaryIndex with "*"
      expect(await get()).toEqual({ status: variant.status, body: "transient-error" });
      expect(runs).toBe(1);

      // Subsequent concurrent 200 requests STILL coalesce and cache!
      const [r1, r2] = await Promise.all([get(), get()]);
      expect(r1).toEqual({ status: 200, body: "ok-2" });
      expect(r2).toEqual({ status: 200, body: "ok-2" });
      expect(runs).toBe(2);

      // And subsequent request hits cache
      expect(await get()).toEqual({ status: 200, body: "ok-2" });
      expect(runs).toBe(2);
    }
  });

  it("Express: 2xx personal responses still learn '*' and do not coalesce subsequent requests", async () => {
    let runs = 0;
    const app = express();
    app.use(createExpressMiddleware({ ttl: 500 }));
    app.get("/personal", async (_req, res) => {
      const n = ++runs;
      await sleep(15);
      res.set("Cache-Control", "private").send(`p-${n}`);
    });
    const http = createInProcessHttp(app);
    const get = () => http.get("/personal").then((r) => r.text());

    expect(await get()).toBe("p-1");
    const [a, b] = await Promise.all([get(), get()]);
    expect(new Set([a, b])).toEqual(new Set(["p-2", "p-3"]));
    expect(runs).toBe(3);
  });

  it("Web: 4xx/5xx personal or Vary:* responses do not poison VaryIndex", async () => {
    const mw = createWebMiddleware({ ttl: 500 });
    let calls = 0;
    const req = () => ({ method: "GET", url: "https://api.test/catalog", headers: new Headers() });

    const handler = async () => {
      calls++;
      if (calls === 1) {
        return new Response("down", { status: 503, headers: { "cache-control": "no-store", "set-cookie": "a=1" } });
      }
      if (calls === 2) {
        return new Response("limited", { status: 429, headers: { vary: "*" } });
      }
      await sleep(20);
      return new Response(`healthy-${calls}`, { status: 200 });
    };

    expect((await mw(req(), handler)).status).toBe(503);
    expect((await mw(req(), handler)).status).toBe(429);

    // Concurrent 200s must still coalesce and cache
    const [a, b] = await Promise.all([mw(req(), handler), mw(req(), handler)]);
    expect(await a.text()).toBe("healthy-3");
    expect(await b.text()).toBe("healthy-3");
    expect(calls).toBe(3);

    // Cache hit
    expect(await (await mw(req(), handler)).text()).toBe("healthy-3");
    expect(calls).toBe(3);
  });
});

// ══════════════════════════════════════════════════════════════════════
// #9b: Capture encodingAtFirstWrite in patched.writeHead before orig.writeHead
// ══════════════════════════════════════════════════════════════════════

describe("#9b Capture encodingAtFirstWrite in patched.writeHead before orig.writeHead", () => {
  it("strips compression-added Content-Encoding when compression hooks res.writeHead and handler calls res.writeHead before res.end", async () => {
    const mw = createExpressMiddleware({ ttl: 500 });
    let runs = 0;
    const payload = "compressible payload ".repeat(30);

    // Simulates compression + on-headers middleware mounted BEFORE coalesceMiddleware:
    // adds Content-Encoding: gzip inside res.writeHead() (before res.end() is called).
    const onHeadersCompress = (req: IncomingMessage, res: ServerResponse) => {
      if (!/gzip/.test(String(req.headers["accept-encoding"] ?? ""))) return;
      const origWriteHead = res.writeHead.bind(res);
      const origWrite = res.write.bind(res);
      const origEnd = res.end.bind(res);
      const chunks: Buffer[] = [];
      let compressing = false;

      (res as any).writeHead = function (this: any, status: number, ...rest: any[]) {
        // Real compression checks if handler already set Content-Encoding
        const existing = res.getHeader("content-encoding");
        const headerArg = typeof rest[0] === "string" ? rest[1] : rest[0];
        const argHasEnc =
          headerArg &&
          typeof headerArg === "object" &&
          !Array.isArray(headerArg) &&
          Object.keys(headerArg).some((k) => k.toLowerCase() === "content-encoding");

        if (!existing && !argHasEnc) {
          compressing = true;
          res.setHeader("Content-Encoding", "gzip");
          res.removeHeader("Content-Length");
        }
        return (origWriteHead as any)(status, ...rest);
      };
      (res as any).write = function (chunk: any, enc?: any) {
        if (!compressing) return (origWrite as any)(chunk, enc);
        if (chunk) chunks.push(Buffer.from(chunk));
        return true;
      };
      (res as any).end = function (chunk?: any, enc?: any) {
        if (!compressing) {
          if (!res.headersSent) {
            // Replay calls res.end() without calling res.writeHead() explicitly
            if (!res.getHeader("content-encoding")) {
              compressing = true;
              res.setHeader("Content-Encoding", "gzip");
              res.removeHeader("Content-Length");
            }
          }
          if (!compressing) return (origEnd as any)(chunk, enc);
        }
        if (chunk) chunks.push(Buffer.from(chunk));
        const zipped = gzipSync(Buffer.concat(chunks));
        if (!res.headersSent) res.setHeader("Content-Length", zipped.length);
        return (origEnd as any)(zipped);
      };
    };

    const http = createInProcessHttp((req: IncomingMessage, res: ServerResponse) => {
      onHeadersCompress(req, res);
      mw(req, res, () => {
        runs++;
        setTimeout(() => {
          // Handler calls writeHead explicitly BEFORE writing body
          res.writeHead(200, { "Content-Type": "text/plain" });
          res.end(payload);
        }, 25);
      });
    });

    const [leader, follower] = await Promise.all([
      http.get("/doc", { "accept-encoding": "gzip" }),
      sleep(5).then(() => http.get("/doc", { "accept-encoding": "gzip" })),
    ]);
    const cached = await http.get("/doc", { "accept-encoding": "gzip" });

    expect(runs).toBe(1);
    for (const r of [leader, follower, cached]) {
      expect(r.status).toBe(200);
      expect(r.headers["content-encoding"]).toBe("gzip");
      expect(gunzipSync(r.body).toString()).toBe(payload);
    }
  });

  it("preserves Content-Encoding when the handler itself pre-encodes and passes it to writeHead", async () => {
    const mw = createExpressMiddleware({ ttl: 500 });
    let runs = 0;
    const rawText = "already compressed by handler";
    const preZipped = gzipSync(Buffer.from(rawText));

    const http = createInProcessHttp((req: IncomingMessage, res: ServerResponse) => {
      mw(req, res, () => {
        runs++;
        setTimeout(() => {
          res.writeHead(200, { "Content-Encoding": "gzip", "Content-Type": "text/plain" });
          res.end(preZipped);
        }, 20);
      });
    });

    const [leader, follower] = await Promise.all([
      http.get("/prezip", { "accept-encoding": "gzip" }),
      sleep(5).then(() => http.get("/prezip", { "accept-encoding": "gzip" })),
    ]);

    expect(runs).toBe(1);
    for (const r of [leader, follower]) {
      expect(r.headers["content-encoding"]).toBe("gzip");
      expect(gunzipSync(r.body).toString()).toBe(rawText);
    }
  });
});

// ══════════════════════════════════════════════════════════════════════
// #9c: Restore own rawHeaders & headersDistinct descriptors in trackHeaderReads
// ══════════════════════════════════════════════════════════════════════

describe("#9c Restore rawHeaders and headersDistinct descriptors in trackHeaderReads", () => {
  it("restores own data descriptors on req instead of deleting them or leaving tracking getters", async () => {
    const mw = createExpressMiddleware();
    const rawHeaders = ["X-Variant", "A"];
    const headersDistinct = { "x-variant": ["A"] };
    const req: any = {
      method: "GET",
      url: "/own",
      headers: { "x-variant": "A" },
      rawHeaders,
      headersDistinct,
    };

    await new Promise<void>((resolve) => {
      const res: any = {
        statusCode: 200,
        setHeader() {},
        getHeaders() { return {}; },
        end() { resolve(); },
      };
      mw(req, res, () => {
        // Handler reads rawHeaders (tracked)
        expect(req.rawHeaders).toEqual(["X-Variant", "A"]);
        res.end("ok");
      });
    });

    const rawDesc = Object.getOwnPropertyDescriptor(req, "rawHeaders");
    const distinctDesc = Object.getOwnPropertyDescriptor(req, "headersDistinct");
    expect(rawDesc).toBeDefined();
    expect(rawDesc?.get).toBeUndefined();
    expect(rawDesc?.value).toBe(rawHeaders);
    expect(rawDesc?.writable).toBe(true);
    expect(rawDesc?.enumerable).toBe(true);

    expect(distinctDesc).toBeDefined();
    expect(distinctDesc?.get).toBeUndefined();
    expect(distinctDesc?.value).toBe(headersDistinct);
    expect(distinctDesc?.writable).toBe(true);
    expect(distinctDesc?.enumerable).toBe(true);
  });

  it("restores inherited prototype getters by deleting temporary own tracking getters", async () => {
    const mw = createExpressMiddleware();
    const raw = ["X-Test", "1"];
    const distinct = { "x-test": ["1"] };
    const proto = {
      get rawHeaders() {
        return raw;
      },
      get headersDistinct() {
        return distinct;
      },
    };
    const req: any = Object.create(proto);
    req.method = "GET";
    req.url = "/proto";
    req.headers = { "x-test": "1" };

    await new Promise<void>((resolve) => {
      const res: any = {
        statusCode: 200,
        setHeader() {},
        getHeaders() { return {}; },
        end() { resolve(); },
      };
      mw(req, res, () => {
        expect(req.headersDistinct).toBe(distinct);
        res.end("ok");
      });
    });

    expect(Object.getOwnPropertyDescriptor(req, "rawHeaders")).toBeUndefined();
    expect(Object.getOwnPropertyDescriptor(req, "headersDistinct")).toBeUndefined();
    expect(req.rawHeaders).toBe(raw);
    expect(req.headersDistinct).toBe(distinct);
  });

  it("restores custom own getter descriptors and does not clobber handler reassignments", async () => {
    const mw = createExpressMiddleware();
    const customGetter = () => ["X-Custom", "1"];
    const req: any = { method: "GET", url: "/custom", headers: { "x-custom": "1" } };
    Object.defineProperty(req, "rawHeaders", {
      configurable: true,
      enumerable: true,
      get: customGetter,
    });
    const replaced = { "x-replaced": ["yes"] };
    req.headersDistinct = { "x-custom": ["1"] };

    await new Promise<void>((resolve) => {
      const res: any = {
        statusCode: 200,
        setHeader() {},
        getHeaders() { return {}; },
        end() { resolve(); },
      };
      mw(req, res, () => {
        req.headersDistinct = replaced;
        res.end("ok");
      });
    });

    // Original own getter restored verbatim
    expect(Object.getOwnPropertyDescriptor(req, "rawHeaders")?.get).toBe(customGetter);
    // Handler reassignment preserved
    expect(Object.getOwnPropertyDescriptor(req, "headersDistinct")?.value).toBe(replaced);
  });

  it("preserves real node:http IncomingMessage own rawHeaders and prototype headersDistinct after response finishes", async () => {
    const mw = createExpressMiddleware({ ttl: 500 });
    let finishRawDesc: PropertyDescriptor | undefined;
    let finishDistinctDesc: PropertyDescriptor | undefined;
    let finishRawValue: string[] | undefined;

    const http = createInProcessHttp((req: IncomingMessage, res: ServerResponse) => {
      mw(req, res, () => {
        res.on("finish", () => {
          finishRawDesc = Object.getOwnPropertyDescriptor(req, "rawHeaders");
          finishDistinctDesc = Object.getOwnPropertyDescriptor(req, "headersDistinct");
          finishRawValue = req.rawHeaders;
        });
        // Read rawHeaders inside handler to exercise tracking
        const seen = req.rawHeaders.join(",");
        res.end(seen.includes("alpha") ? "A" : "B");
      });
    });

    const r = await http.get("/real-node", { "x-mark": "alpha" });
    expect(r.text()).toBe("A");
    // On Node IncomingMessage, rawHeaders is an own data property; headersDistinct is an inherited prototype getter
    expect(finishRawDesc).toBeDefined();
    expect(finishRawDesc?.get).toBeUndefined();
    expect(Array.isArray(finishRawValue)).toBe(true);
    expect(finishRawValue?.some((v) => v === "alpha")).toBe(true);
    expect(finishDistinctDesc).toBeUndefined();
  });
});

// ══════════════════════════════════════════════════════════════════════
// #9d: Guard onClose with !ending & enforce byte limits on json/send fallbacks
// ══════════════════════════════════════════════════════════════════════

describe("#9d Guard onClose with !ending and enforce byte limits on json/send fallbacks", () => {
  it("does not abort capture when res.end() synchronously emits 'close'", async () => {
    const mw = createExpressMiddleware({ ttl: 500 });
    let runs = 0;

    const makeSyncCloseRes = () => {
      const ee = new EventEmitter();
      const chunks: string[] = [];
      let resolveDone!: (body: string) => void;
      const done = new Promise<string>((r) => (resolveDone = r));
      const res: any = Object.assign(ee, {
        statusCode: 200,
        headersSent: false,
        setHeader() {},
        getHeaders() { return {}; },
        write(c: any) { chunks.push(String(c)); return true; },
        end(c?: any) {
          if (c !== undefined) chunks.push(Buffer.isBuffer(c) ? c.toString() : String(c));
          res.headersSent = true;
          // Emit 'close' synchronously inside orig.end()
          res.emit("close");
          resolveDone(chunks.join(""));
          return res;
        },
      });
      return { res, done };
    };

    const call = () => {
      const req = { method: "GET", url: "/sync-close", headers: {} };
      const { res, done } = makeSyncCloseRes();
      mw(req, res, () => {
        runs++;
        setTimeout(() => res.end(`body-${runs}`), 25);
      });
      return done;
    };

    // Concurrent requests coalesce cleanly (not treated as passthrough)
    expect(await Promise.all([call(), call()])).toEqual(["body-1", "body-1"]);
    expect(runs).toBe(1);

    // And cached for subsequent request
    expect(await call()).toBe("body-1");
    expect(runs).toBe(1);
  });

  it("still releases waiting followers when 'close' fires before end() (real disconnect)", async () => {
    const mw = createExpressMiddleware({ handlerTimeoutMs: 5_000 });
    let runs = 0;

    const res1: any = Object.assign(new EventEmitter(), {
      statusCode: 200,
      headersSent: false,
      setHeader() {},
      getHeaders() { return {}; },
      end() {},
    });
    mw({ method: "GET", url: "/abort-before-end", headers: {} }, res1, () => {
      runs++;
      // Never ends
    });

    const followerDone = new Promise<string>((resolve) => {
      const res2: any = Object.assign(new EventEmitter(), {
        statusCode: 200,
        headersSent: false,
        setHeader() {},
        getHeaders() { return {}; },
        end(c?: any) { resolve(String(c ?? "")); },
      });
      mw({ method: "GET", url: "/abort-before-end", headers: {} }, res2, () => {
        runs++;
        res2.end("follower-own");
      });
    });

    await sleep(10);
    res1.emit("close"); // Disconnect before end()
    expect(await within(followerDone, 300)).toBe("follower-own");
    expect(runs).toBe(2);
  });

  it("enforces maxBodyBytes and maxCachedBodyBytes on res.json() and res.send() fallbacks that do not call res.end()", async () => {
    const makeFallbackRes = () => {
      let resolveDone!: (val: unknown) => void;
      const done = new Promise<unknown>((r) => (resolveDone = r));
      // Intentionally has json() and send(), NO end()
      const res: any = {
        statusCode: 200,
        headersSent: false,
        setHeader() {},
        getHeaders() { return {}; },
        status(c: number) { res.statusCode = c; return res; },
        json(body: unknown) { res.headersSent = true; resolveDone(body); return res; },
        send(body: unknown) { res.headersSent = true; resolveDone(body); return res; },
      };
      return { res, done };
    };

    // 1. Over maxBodyBytes -> passthrough (neither shared nor cached) for both json() and send()
    {
      const mw = createExpressMiddleware({ ttl: 500, maxBodyBytes: 40, maxCachedBodyBytes: 20 });
      let jsonRuns = 0;
      const callJson = () => {
        const { res, done } = makeFallbackRes();
        mw({ method: "GET", url: "/big-json", headers: {} }, res, () => {
          const n = ++jsonRuns;
          setTimeout(() => res.json({ data: "x".repeat(60), n }), 15);
        });
        return done;
      };
      const [j1, j2] = await Promise.all([callJson(), callJson()]);
      expect((j1 as any).n).not.toBe((j2 as any).n);
      expect(jsonRuns).toBe(2);

      let sendRuns = 0;
      const callSend = (payload: unknown, path: string) => {
        const { res, done } = makeFallbackRes();
        mw({ method: "GET", url: path, headers: {} }, res, () => {
          sendRuns++;
          setTimeout(() => res.send(payload), 15);
        });
        return done;
      };
      // Multibyte UTF-8 string: 15 emojis * 4 bytes = 60 bytes > 40 maxBodyBytes
      await Promise.all([callSend("😀".repeat(15), "/big-utf8"), callSend("😀".repeat(15), "/big-utf8")]);
      expect(sendRuns).toBe(2);

      // Buffer exceeding maxBodyBytes
      sendRuns = 0;
      await Promise.all([callSend(Buffer.alloc(50), "/big-buf"), callSend(Buffer.alloc(50), "/big-buf")]);
      expect(sendRuns).toBe(2);

      // Circular JSON payload (unserializable) -> treated as passthrough without throwing
      let circRuns = 0;
      const callCircular = () => {
        const { res, done } = makeFallbackRes();
        mw({ method: "GET", url: "/circ-json", headers: {} }, res, () => {
          const n = ++circRuns;
          const obj: any = { n };
          obj.self = obj;
          setTimeout(() => res.json(obj), 15);
        });
        return done;
      };
      const [c1, c2] = await Promise.all([callCircular(), callCircular()]);
      expect((c1 as any).n).not.toBe((c2 as any).n);
      expect(circRuns).toBe(2);
    }

    // 2. Between maxCachedBodyBytes and maxBodyBytes -> shared in-flight, NOT cached
    {
      const mw = createExpressMiddleware({ ttl: 500, maxBodyBytes: 100, maxCachedBodyBytes: 20 });
      let runs = 0;
      const callMed = () => {
        const { res, done } = makeFallbackRes();
        mw({ method: "GET", url: "/med-json", headers: {} }, res, () => {
          const n = ++runs;
          setTimeout(() => res.json({ data: "a".repeat(30), n }), 20);
        });
        return done;
      };
      const [m1, m2] = await Promise.all([callMed(), callMed()]);
      expect(m1).toEqual(m2); // shared in-flight
      expect(runs).toBe(1);

      // Next call must NOT come from cache (exceeds maxCachedBodyBytes)
      const m3 = await callMed();
      expect((m3 as any).n).toBe(2);
      expect(runs).toBe(2);
    }

    // 3. Within maxCachedBodyBytes -> shared AND cached
    {
      const mw = createExpressMiddleware({ ttl: 500, maxBodyBytes: 100, maxCachedBodyBytes: 50 });
      let runs = 0;
      const callSmall = () => {
        const { res, done } = makeFallbackRes();
        mw({ method: "GET", url: "/small-send", headers: {} }, res, () => {
          const n = ++runs;
          setTimeout(() => res.send(`ok-${n}`), 15);
        });
        return done;
      };
      expect(await Promise.all([callSmall(), callSmall()])).toEqual(["ok-1", "ok-1"]);
      expect(await callSmall()).toBe("ok-1");
      expect(runs).toBe(1);
    }
  });
});

// ══════════════════════════════════════════════════════════════════════
// #9e: Catch UnkeyableRequest & race reader.read() against timeout
// ══════════════════════════════════════════════════════════════════════

describe("#9e UnkeyableRequest passthrough and Web reader.read() timeout race", () => {
  it("createWebMiddleware catches UnkeyableRequest from oversized or throwing identity and falls back cleanly to next()", async () => {
    // 1. Oversized identity (> MAX_STATE_NODES = 20_000)
    const deep: any = {};
    let cur = deep;
    for (let i = 0; i < 25_000; i++) cur = cur.next = {};

    let runs = 0;
    const mwDeep = createWebMiddleware({ identity: () => deep, ttl: 500 });
    const req = () => ({ method: "GET", url: "https://api.test/u", headers: new Headers() });
    const handler = async () => {
      const mine = ++runs;
      await sleep(10);
      return new Response(`call-${mine}`);
    };

    const [a, b] = await Promise.all([mwDeep(req(), handler), mwDeep(req(), handler)]);
    expect(await a.text()).toBe("call-1");
    expect(await b.text()).toBe("call-2");
    expect(runs).toBe(2);

    // 2. Identity object with throwing getter
    const throwingObj = {};
    Object.defineProperty(throwingObj, "boom", {
      enumerable: true,
      get() {
        throw new Error("cannot read");
      },
    });
    let runs2 = 0;
    const mwThrow = createWebMiddleware({ identity: () => throwingObj });
    const r = await mwThrow(req(), async () => {
      runs2++;
      return new Response("passed-through");
    });
    expect(await r.text()).toBe("passed-through");
    expect(runs2).toBe(1);
  });

  it("createExpressMiddleware catches UnkeyableRequest even with ignoreIdentityHeaders: true and passes through to next()", async () => {
    let runs = 0;
    const app = express();
    app.use((req, _res, next) => {
      Object.defineProperty(req, "brokenProp", {
        enumerable: true,
        get() {
          throw new Error("getter-failed");
        },
      });
      next();
    });
    app.use(createExpressMiddleware({ ignoreIdentityHeaders: true, ttl: 500 }));
    app.get("/x", (_req, res) => {
      runs++;
      res.send(`ok-${runs}`);
    });
    app.use((err: Error, _req: any, res: any, _next: any) => {
      res.status(500).send(`error:${err.message}`);
    });

    const http = createInProcessHttp(app);
    const r = await http.get("/x");
    expect(r.status).toBe(200);
    expect(r.text()).toBe("ok-1");
    expect(runs).toBe(1);
  });

  it("releases followers on a Web body timeout and resumes the leader's pending read without caching it", async () => {
    for (const emitOneChunk of [false, true]) {
      const mw = createWebMiddleware({ handlerTimeoutMs: 40, ttl: 500 });
      let cancelled = false;
      let upstream!: ReadableStreamDefaultController<Uint8Array>;

      const stalledHandler = async () =>
        new Response(
          new ReadableStream<Uint8Array>({
            start(controller) {
              if (emitOneChunk) {
                controller.enqueue(new TextEncoder().encode("partial-"));
              }
              upstream = controller;
            },
            cancel() {
              cancelled = true;
            },
          })
        );

      const req = () => ({ method: "GET", url: `https://api.test/stall-${emitOneChunk}`, headers: new Headers() });

      const t0 = Date.now();
      const firstPromise = mw(req(), stalledHandler);
      const secondPromise = sleep(5).then(() => mw(req(), async () => new Response("follower-ok")));

      const firstRes = await within(firstPromise, 400);
      expect(Date.now() - t0).toBeLessThan(300);
      expect(cancelled).toBe(false);

      // Waiting follower was released at handlerTimeoutMs and ran its own handler
      const secondRes = await within(secondPromise, 400);
      expect(await secondRes.text()).toBe("follower-ok");
      expect(mw.coalescer.size).toBe(0);

      // The pending read belongs to the leader and must be replayed exactly once.
      upstream.enqueue(new TextEncoder().encode("late-"));
      upstream.enqueue(new TextEncoder().encode("tail"));
      upstream.close();
      expect(await within(firstRes.text(), 400)).toBe(emitOneChunk ? "partial-late-tail" : "late-tail");
      const fresh = await mw(req(), async () => new Response("fresh"));
      expect(await fresh.text()).toBe("fresh");
    }
  });

  it("forwards downstream cancellation after the leader resumes a timed-out Web body", async () => {
    const mw = createWebMiddleware({ handlerTimeoutMs: 20 });
    let reason: unknown;
    const stream = new ReadableStream<Uint8Array>({ cancel(value) { reason = value; } });
    const res = await within(mw(new Request("https://api.test/stall"), async () => new Response(stream)));
    await res.body!.cancel("gone");
    expect(reason).toBe("gone");
  });

  it("createWebMiddleware SWR background revalidation cancels a stalled upstream stream at handlerTimeoutMs without unhandled rejections", async () => {
    const unhandled: unknown[] = [];
    const onUnhandled = (e: unknown) => unhandled.push(e);
    process.on("unhandledRejection", onUnhandled);
    try {
      const mw = createWebMiddleware({ ttl: 20, swr: 500, handlerTimeoutMs: 40 });
      let calls = 0;
      let cancelled = false;
      const req = () => ({ method: "GET", url: "https://api.test/swr-stall", headers: new Headers() });

      const handler = async () => {
        calls++;
        if (calls === 1) return new Response("stale-v1");
        return new Response(
          new ReadableStream<Uint8Array>({
            start() {
              // Stalls forever
            },
            cancel() {
              cancelled = true;
            },
          })
        );
      };

      expect(await (await mw(req(), handler)).text()).toBe("stale-v1");
      await sleep(35);

      // Foreground caller gets 0ms stale immediately
      const t0 = Date.now();
      const stale = await mw(req(), handler);
      expect(await stale.text()).toBe("stale-v1");
      expect(Date.now() - t0).toBeLessThan(35);

      // Background stalled stream times out and cancels cleanly
      await sleep(80);
      expect(calls).toBe(2);
      expect(cancelled).toBe(true);
      expect(unhandled).toHaveLength(0);
    } finally {
      process.off("unhandledRejection", onUnhandled);
    }
  });
});
