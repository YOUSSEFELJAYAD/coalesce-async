/**
 * Second review round: requests that share a URL but not a response
 * (Range / conditional / fetch options / per-request GraphQL context),
 * key-structure ambiguities, and cross-pod abort handling.
 */
import { describe, it, expect, afterEach } from "vitest";
import { createServer, request, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import {
  RedisDistributedCoalescer,
  coalescedFetch,
  coalescedGraphQL,
  coalescedGrpc,
  createExpressMiddleware,
  createWebMiddleware,
  canonicalHttpKey,
  httpKey,
  strongHash,
  stableStringify,
} from "../src/index.js";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const express: any = await import("express").then((m) => m.default, () => null);

const servers: Server[] = [];
afterEach(async () => {
  await Promise.all(servers.splice(0).map((s) => new Promise((r) => s.close(() => r(null)))));
});

function rawGet(port: number, path: string, headers: Record<string, string> = {}) {
  return new Promise<{ status: number; body: string; headers: Record<string, any> }>((resolve, reject) => {
    const req = request({ host: "127.0.0.1", port, path, headers }, (res) => {
      let body = "";
      res.setEncoding("utf8");
      res.on("data", (c) => (body += c));
      res.on("end", () => resolve({ status: res.statusCode ?? 0, body, headers: res.headers }));
    });
    req.on("error", reject);
    req.end();
  });
}

describe("requests for the same URL that must not share a response", () => {
  it("node:http: a Range request's 206 is never given to (or cached for) a full request", async () => {
    const full = "0123456789abcdefghij";
    let runs = 0;
    const mw = createExpressMiddleware({ ttl: 300 });
    const server = createServer((req, res) =>
      mw(req, res, () => {
        runs++;
        setTimeout(() => {
          const m = /bytes=(\d+)-(\d+)/.exec(req.headers.range ?? "");
          if (m) {
            res.writeHead(206, { "Content-Range": `bytes ${m[1]}-${m[2]}/${full.length}` });
            res.end(full.slice(Number(m[1]), Number(m[2]) + 1));
          } else {
            res.end(full);
          }
        }, 25);
      })
    );
    servers.push(server);
    const port = await new Promise<number>((r) => server.listen(0, "127.0.0.1", () => r((server.address() as AddressInfo).port)));

    const [partial, partial2, whole] = await Promise.all([
      rawGet(port, "/file", { range: "bytes=0-4" }),
      rawGet(port, "/file", { range: "bytes=0-4" }),
      sleep(5).then(() => rawGet(port, "/file")),
    ]);
    expect([partial.status, partial.body]).toEqual([206, "01234"]);
    expect([partial2.status, partial2.body]).toEqual([206, "01234"]);
    expect([whole.status, whole.body]).toEqual([200, full]);
    expect(runs).toBe(2);

    // and from the cache
    expect((await rawGet(port, "/file")).body).toBe(full);
    expect((await rawGet(port, "/file", { range: "bytes=0-4" })).body).toBe("01234");
    expect((await rawGet(port, "/file", { range: "bytes=5-9" })).body).toBe("56789");
  });

  it.skipIf(!express)("express: a conditional request's 304 is never given to an unconditional request", async () => {
    const app = express();
    app.use(createExpressMiddleware({ ttl: 300 }));
    app.get("/doc", (_req: any, res: any) => setTimeout(() => res.send("the document body"), 25));
    const server: Server = await new Promise((r) => { const s = app.listen(0, "127.0.0.1", () => r(s)); });
    servers.push(server);
    const port = (server.address() as AddressInfo).port;

    const etag = (await rawGet(port, "/doc?warm=1")).headers.etag as string;
    expect(etag).toBeTruthy();

    const [conditional, plain] = await Promise.all([
      rawGet(port, "/doc", { "if-none-match": etag }),
      sleep(5).then(() => rawGet(port, "/doc")),
    ]);
    expect(conditional.status).toBe(304);
    expect([plain.status, plain.body]).toEqual([200, "the document body"]);
    expect((await rawGet(port, "/doc")).body).toBe("the document body");
    expect((await rawGet(port, "/doc", { "if-none-match": etag })).status).toBe(304);
  });

  it("web middleware separates Range requests", async () => {
    const mw = createWebMiddleware();
    let runs = 0;
    const call = (range?: string) =>
      mw({ method: "GET", url: "https://x.test/f", headers: new Headers(range ? { range } : {}) }, async () => {
        runs++;
        await sleep(15);
        return new Response(range ? "part" : "whole", { status: range ? 206 : 200 });
      }).then((r) => r.text());
    expect(await Promise.all([call("bytes=0-3"), call(), call()])).toEqual(["part", "whole", "whole"]);
    expect(runs).toBe(2);
  });

  it("coalescedFetch separates Range, conditional headers and response-shaping options", async () => {
    let calls = 0;
    const f = coalescedFetch({}, (async (_input: any, init: any) => {
      calls++;
      await sleep(10);
      return new Response(`redirect=${init?.redirect ?? "-"} range=${new Headers(init?.headers).get("range") ?? "-"}`);
    }) as typeof fetch);

    const texts = await Promise.all([
      f("https://x/r", { redirect: "manual" }),
      f("https://x/r", { redirect: "follow" }), // the default: same as no option
      f("https://x/r"),
      f("https://x/r", { headers: { range: "bytes=0-9" } }),
      f("https://x/r", { headers: { "If-None-Match": '"abc"' } }),
    ].map((p) => p.then((r) => r.text())));

    expect(calls).toBe(4);
    expect(texts[0]).toBe("redirect=manual range=-");
    expect(texts[1]).toBe(texts[2]);
    expect(texts[3]).toBe("redirect=- range=bytes=0-9");
  });

  it("coalescedGraphQL keys on per-request context and never coalesces a document containing a mutation", async () => {
    let calls = 0;
    const client = coalescedGraphQL({
      query: async (req: any) => { calls++; await sleep(10); return "data for " + req.context?.headers?.authorization; },
    });
    const ctx = (who: string) => ({ query: "{ me }", context: { headers: { authorization: who } } });
    const [a1, a2, b] = await Promise.all([client.query(ctx("alice")), client.query(ctx("alice")), client.query(ctx("bob"))]);
    expect([a1, a2, b]).toEqual(["data for alice", "data for alice", "data for bob"]);
    expect(calls).toBe(2);

    calls = 0;
    const doc = "query A{a},mutation B{pay}";
    await Promise.all([client.query({ query: doc }), client.query({ query: doc })]);
    expect(calls).toBe(2);
  });
});

describe("key structure cannot be imitated by URL text", () => {
  it("httpKey", () => {
    expect(httpKey("POST", "/pay", "B")).not.toBe(httpKey("POST", `/pay:${strongHash("B")}`));
    expect(httpKey("POST", "/pay")).not.toBe(httpKey("POST", "/pay", "x"));
    expect(httpKey("GET", "/x")).toBe("GET:/x");
  });

  it("canonicalHttpKey", () => {
    const headerHash = strongHash(stableStringify([["authorization", "t"]]));
    const withHeader = canonicalHttpKey("GET", "/me", null, { authorization: "t" }, { includeHeaders: ["authorization"] });
    for (const forged of [`/me:h:${headerHash}`, `/me h:${headerHash}`, `/me%20h:${headerHash}`, `/me\th:${headerHash}`]) {
      expect(canonicalHttpKey("GET", forged)).not.toBe(withHeader);
    }
    expect(canonicalHttpKey("GET", "/a?b=2&a=1")).toBe("GET:/a?a=1&b=2");
  });

  it("gRPC metadata suffix", async () => {
    let calls = 0;
    const raw = { get: async (_req: unknown, _opts?: unknown) => { calls++; await sleep(10); return calls; } };
    const client: any = coalescedGrpc("S", raw as any);
    await Promise.all([client.get({ id: 1 }, { meta: "a" }), client.get({ id: 1 }, { meta: "b" }), client.get({ id: 1 })]);
    expect(calls).toBe(3);
  });
});

describe("hop-by-hop headers", () => {
  it("are not copied from the first response to the others", async () => {
    const mw = createExpressMiddleware();
    const server = createServer((req, res) =>
      mw(req, res, () => {
        setTimeout(() => {
          res.setHeader("Connection", "close");
          res.setHeader("X-App", "1");
          res.end("ok");
        }, 20);
      })
    );
    servers.push(server);
    const port = await new Promise<number>((r) => server.listen(0, "127.0.0.1", () => r((server.address() as AddressInfo).port)));
    const agentHeaders = { connection: "keep-alive" };
    const [leader, follower] = await Promise.all([rawGet(port, "/x", agentHeaders), sleep(5).then(() => rawGet(port, "/x", agentHeaders))]);
    expect(leader.headers.connection).toBe("close");
    expect(follower.headers["x-app"]).toBe("1");
    expect(follower.body).toBe("ok");
    expect(follower.headers.connection).not.toBe("close");
  });
});

describe("RedisDistributedCoalescer", () => {
  function fakeRedis() {
    const store = new Map<string, { v: string; exp: number }>();
    const listeners: Array<(ch: string, m: string) => void> = [];
    const live = (k: string) => { const e = store.get(k); return e && e.exp > Date.now() ? e : undefined; };
    const redis: any = {
      async get(k: string) { return live(k)?.v ?? null; },
      async set(k: string, v: string, _m: string, d: number, flag: string) {
        const e = live(k);
        if (flag === "NX" ? e : !e) return null;
        store.set(k, { v, exp: Date.now() + d });
        return "OK";
      },
      async publish(ch: string, m: string) { queueMicrotask(() => listeners.slice().forEach((l) => l(ch, m))); return 1; },
      async subscribe() {},
      async unsubscribe() {},
      on(_e: string, l: any) { listeners.push(l); return redis; },
      removeListener(_e: string, l: any) { const i = listeners.indexOf(l); if (i >= 0) listeners.splice(i, 1); return redis; },
    };
    return redis;
  }

  it("when the executing pod's callers all abort, waiting pods run the work instead of receiving the abort", async () => {
    const redis = fakeRedis();
    const a = new RedisDistributedCoalescer({ redis, pollIntervalMs: 10 });
    const b = new RedisDistributedCoalescer({ redis, pollIntervalMs: 10, waitTimeoutMs: 2_000 });
    let runs = 0;
    const fn = (signal: AbortSignal) =>
      new Promise<string>((resolve, reject) => {
        const n = ++runs;
        const t = setTimeout(() => resolve(`value from run ${n}`), 60);
        signal.addEventListener("abort", () => { clearTimeout(t); reject(new DOMException("aborted", "AbortError")); });
      });

    const ac = new AbortController();
    const first = a.dedupe("k", fn, { signal: ac.signal });
    first.catch(() => {});
    await sleep(15);
    const second = b.dedupe("k", fn);
    await sleep(15);
    ac.abort();

    await expect(first).rejects.toThrow();
    expect(await second).toBe("value from run 2");
  });

  it("ignores messages on its channel that are not its own payloads", async () => {
    const redis = fakeRedis();
    const a = new RedisDistributedCoalescer({ redis, pollIntervalMs: 10 });
    const b = new RedisDistributedCoalescer({ redis, pollIntervalMs: 10, waitTimeoutMs: 2_000 });
    let runs = 0;
    const first = a.dedupe("g", async () => { runs++; await sleep(60); return "good"; });
    await sleep(10);
    const second = b.dedupe("g", async () => { runs++; return "own"; });
    await sleep(10);
    await redis.publish("coalesce:pub:g", "not json{");
    await redis.publish("coalesce:pub:g", '{"type":"other"}');
    expect(await Promise.all([first, second])).toEqual(["good", "good"]);
    expect(runs).toBe(1);
  });
});
