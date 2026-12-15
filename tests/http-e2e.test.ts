/**
 * End-to-end tests of Fetch and Express/Connect middleware on real servers
 * built with nothing but node:http and node:https (no framework needed):
 * real sockets, real ServerResponse objects, real TLS client certificates.
 */
import { describe, it, expect, afterEach, beforeAll, afterAll } from "vitest";
import { createServer, get as httpGet, type IncomingMessage, type ServerResponse, type Server } from "node:http";
import { createServer as createTlsServer, request as httpsRequest } from "node:https";
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { AddressInfo } from "node:net";
import { createHash } from "node:crypto";
import { Coalescer, coalescedFetch, createExpressMiddleware, type MiddlewareOptions } from "../src/index.js";
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

type Handler = (req: IncomingMessage, res: ServerResponse) => void;

const servers: Server[] = [];
afterEach(async () => {
  await Promise.all(servers.splice(0).map((s) => new Promise((r) => s.close(() => r(null)))));
});

function listen(server: Server): Promise<number> {
  servers.push(server);
  return new Promise((resolve) => server.listen(0, "127.0.0.1", () => resolve((server.address() as AddressInfo).port)));
}

/** Connect-style stack: the middleware, then the route handler. */
function stack(opts: MiddlewareOptions, route: Handler): Handler {
  const mw = createExpressMiddleware(opts);
  return (req, res) =>
    mw(req, res, (err?: unknown) => {
      if (err) {
        res.statusCode = 500;
        res.end("error");
        return;
      }
      route(req, res);
    });
}

describe("coalesced Fetch on a real HTTP server", () => {
  it("isolates private replies and shares public requests only within a tenant", async () => {
    let serverRequests = 0;
    const port = await listen(createServer((req, res) => {
      const id = ++serverRequests;
      if (req.url === "/cookie") res.setHeader("Set-Cookie", `session=synthetic-${id}`);
      if (req.url === "/vary") res.setHeader("Vary", "*");
      if (req.url === "/private") res.setHeader("Cache-Control", "private");
      if (req.url === "/no-store") res.setHeader("Cache-Control", "no-store");
      res.end(`${req.headers.baggage}/${id}`);
    }));
    const load = coalescedFetch({ ttl: 5000 });
    let fetchCalls = 0;
    const read = async (path: string, tenant = "a") => {
      fetchCalls++;
      return (await load(`http://127.0.0.1:${port}/${path}`, { headers: { baggage: tenant } })).text();
    };
    for (const path of ["cookie", "vary", "private", "no-store"]) {
      const before = serverRequests;
      const responses = await Promise.all([read(path), read(path), read(path)]);
      expect(serverRequests - before).toBe(3);
      responses.push(await read(path));
      expect(serverRequests - before).toBe(4);
      expect(new Set(responses).size).toBe(4);
      expect(load.coalescer.cacheSize).toBe(0);
    }
    expect(serverRequests).toBe(16);
    const beforePublic = load.coalescer.getMetrics();
    const [first, second, other] = await Promise.all([read("public"), read("public"), read("public", "b")]);
    expect(first).toBe(second);
    expect(first).toMatch(/^a\//);
    expect(other).toMatch(/^b\//);
    expect(serverRequests).toBe(18);
    expect(await read("public", "b")).toBe(other);
    expect({ fetchCalls, serverRequests }).toEqual({ fetchCalls: 20, serverRequests: 18 });
    const afterPublic = load.coalescer.getMetrics();
    expect(afterPublic.coalescedHits - beforePublic.coalescedHits).toBe(1);
    expect(afterPublic.cacheHits - beforePublic.cacheHits).toBe(1);
  });
});

describe("middleware on a plain node:http server", () => {
  it("coalesces concurrent requests and replays status, headers and body bytes", async () => {
    let runs = 0;
    const port = await listen(createServer(stack({}, (_req, res) => {
      runs++;
      setTimeout(() => {
        res.writeHead(203, { "Content-Type": "application/json; charset=utf-8", "X-Trace": "abc" });
        res.write('{"greeting":');
        res.end('"héllo ✓"}');
      }, 40);
    })));

    const responses = await Promise.all(Array.from({ length: 8 }, () => fetch(`http://127.0.0.1:${port}/x?b=2&a=1`)));
    expect(runs).toBe(1);
    for (const r of responses) {
      expect(r.status).toBe(203);
      expect(r.headers.get("x-trace")).toBe("abc");
      expect(await r.json()).toEqual({ greeting: "héllo ✓" });
    }
  });

  it("separates credentials and never shares or caches a response that sets a cookie", async () => {
    let runs = 0;
    const port = await listen(createServer(stack({ ttl: 300 }, (req, res) => {
      const who = req.headers.authorization;
      if (!who) {
        res.statusCode = 401;
        res.end("unauthorized");
        return;
      }
      runs++;
      setTimeout(() => {
        res.setHeader("Set-Cookie", `sid=S-${who}`);
        res.end(`hello ${who}`);
      }, 30);
    })));
    const get = (auth?: string) => fetch(`http://127.0.0.1:${port}/me`, { headers: auth ? { authorization: auth } : {} });

    const [a1, a2, bob, anon] = await Promise.all([get("alice"), get("alice"), get("bob"), get()]);
    // A cookie-setting response belongs to one request: each request ran its own handler
    expect(runs).toBe(3);
    expect(await a1.text()).toBe("hello alice");
    expect(await a2.text()).toBe("hello alice");
    expect(await bob.text()).toBe("hello bob");
    expect(anon.status).toBe(401);
    expect(a1.headers.get("set-cookie")).toBe("sid=S-alice");
    expect(a2.headers.get("set-cookie")).toBe("sid=S-alice");
    expect(bob.headers.get("set-cookie")).toBe("sid=S-bob");

    expect((await get()).status).toBe(401);
    await (await get("alice")).text();
    expect(runs).toBe(4);
  });

  it("serves from the TTL cache and does not share oversized responses", async () => {
    let runs = 0;
    const port = await listen(createServer(stack({ ttl: 300, maxBodyBytes: 1000 }, (req, res) => {
      runs++;
      setTimeout(() => res.end(req.url === "/big" ? "x".repeat(5000) : "small"), 20);
    })));
    const text = (path: string) => fetch(`http://127.0.0.1:${port}${path}`).then((r) => r.text());

    expect(await Promise.all([text("/small"), text("/small")])).toEqual(["small", "small"]);
    expect(await text("/small")).toBe("small");
    expect(runs).toBe(1);

    runs = 0;
    const big = await Promise.all([text("/big"), text("/big")]);
    expect(big.map((b) => b.length)).toEqual([5000, 5000]);
    expect(runs).toBe(2); // too large to capture: each request ran its own handler
  });

  it("releases waiting requests when the first client disconnects before a response", async () => {
    let runs = 0;
    const port = await listen(createServer(stack({ handlerTimeoutMs: 5_000 }, (_req, res) => {
      runs++;
      if (runs === 1) return; // the first handler never answers
      res.end("answered");
    })));

    const ac = new AbortController();
    const first = fetch(`http://127.0.0.1:${port}/stuck`, { signal: ac.signal }).catch(() => null);
    await sleep(40);
    const second = fetch(`http://127.0.0.1:${port}/stuck`).then((r) => r.text());
    await sleep(40);
    ac.abort(); // client of the stuck request goes away
    await first;

    expect(await second).toBe("answered");
    expect(runs).toBe(2);
  });
});

// ─── mTLS ─────────────────────────────────────────────────────────────

let certDir: string | undefined;
let haveOpenssl = true;
try {
  execFileSync("openssl", ["version"], { stdio: "ignore" });
} catch {
  haveOpenssl = false;
}

function selfSigned(name: string): { key: Buffer; cert: Buffer } {
  const key = join(certDir!, `${name}.key`);
  const cert = join(certDir!, `${name}.crt`);
  execFileSync(
    "openssl",
    ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-subj", `/CN=${name}`, "-keyout", key, "-out", cert],
    { stdio: "ignore" }
  );
  return { key: readFileSync(key), cert: readFileSync(cert) };
}

describe.skipIf(!haveOpenssl)("middleware over real mutual TLS", () => {
  let serverId: { key: Buffer; cert: Buffer };
  let alice: { key: Buffer; cert: Buffer };
  let bob: { key: Buffer; cert: Buffer };

  beforeAll(() => {
    certDir = mkdtempSync(join(tmpdir(), "coalesce-mtls-"));
    serverId = selfSigned("localhost");
    alice = selfSigned("alice");
    bob = selfSigned("bob");
  }, 60_000);

  afterAll(() => {
    if (certDir) rmSync(certDir, { recursive: true, force: true });
  });

  function get(port: number, client?: { key: Buffer; cert: Buffer }): Promise<{ status: number; body: string }> {
    return new Promise((resolve, reject) => {
      const req = httpsRequest(
        // agent:false => a fresh TLS handshake (and certificate) per request
        { host: "127.0.0.1", port, path: "/whoami", method: "GET", agent: false, rejectUnauthorized: false, ...client },
        (res) => {
          let body = "";
          res.setEncoding("utf8");
          res.on("data", (c) => (body += c));
          res.on("end", () => resolve({ status: res.statusCode ?? 0, body }));
        }
      );
      req.on("error", reject);
      req.end();
    });
  }

  it("never shares a response between different client certificates", async () => {
    let runs = 0;
    const handler = stack({ ttl: 300 }, (req, res) => {
      const cert = (req.socket as any).getPeerCertificate();
      if (!cert || !cert.subject) {
        res.statusCode = 401;
        res.end("certificate required");
        return;
      }
      runs++;
      setTimeout(() => res.end(`hello ${cert.subject.CN}`), 40);
    });
    const port = await listen(
      createTlsServer({ key: serverId.key, cert: serverId.cert, requestCert: true, rejectUnauthorized: false }, handler) as unknown as Server
    );

    const results = await Promise.all([get(port, alice), get(port, alice), get(port, bob), get(port)]);
    expect(results.map((r) => r.body)).toEqual(["hello alice", "hello alice", "hello bob", "certificate required"]);
    expect(results[3].status).toBe(401);
    expect(runs).toBe(2); // alice's two requests shared one run; bob had his own

    // from cache: each certificate still gets only its own response
    expect((await get(port, bob)).body).toBe("hello bob");
    expect((await get(port, alice)).body).toBe("hello alice");
    expect((await get(port)).status).toBe(401);
    expect(runs).toBe(2);
  });
});

describe("Connect response state over loopback", () => {
  it("passes through after headers have been sent", async () => {
    const middleware = createExpressMiddleware({ ttl: 1000 });
    let runs = 0;
    const port = await listen(createServer((req, res) => {
      res.flushHeaders();
      middleware(req, res, () => res.end(String(++runs)));
    }));
    const read = async () => (await fetch(`http://127.0.0.1:${port}/`, { signal: AbortSignal.timeout(1500) })).text();
    expect(await read()).toBe("1");
    expect(await read()).toBe("2");
  });

  it("replays an explicit header removal even when only the cache hit had the preset", async () => {
    const middleware = createExpressMiddleware({ ttl: 1000 });
    let runs = 0;
    const port = await listen(createServer((req, res) => {
      if (req.headers["x-preview"]) res.setHeader("x-preview", "enabled");
      middleware(req, res, () => {
        res.removeHeader("x-preview");
        res.end(String(++runs));
      });
    }));
    const url = `http://127.0.0.1:${port}/`;
    expect(await (await fetch(url)).text()).toBe("1");
    const second = await fetch(url, { headers: { "x-preview": "yes" } });
    expect(await second.text()).toBe("1");
    expect(second.headers.has("x-preview")).toBe(false);
  });
});

describe("header identity on real sockets", () => {
  for (const headerMode of ["auto", "all"] as const) {
    it(`separates repeated header lines from a single joined value in ${headerMode} mode`, async () => {
      let calls = 0;
      const port = await listen(createServer(stack({ ttl: 2000, headerMode }, (req, res) => {
        calls++;
        res.end(req.headersDistinct["x-scope"]![0]);
      })));
      const read = (scope: string | string[]) => new Promise<string>((resolve, reject) => {
        httpGet({ host: "127.0.0.1", port, headers: { "x-scope": scope } }, response => {
          let data = "";
          response.setEncoding("utf8");
          response.on("data", chunk => { data += chunk; });
          response.on("end", () => resolve(data));
          response.on("error", reject);
        }).on("error", reject);
      });
      expect(await Promise.all([read(["a", "b"]), read("a, b")])).toEqual(["a", "a, b"]);
      expect(await read(["a", "b"])).toBe("a");
      expect(await read("a, b")).toBe("a, b");
      expect(calls).toBe(2);
    });
  }
});

describe("generic coalescer recipes against loopback servers", () => {
  it("shares one WebSocket upgrade per reconnect burst after rejection and disconnect", async () => {
    const server = createServer();
    const sockets = new Set<import("node:stream").Duplex>();
    let upgrades = 0;
    server.on("upgrade", (req, socket) => {
      sockets.add(socket);
      socket.on("close", () => sockets.delete(socket));
      if (++upgrades === 1) {
        socket.end("HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
        return;
      }
      // Only the opening handshake is needed for the reconnect recipe.
      const accept = createHash("sha1")
        .update(req.headers["sec-websocket-key"] + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest("base64");
      socket.write("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
        "Sec-WebSocket-Accept: " + accept + "\r\n\r\n");
    });
    const port = await listen(server);
    const c = new Coalescer();
    const connect = () => c.dedupe("ws:reconnect", () => new Promise<WebSocket>((resolve, reject) => {
      const ws = new WebSocket("ws://127.0.0.1:" + port);
      ws.onopen = () => resolve(ws);
      ws.onerror = () => reject(new Error("upgrade failed"));
    }));
    const disconnect = () => { for (const socket of sockets) socket.destroy(); };
    try {
      const failed = await Promise.allSettled(Array.from({ length: 5 }, connect));
      expect(failed.every(result => result.status === "rejected" && result.reason.message === "upgrade failed")).toBe(true);
      expect(upgrades).toBe(1);
      const opened = await Promise.all(Array.from({ length: 5 }, connect));
      expect(new Set(opened).size).toBe(1);
      expect(opened[0].readyState).toBe(WebSocket.OPEN);
      expect(upgrades).toBe(2);
      const closed = new Promise<void>(resolve => { opened[0].onclose = () => resolve(); });
      disconnect();
      await closed;
      const next = await Promise.all([connect(), connect()]);
      expect(next[0]).toBe(next[1]);
      expect(next[0]).not.toBe(opened[0]);
      expect(upgrades).toBe(3);
    } finally {
      disconnect();
    }
  });

  it("queues duplicate HTTP reads behind a busy slot and shares a retry of a 429", async () => {
    const started = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const paths: string[] = [];
    const itemWaiters: number[] = [];
    const c = new Coalescer({ ttl: 5000, maxInflight: 1, overflow: "queue" });
    const port = await listen(createServer(async (req, res) => {
      paths.push(req.url!);
      if (req.url === "/busy") {
        started.resolve();
        await release.promise;
      } else if (req.url === "/item") {
        itemWaiters.push(c.entries().find(entry => entry.key === "/item")?.waiters ?? 0);
        if (itemWaiters.length === 1) {
          res.writeHead(429).end("try later");
          return;
        }
      }
      res.end(req.url);
    }));
    const read = (path: string) => c.dedupe(path, async signal => {
      const response = await fetch("http://127.0.0.1:" + port + path, { signal });
      const text = await response.text();
      if (!response.ok) throw new Error(String(response.status));
      return text;
    }, { retry: { attempts: 2, backoffMs: 0, retryIf: err => err instanceof Error && err.message === "429" } });
    try {
      const busy = read("/busy");
      await started.promise;
      const pair = [read("/item"), read("/item")];
      expect(c.queueSize).toBe(2);
      expect(paths).toEqual(["/busy"]);
      release.resolve();
      expect(await Promise.all([busy, ...pair])).toEqual(["/busy", "/item", "/item"]);
      expect(itemWaiters).toEqual([2, 2]);
      expect(c.getMetrics()).toMatchObject({
        originExecutions: 2, retriedAttempts: 1, currentQueueSize: 0, cacheHits: 0,
      });
      expect(await read("/item")).toBe("/item");
      expect(paths).toEqual(["/busy", "/item", "/item"]);
      expect(c.getMetrics().cacheHits).toBe(1);
    } finally {
      release.resolve();
      c.invalidate();
    }
  });

  it("replays event-stream bytes to a late reader that survives the original reader leaving", async () => {
    const release = Promise.withResolvers<void>();
    let requests = 0;
    const port = await listen(createServer(async (_req, res) => {
      requests++;
      res.writeHead(200, { "content-type": "text/event-stream" });
      res.write("data: first\n\n");
      await release.promise;
      res.end("data: next\n\n");
    }));
    const c = new Coalescer();
    async function* source(signal: AbortSignal) {
      const response = await fetch("http://127.0.0.1:" + port, { signal });
      const reader = response.body!.pipeThrough(new TextDecoderStream()).getReader();
      try {
        for (;;) {
          const { done, value } = await reader.read();
          if (done) return;
          yield value;
        }
      } finally {
        reader.releaseLock();
      }
    }
    const leaving = new AbortController();
    const first = c.dedupeStream("events", source, { signal: leaving.signal })[Symbol.asyncIterator]();
    try {
      let received = "";
      while (!received.includes("\n\n")) {
        const chunk = await first.next();
        expect(chunk.done).toBe(false);
        received += chunk.value;
      }
      expect(received).toBe("data: first\n\n");
      const late = c.dedupeStream("events", source);
      leaving.abort();
      await expect(first.next()).rejects.toMatchObject({ name: "AbortError" });
      release.resolve();
      let body = "";
      for await (const chunk of late) body += chunk;
      expect(body).toBe("data: first\n\ndata: next\n\n");
      expect(requests).toBe(1);
      expect(c.hasStream("events")).toBe(false);
    } finally {
      leaving.abort();
      release.resolve();
    }
  });
});
