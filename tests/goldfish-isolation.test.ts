import { createHash } from "node:crypto";
import { EventEmitter } from "node:events";
import { setImmediate as tick } from "node:timers/promises";
import { runInNewContext } from "node:vm";
import { describe, expect, it, vi } from "vitest";
import {
  canonicalHttpKey, CircuitBreakerOpenError, Coalescer, createExpressMiddleware, createWebMiddleware,
  grpcKey, httpKey, normalizeUrlQuery, stableStringify, strongHash, type MiddlewareOptions,
  IDENTITY_HEADERS, ROUTING_HEADERS, VARIANT_HEADERS,
} from "../src/index.js";

function connect(
  mw: ReturnType<typeof createExpressMiddleware>,
  req: Record<string, any>,
  handler: (req: any, res: any) => void,
  locals?: unknown
) {
  const request = { method: "GET", url: "/items", headers: {}, ...req };
  const { promise, resolve, reject } = Promise.withResolvers<any>();
  const headers: Record<string, any> = Object.create(null);
  const res = Object.assign(new EventEmitter(), {
    locals,
    getHeaders: () => headers,
    getHeader: (k: string) => headers[k.toLowerCase()],
    setHeader: (k: string, v: string) => { headers[k.toLowerCase()] = v; },
    flushHeaders() {},
    write() {},
    json: resolve,
    end: (chunk: Uint8Array | string) => resolve(String(chunk)),
  });
  mw(request, res, err => err ? reject(err) : handler(request, res));
  return { res, done: promise };
}

const webReq = (headers: Record<string, string> = {}) => new Request("https://example.test/items", { headers });

describe("middleware key isolation", () => {
  it("copies each Web chunk before asking a producer to reuse its buffer", async () => {
    const web = createWebMiddleware({ ttl: 1000 });
    let runs = 0;
    const read = async () => (await web(webReq(), async () => {
      runs++;
      const scratch = Buffer.alloc(1);
      let index = 0;
      return new Response(new ReadableStream<Uint8Array>({
        pull(controller) {
          if (index === 3) return controller.close();
          scratch[0] = 65 + index++;
          controller.enqueue(scratch);
        },
      }, { highWaterMark: 0 }));
    })).text();
    expect(await Promise.all([read(), read()])).toEqual(["ABC", "ABC"]);
    expect(await read()).toBe("ABC");
    expect(runs).toBe(1);
  });

  it("bypasses sharing when even formatting the identity error would throw", async () => {
    const broken = { get tenant() { throw Object.create(null); } };
    const web = createWebMiddleware({ ttl: 1000, identity: () => broken });
    const express = createExpressMiddleware({ ttl: 1000 });
    const read = async (tenant: string) => {
      const a = web(webReq(), async () => new Response(tenant));
      const b = connect(express, { context: broken }, (_, res) => res.end(tenant));
      return Promise.all([a.then(r => r.text()), b.done]);
    };
    expect(await Promise.all([read("a"), read("b")])).toEqual([["a", "a"], ["b", "b"]]);
    expect(web.coalescer.cacheSize + express.coalescer.cacheSize).toBe(0);
  });

  it.each(["session", "query", "locals"])("separates hidden tenant fields in Express %s", async (place) => {
    const mw = createExpressMiddleware({ ttl: 1000 });
    const read = (tenant: string) => {
      const state = Object.defineProperty({}, "tenant", { value: tenant });
      return connect(mw, place === "locals" ? {} : { [place]: state },
        (req, res) => res.end((place === "locals" ? res.locals : req[place]).tenant),
        place === "locals" ? state : undefined).done;
    };
    expect(await Promise.all([read("a"), read("b"), read("a")])).toEqual(["a", "b", "a"]);
    expect(mw.coalescer.cacheSize).toBe(2);
  });

  it("settles both Web callers even when the leader's error message throws", async () => {
    const web = createWebMiddleware({ handlerTimeoutMs: 10 });
    const failure = Object.defineProperty(new Error(), "message", {
      get() { throw new Error("unreadable"); },
    });
    const leader = web(webReq(), async () => { throw failure; }).catch(err => err);
    const follower = web(webReq(), async () => new Response("survived"));
    expect(await leader).toBe(failure);
    expect(await (await follower).text()).toBe("survived");
    expect(web.coalescer.size).toBe(0);
  }, 1000);

  it("snapshots what the handler received, including missing and empty header values", async () => {
    const express = createExpressMiddleware({ ttl: 500 });
    const web = createWebMiddleware({ ttl: 500, headerMode: "listed" });
    const invoke = async (tenant?: string) => {
      const headers: Record<string, string> = tenant === undefined ? {} : { "x-tenant": tenant };
      const req = webReq(headers);
      const a = web(req, async () => {
        const name = req.headers.get("x-tenant") ?? "absent";
        req.headers.delete("x-tenant");
        return new Response(name, { headers: { Vary: "X-Tenant" } });
      });
      const b = connect(express, { headers }, (r, res) => {
        const name = r.headers["x-tenant"] ?? "absent";
        delete r.headers["x-tenant"];
        res.end(name);
      });
      return Promise.all([a.then(r => r.text()), b.done]);
    };
    for (const tenant of ["a", "", undefined, "a"]) {
      expect(await invoke(tenant)).toEqual([tenant ?? "absent", tenant ?? "absent"]);
    }
    expect(express.coalescer.cacheSize).toBe(3);
    expect(web.coalescer.cacheSize).toBe(3);
  });

  it("preserves explicit client-IP reads alongside enumeration and notices new prototype-named headers", async () => {
    const mw = createExpressMiddleware({ ttl: 500 });
    const ip = (value: string) => connect(mw, { headers: { "x-forwarded-for": value } }, (req, res) => {
      Object.keys(req.headers);
      res.end(req.headers["x-forwarded-for"]);
    }).done;
    expect(await Promise.all([ip("one"), ip("two")])).toEqual(["one", "two"]);
    const proto = (headers: object) => connect(mw, { url: "/proto", headers }, (req, res) => {
      res.end(Object.hasOwn(req.headers, "__proto__") ? req.headers["__proto__"] : "absent");
    }).done;
    expect(await Promise.all([proto({}), proto({ ["__proto__"]: "tenant" })])).toEqual(["absent", "tenant"]);
  });

  it("keeps repeated and comma-containing headers separate even after downstream mutation", async () => {
    for (const headerMode of ["auto", "all"] as const) {
      const mw = createExpressMiddleware({ headerMode });
      const call = (value: string | string[]) => connect(mw, { headers: { "x-tenant": value } }, (req, res) => {
        const tenant = req.headers["x-tenant"];
        if (Array.isArray(tenant)) res.end(tenant.shift());
        else res.end(tenant);
      }).done;
      expect(await Promise.all([call(["a", "b"]), call("a, b")])).toEqual(["a", "a, b"]);
    }
  });

  it("keeps request, response and session state separate while dropping stripped query parameters", async () => {
    const mw = createExpressMiddleware({ ttl: 500, headerMode: "listed" });
    const tenant = Symbol("tenant");
    let calls = 0;
    const call = (req: object, locals?: object) => connect(mw, req, (_req, res) => res.json(++calls), locals).done;
    const toJSON = () => ({});
    const replies = await Promise.all([
      call({ locals: { a: 1 } }), call({}, { a: 1 }),
      call({}, { [tenant]: "one", toJSON }), call({}, { [tenant]: "two", toJSON }),
      call({ sessionID: "one" }), call({ sessionID: "two" }),
      call({ user: null }), call({}),
      call({ url: "/items?_t=1", query: { _t: "1" } }),
      call({ url: "/items?_t=2", query: { _t: "2" } }),
    ]);
    expect(replies).toEqual([1, 2, 3, 4, 5, 6, 7, 8, 8, 8]);
  });

  it("isolates credentials unless the endpoint opts out, and honors explicit includes and custom keys", async () => {
    const cases: Array<[MiddlewareOptions, number]> = [
      [{}, 2],
      [{ ignoreIdentityHeaders: true }, 1],
      [{ ignoreIdentityHeaders: true, includeHeaders: ["Authorization"] }, 2],
      [{ keyGenerator: () => "public" }, 1],
      [{ keyGenerator: () => "public", headerMode: "all" }, 2],
    ];
    for (const [opts, expected] of cases) {
      let origins = 0;
      const mw = createWebMiddleware(opts);
      const call = (auth: string) => mw(webReq({ authorization: auth }), async () => new Response(String(++origins)));
      await Promise.all([call("a"), call("b"), call("a")]);
      expect(origins).toBe(expected);
    }
  });

  it("does not prime a learned variant when the source flight was invalidated or a cache predicate failed", async () => {
    for (const invalidate of [true, false]) {
      const c = new Coalescer({ ttl: 500, shouldCache: () => {
        if (!invalidate) throw new Error("unexpected internal shape");
        return true;
      } });
      const mw = createWebMiddleware(c, { headerMode: "listed" });
      expect(mw.coalescer).toBe(c);
      const res = await mw(webReq(), async () => {
        if (invalidate) c.invalidatePattern("*");
        return new Response("own", { headers: { Vary: "X-Tenant" } });
      });
      expect(await res.text()).toBe("own");
      expect(c.cacheSize).toBe(0);
    }
  });

  it("does not prime a newly learned variant while that key is being mutated", async () => {
    const keys: string[] = [];
    const probe = createWebMiddleware({ headerMode: "listed", onSettle: key => keys.push(key) });
    const handler = async () => new Response("ok", { headers: { Vary: "X-Tenant" } });
    await probe(webReq(), handler);
    await probe(webReq(), handler);
    expect(keys[1]).toContain(" v:");
    const mw = createWebMiddleware({ ttl: 500, headerMode: "listed" });
    const c = mw.coalescer;
    const gate = Promise.withResolvers<void>();
    const writing = c.mutate(keys[1], () => gate.promise);
    try {
      await mw(webReq(), handler);
      expect(c.hasCached(keys[1])).toBe(false);
    } finally {
      gate.resolve();
      await writing;
    }
  });
});

describe("middleware lifecycle", () => {
  it("counts a Web failure once, lets the follower run and opens the breaker without retrying next()", async () => {
    const c = new Coalescer({ retry: { attempts: 3 }, circuitBreaker: { failureThreshold: 1 } });
    const mw = createWebMiddleware(c);
    const cause = new Error("failed");
    let calls = 0;
    const leader = mw(webReq(), async () => { calls++; throw cause; });
    const follower = mw(webReq(), async () => { calls++; return new Response("ok"); });
    await expect(leader).rejects.toBe(cause);
    expect(await (await follower).text()).toBe("ok");
    await expect(mw(webReq(), async () => new Response("unreachable"))).rejects.toBeInstanceOf(CircuitBreakerOpenError);
    expect(c.getMetrics().originErrors).toBe(1);
    expect(calls).toBe(2);
  });

  it("respects quoted and negative lifetimes, directive boundaries and shared lifetime precedence", async () => {
    for (const [directive, expected] of [
      ['max-age="0"', 2], ["max-age=-1", 2], ["max-age=00", 2], ["s-maxage=-1", 2],
      ["x-private=1, max-age=10", 1], ["s-maxage=10, max-age=0", 1],
    ] as const) {
      let origins = 0;
      const mw = createWebMiddleware({ ttl: 500 });
      const call = () => mw(webReq(), async () => new Response(String(++origins), {
        headers: { "cache-control": directive, expires: "Thu, 01 Jan 1970 00:00:00 GMT" },
      }));
      await call();
      await call();
      expect(origins).toBe(expected);
    }
  });

  it("skips malformed body lengths and never retries a single-use Express handler", async () => {
    const mw = createExpressMiddleware(new Coalescer({ retry: { attempts: 3, backoffMs: 0 } }));
    let calls = 0;
    const call = (value: string | string[]) => connect(
      mw, { headers: { "Content-Length": value } }, (_req, res) => res.json(++calls)
    ).done;
    expect(await Promise.all([call("1, 1"), call(["1", "1"]), call("bad")])).toEqual([1, 2, 3]);
    expect(mw.coalescer.getMetrics().originExecutions).toBe(0);
    const failed = connect(mw, {}, () => { calls++; throw new Error("once"); });
    await expect(failed.done).rejects.toThrow("once");
    expect(calls).toBe(4);
  });

  it("releases followers before a streaming leader ends", async () => {
    for (const stream of [
      (res: any) => res.flushHeaders(),
      (res: any) => { res.setHeader("Content-Type", "text/event-stream"); res.write("1"); },
      (res: any) => { res.setHeader("Content-Length", "20"); res.write("1"); },
      (res: any) => res.write("oversize"),
    ]) {
      const mw = createExpressMiddleware({ maxBodyBytes: 4 });
      const leader = connect(mw, {}, (_req, res) => stream(res));
      const follower = connect(mw, {}, (_req, res) => res.end("own"));
      await tick();
      expect(mw.coalescer.size).toBe(0);
      expect(await follower.done).toBe("own");
      leader.res.end("done");
    }
  });

  it("ignores a disconnected caller and re-coalesces surviving followers exactly once", async () => {
    const mw = createExpressMiddleware();
    let calls = 0;
    const call = () => connect(mw, {}, (_req, res) => { if (++calls > 1) res.end("ok"); });
    const first = call(), dropped = call(), a = call(), b = call();
    await tick();
    dropped.res.emit("close");
    first.res.emit("close");
    expect(await Promise.all([a.done, b.done])).toEqual(["ok", "ok"]);
    expect(calls).toBe(2);
    expect(dropped.res.listenerCount("close")).toBe(0);
    expect(a.res.listenerCount("close")).toBe(0);
  });

  it("lets the remaining queued caller take over when the selected client closes", async () => {
    const mw = createExpressMiddleware({ maxInflight: 1, overflow: "queue" });
    const gate = Promise.withResolvers<string>();
    const busy = mw.coalescer.dedupe("busy", () => gate.promise);
    let calls = 0;
    const call = (name: string) => connect(mw, {}, (_req, res) => { calls++; res.end(name); });
    const closed = call("closed"), live = call("live");
    expect(mw.coalescer.queueSize).toBe(2);
    closed.res.emit("close");
    expect(mw.coalescer.queueSize).toBe(1);
    gate.resolve("ok");
    await busy;
    expect(await live.done).toBe("live");
    expect(calls).toBe(1);
  });

  it("copies written bytes before the leader reuses its scratch buffer", async () => {
    const mw = createExpressMiddleware();
    const call = () => connect(mw, {}, (_req, res) => {
      const buf = Buffer.from("a");
      res.write(buf);
      buf[0] = 98;
      res.end(buf);
    });
    const first = call(), second = call();
    await first.done;
    expect(await second.done).toBe("ab");
  });

  it("snapshots fallback JSON once and passes uncopyable responses through even with no byte limit", async () => {
    const mw = createExpressMiddleware({ maxBodyBytes: Infinity });
    let serialized = 0;
    const body = { toJSON() { return { n: ++serialized }; } };
    const call = () => connect(mw, {}, (_req, res) => res.json(body));
    const leader = call(), follower = call();
    await leader.done;
    expect(await follower.done).toEqual({ n: 1 });
    expect(serialized).toBe(1);

    const circular = () => connect(mw, { url: "/cycle" }, (_req, res) => {
      const obj: Record<string, unknown> = {};
      obj.self = obj;
      res.json(obj);
    });
    const [first, other] = await Promise.all([circular().done, circular().done]);
    expect(first).not.toBe(other);
  });
});

describe("key material", () => {
  it("keeps body presence, path case, duplicate headers and gRPC delimiters distinct", () => {
    for (const key of [httpKey, canonicalHttpKey]) expect(key("POST", "/", "")).not.toBe(key("POST", "/"));
    expect(normalizeUrlQuery("http://EXAMPLE.test\\Admin")).toBe("http://example.test\\Admin");
    const auth = (h: Record<string, string>) => canonicalHttpKey("GET", "/", null, h, { includeHeaders: ["authorization"] });
    expect(auth({ Authorization: "a", authorization: "b" })).not.toBe(auth({ authorization: "b" }));
    expect(grpcKey("s", "m", null)).not.toBe(grpcKey("s", "m"));
    const withPayload = grpcKey("s", "m", null);
    expect(withPayload).not.toBe(grpcKey("s", withPayload.slice("grpc:s/".length)));
  });

  it("respects private built-in subclass state, symbols, aggregate errors and cross-realm values", () => {
    class TenantSet extends Set { #tenant = "opaque"; }
    const sym = Symbol("tenant");
    for (const [a, b] of [
      [new TenantSet(), new TenantSet()],
      [new (class extends Array {})(), []],
      [new AggregateError(["a"]), new AggregateError(["b"])],
      [runInNewContext("/a/g"), runInNewContext("/b/g")],
      [/a/g, Object.assign(/a/g, { lastIndex: 1 })],
    ]) expect(stableStringify(a)).not.toBe(stableStringify(b));
    for (const value of [[], new Set(), new Map(), new ArrayBuffer(1), new Date(), /x/, runInNewContext("new Date(0)")]) {
      const before = stableStringify(value);
      Object.assign(value, { [sym]: "tenant" });
      expect(stableStringify(value)).not.toBe(before);
    }
    const foreign = runInNewContext("new Map([[1, 2], [3, 4]])");
    const before = stableStringify(foreign);
    foreign.delete(1);
    foreign.set(1, 2);
    expect(stableStringify(foreign)).toBe(before);
  });

  it("bounds materialization before expanding a container or invoking an unbounded iterator", () => {
    class Many {
      *[Symbol.iterator]() { while (true) yield "value"; }
    }
    for (const value of [new Array(1_000_000), new Many(), new Uint8Array(4096), new Map([[1, 2], [3, 4]])]) {
      expect(() => stableStringify(value, 3)).toThrow(RangeError);
    }
    class Indexed extends Array {
      [Symbol.iterator](): never { throw new Error("must not use overridden iterator"); }
    }
    expect(() => stableStringify(new Indexed(2), 3)).not.toThrow();
  });

  it("hashes the exact binary view and handles SHA-256 block padding boundaries", () => {
    for (const length of [0, 55, 56, 63, 64, 257, 311, 312, 319, 320, 321, 65537]) {
      const text = "x".repeat(length);
      expect(strongHash(text)).toBe(createHash("sha256").update(text).digest("hex"));
      if (length <= 256) continue;
      const bytes = new Uint8Array(length + 9).fill(0xa5).subarray(3, 3 + length);
      bytes[0] = 0;
      bytes[length - 1] = 0xff;
      const digest = createHash("sha256").update(bytes).digest("hex");
      expect(stableStringify(bytes)).toBe(`Uint8Array(h:${digest}:${length})`);
    }
  });
});

describe("request identity after admission", () => {
  it("separates raw, distinct and non-enumerable header values", async () => {
    for (const view of ["rawHeaders", "headersDistinct", "headers"]) {
      const mw = createExpressMiddleware({ ttl: 1000 });
      const read = (id: string) => {
        const headers = view === "headers" ? Object.defineProperty({}, "x-tenant", { value: id }) : { "x-tenant": "a, b" };
        const lines = id === "a" ? ["a", "b"] : [id];
        return connect(mw, { headers, rawHeaders: lines.flatMap(v => ["x-tenant", v]), headersDistinct: { "x-tenant": lines } },
          (req, res) => res.end(view === "rawHeaders" ? req.rawHeaders[1] :
            view === "headersDistinct" ? req.headersDistinct["x-tenant"][0] : req.headers["x-tenant"])).done;
      };
      expect(await Promise.all([read("a"), read("a, b")])).toEqual(["a", "a, b"]);
      expect(await read("a, b")).toBe("a, b");
    }
  });

  it("keys session values and application symbols separately from ignored request props", async () => {
    class Identity {
      #顧客: string;
      region = "eu";
      constructor(id: string) { this.#顧客 = id; }
      get id() { return this.#顧客; }
    }
    const symbol = Symbol("kState");
    for (const props of [
      (id: string) => ({ session: new Map([["id", id]]) }),
      (id: string) => ({ session: new Identity(id) }),
      (id: string) => ({ session: id }),
      (id: string) => ({ session: { id } }),
      (id: string) => ({ principal: new Identity(id) }),
      (id: string) => ({ [symbol]: id }),
    ]) {
      const mw = createExpressMiddleware({ ttl: 1000, ignoreRequestProps: ["id"] });
      const read = (id: string) => connect(mw, props(id), (_, res) => res.end(id)).done;
      expect(await Promise.all([read("a"), read("b")])).toEqual(["a", "b"]);
    }
  });

  it("keeps errors from a failing Connect handler local to that request", async () => {
    for (const asyncError of [false, true]) {
      const mw = createExpressMiddleware();
      const read = (id: string) => connect(mw, { headers: { "x-tenant": id } }, (req) => {
        const error = Error(req.headers["x-tenant"]);
        if (asyncError) return Promise.reject(error);
        throw error;
      }).done.catch((e: Error) => e.message);
      expect(await Promise.all([read("a"), read("b")])).toEqual(["a", "b"]);
    }
  });

  it("avoids priming a learned variant after a predicate invalidates the source", async () => {
    const c = new Coalescer({ ttl: 5000, shouldCache() { c.invalidate(); return true; } });
    const web = createWebMiddleware(c, { headerMode: "listed" });
    await web(webReq(), async () => new Response("a", { headers: { Vary: "x-tenant" } }));
    expect(c.cacheSize).toBe(0);
  });

  it("bypasses shared storage when the Web leader changes tenant before dispatch", async () => {
    const web = createWebMiddleware({ ttl: 1000 });
    const read = (req: Request) => web(req, async () => new Response(req.headers.get("authorization"))).then(r => r.text());
    const req = webReq({ authorization: "a" });
    const first = read(req);
    req.headers.set("authorization", "b");
    expect(await first).toBe("b");
    expect(await read(webReq({ authorization: "a" }))).toBe("a");
  });

  it("distinguishes signed zero, missing fields, and sparse arrays in request identity", async () => {
    for (const pair of [[0, -0], [{}, { value: undefined }], [Array(1), [undefined]]]) {
      const values = new WeakMap<Request, unknown>();
      const web = createWebMiddleware({ identity: req => values.get(req) });
      const replies = pair.map((value, i) => {
        const req = webReq();
        values.set(req, value);
        return web(req, async () => new Response(String(i))).then(r => r.text());
      });
      expect(await Promise.all(replies)).toEqual(["0", "1"]);
    }
  });
});

it("does not cache an Express request under the identity it had before dispatch", async () => {
  const mw = createExpressMiddleware({ ttl: 1000 });
  const load = (headers: Record<string, string>) =>
    connect(mw, { headers }, (req, res) => res.end(req.headers.authorization)).done;
  const headers = { authorization: "a" };
  const first = load(headers);
  headers.authorization = "b";
  expect(await first).toBe("b");
  expect(await load({ authorization: "a" })).toBe("a");
});

it("rechecks a follower's attached or external identity before replay", async () => {
  const express = createExpressMiddleware();
  const session = { tenant: "a" };
  const get = (session: { tenant: string }) =>
    connect(express, { session }, (req, res) => res.end(req.session.tenant)).done;
  const first = get({ tenant: "a" });
  const next = get(session);
  session.tenant = "b";
  expect(await Promise.all([first, next])).toEqual(["a", "b"]);

  const tenants = new WeakMap<Request, string>();
  const web = createWebMiddleware({ identity: req => tenants.get(req) });
  const read = (req: Request) => {
    tenants.set(req, "a");
    return web(req, async () => new Response(tenants.get(req))).then(r => r.text());
  };
  const req = webReq();
  const both = Promise.all([read(webReq()), read(req)]);
  tenants.set(req, "b");
  expect(await both).toEqual(["a", "b"]);
});

describe("public server header policies", () => {
  const headers = [...IDENTITY_HEADERS, ...VARIANT_HEADERS, ...ROUTING_HEADERS];

  it("keeps the documented identity, variant and route defaults", () => {
    expect([...IDENTITY_HEADERS].sort()).toEqual(["authorization", "cookie", "proxy-authorization", "x-api-key"]);
    expect([...VARIANT_HEADERS].sort()).toEqual([
      "if-match", "if-modified-since", "if-none-match", "if-range", "if-unmodified-since", "range",
    ]);
    expect([...ROUTING_HEADERS].sort()).toEqual([
      ":authority", "forwarded", "host", "x-forwarded-host", "x-forwarded-port",
      "x-forwarded-prefix", "x-forwarded-proto", "x-original-url", "x-rewrite-url",
    ]);
  });

  it.each(headers)("isolates %s in listed mode while still sharing equivalent reads", async header => {
    const key = (value: string) => canonicalHttpKey("GET", "/items", null,
      { [header.toUpperCase()]: value }, { includeHeaders: headers });
    expect(key("scope-one")).toBe(canonicalHttpKey("GET", "/items", null,
      { [header]: "scope-one" }, { includeHeaders: headers }));
    expect(key("scope-one")).not.toBe(key("scope-two"));
    expect(key("scope-one")).not.toContain("scope-one");

    const opts = { ttl: 5000, headerMode: "listed" as const };
    const express = createExpressMiddleware(opts);
    let runs = 0;
    const load = (value: string) => connect(express, { headers: { [header]: value } },
      (req, res) => { runs++; res.end(req.headers[header]); }).done;
    expect(await Promise.all([load("one"), load("two"), load("one")])).toEqual(["one", "two", "one"]);
    expect(await load("two")).toBe("two");
    expect(runs).toBe(2);
    express.coalescer.invalidate();

    // Fetch Headers cannot represent HTTP/2 pseudo-headers.
    if (header === ":authority") return;
    const web = createWebMiddleware(opts);
    runs = 0;
    const read = async (value: string) => {
      const req = webReq({ [header]: value });
      return (await web(req, async () => { runs++; return new Response(req.headers.get(header)); })).text();
    };
    expect(await Promise.all([read("one"), read("two"), read("one")])).toEqual(["one", "two", "one"]);
    expect(await read("two")).toBe("two");
    expect(runs).toBe(2);
    web.coalescer.invalidate();
  });

  it("keeps a headerless Connect request separate from a later scoped variant", async () => {
    const mw = createExpressMiddleware({ ttl: 5000 });
    const route = vi.fn((req, res) => res.end(req.headers?.["x-scope"] ?? "default"));
    const read = (headers?: Record<string, string>) => connect(mw, { headers }, route).done;
    expect(await read()).toBe("default");
    expect(await read({ "x-scope": "north" })).toBe("north");
    expect(await read()).toBe("default");
    expect(route).toHaveBeenCalledTimes(2);
    mw.coalescer.invalidate();
  });

  it("learns a variant from a presence check even when a header value is empty", async () => {
    const mw = createExpressMiddleware({ ttl: 5000 });
    let runs = 0;
    const read = (headers: Record<string, string>) => connect(mw, { headers }, (req, res) => {
      runs++;
      res.end("x-preview" in req.headers ? "preview" : "public");
    }).done;
    for (let i = 0; i < 2; i++) {
      expect(await Promise.all([read({}), read({ "x-preview": "" })])).toEqual(["public", "preview"]);
    }
    expect(runs).toBe(2);
    mw.coalescer.invalidate();
  });
});

describe("Web handler timeout boundaries", () => {
  it.each([Infinity, 2 ** 31 + 10])("does not release followers early with a %s ms timeout", async handlerTimeoutMs => {
    vi.useFakeTimers();
    try {
      const web = createWebMiddleware({ handlerTimeoutMs });
      const gate = Promise.withResolvers<Response>();
      const fallback = vi.fn(async () => new Response("own"));
      const leader = web(webReq(), () => gate.promise);
      const follower = web(webReq(), fallback);
      await vi.advanceTimersByTimeAsync(2 ** 31 + 9);
      expect(fallback).not.toHaveBeenCalled();
      if (Number.isFinite(handlerTimeoutMs)) {
        await vi.advanceTimersByTimeAsync(1);
        expect(fallback).toHaveBeenCalledOnce();
      }
      gate.resolve(new Response("original"));
      expect(await (await leader).text()).toBe("original");
      expect(await (await follower).text()).toBe(Number.isFinite(handlerTimeoutMs) ? "own" : "original");
      expect(web.coalescer.size).toBe(0);
    } finally {
      vi.useRealTimers();
    }
  });
});
