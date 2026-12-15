import { afterEach, describe, expect, it, vi } from "vitest";
import { getEventListeners } from "node:events";
import {
  Coalescer, coalescedFetch, coalescedGraphQL, coalescedGrpc, dedupeGrpcCall, graphqlKey, httpKey,
} from "../src/index.js";

const url = "https://example.test/data";
afterEach(() => vi.unstubAllGlobals());

describe("Fetch request and response isolation", () => {
  it("forwards one-shot headers on bypass and supplies them to custom keys", async () => {
    function* fields(tenant: string) { yield ["x-tenant", tenant]; }
    const f = coalescedFetch({
      keyFn: (_, init) => new Headers(init?.headers).get("x-tenant") ?? "absent",
    }, async (_, init) => new Response(new Headers(init?.headers).get("x-tenant")));
    const read = async (tenant: string, init: RequestInit = {}) =>
      (await f(url, { ...init, headers: fields(tenant) as unknown as HeadersInit })).text();
    expect(await read("a", { cache: "no-store" })).toBe("a");
    expect(await read("b", { method: "POST" })).toBe("b");
    expect(await Promise.all([read("c"), read("d")])).toEqual(["c", "d"]);
  });

  it.each([
    ["set-cookie", "session=test"], ["cache-control", "private, max-age=30"],
    ["cache-control", "no-store"], ["vary", "*"], ["vary", "Accept, Traceparent"], ["vary", "X-Test"],
  ])("never shares or caches a response with %s: %s", async (name, value) => {
    let calls = 0;
    const f = coalescedFetch({ ttl: 1000, ignoreHeaders: ["x-test"] }, async () =>
      new Response(String(++calls), { headers: { [name]: value } }));
    const responses = await Promise.all([f(url), f(url), f(url)]);
    expect(await Promise.all(responses.map(r => r.text()))).toEqual(["1", "2", "3"]);
    expect(f.coalescer.cacheSize).toBe(0);
    expect(await (await f(url)).text()).toBe("4");
  });

  it("separates baggage and prototype names while sharing identical credentials", async () => {
    const base = vi.fn(async (_input: unknown, init?: RequestInit) => {
      const h = new Headers(init?.headers);
      return new Response(h.get("baggage") + "/" + h.get("__proto__"));
    });
    const f = coalescedFetch({ ttl: 1000 }, base);
    const load = async (tenant: string, route: string) =>
      (await f(url, { headers: [["baggage", tenant], ["__proto__", route]] })).text();
    expect(await Promise.all([load("a","x"), load("a","x"), load("b","x"), load("a","y")]))
      .toEqual(["a/x","a/x","b/x","a/y"]);
    expect(base).toHaveBeenCalledTimes(3);
  });

  it("uses the current base URL, redacts userinfo and leaves the global fetch receiver intact", async () => {
    let calls = 0;
    const keys: string[] = [];
    vi.stubGlobal("fetch", function (this: unknown) {
      expect(this).toBe(globalThis);
      return Promise.resolve(new Response(String(++calls)));
    });
    const f = coalescedFetch({ ttl: 500, onSettle: key => keys.push(key) });
    vi.stubGlobal("location", { href: url + "/a/" });
    expect(await (await f("./item")).text()).toBe("1");
    vi.stubGlobal("location", { href: url + "/b/" });
    expect(await (await f("./item")).text()).toBe("2");
    await f("https://synthetic:example@example.test/");
    await f(url, { method: "POST" });
    expect(keys.join()).not.toContain("synthetic");
  });

  it("pins headers before dispatch and honors referrer policy and explicit signal detachment", async () => {
    const c = new AbortController();
    const req = new Request(url, { referrer: url, referrerPolicy: "no-referrer", signal: c.signal });
    c.abort();
    const f = coalescedFetch({}, async (input, init) => {
      const sent = new Request(input, init);
      return new Response([sent.referrer, sent.referrerPolicy, sent.headers.get("authorization")].join("|"));
    });
    const headers = new Headers({ authorization: "a" });
    const response = f(req, { signal: null, headers });
    headers.set("authorization", "b");
    expect(await (await response).text()).toBe(url + "|no-referrer|a");
  });

  it("honors cache bypass on reads and writes even under a custom key", async () => {
    let calls = 0;
    const f = coalescedFetch({ keyFn: () => "same", ttl: 1000 }, async () => new Response(String(++calls)));
    const read = async (init?: RequestInit) => (await f(url, init)).text();
    expect(await read()).toBe("1");
    expect(await read({ cache: "no-store" })).toBe("2");
    expect(await read({ cache: "reload" })).toBe("3");
    expect(await read({ cache: "no-cache" })).toBe("4");
    expect(await read({ headers: { "Cache-Control": "no-store" } })).toBe("5");
    expect(await read()).toBe("1");
    expect(httpKey("POST", url, "")).not.toBe(httpKey("POST", url, null));
  });

  it("does not keep a reader for rejected or evicted cache entries", async () => {
    for (const options of [{ maxEntries: 0 }, { shouldCache: () => false }, { maxEntries: 1 }, {}]) {
      const cancel = vi.fn();
      const f = coalescedFetch({ ttl: 1000, ...options }, async (input) =>
        new Response(input === url ? new ReadableStream({ cancel }) : "ok"));
      const response = await f(url);
      void response.body!.cancel();
      if (options.maxEntries === 1) await f(url + "2");
      else if (!("shouldCache" in options || "maxEntries" in options)) f.coalescer.invalidate();
      await vi.waitFor(() => expect(cancel).toHaveBeenCalledOnce(), { timeout: 500, interval: 10 });
    }
  });

  it("keeps a healthy stale body if the refresh fails mid-stream", async () => {
    let calls = 0;
    const f = coalescedFetch({ swr: 5000 }, async () => {
      if (++calls === 1) return new Response("good");
      return new Response(new ReadableStream({ start(controller) { controller.error(new Error("broken")); } }));
    });
    expect(await (await f(url)).text()).toBe("good");
    expect(await (await f(url)).text()).toBe("good");
    await vi.waitFor(() => expect(f.coalescer.size).toBe(0));
    expect(calls).toBe(2);
    expect(await (await f(url)).text()).toBe("good");
  });

  it.each([
    ["cache-control", "private"], ["cache-control", "no-store"], ["vary", "*"], ["set-cookie", "id=test"],
  ])("retires stale public bytes after a successful refresh with %s %s", async (name, value) => {
    let calls = 0;
    const f = coalescedFetch({ swr: 5000 }, async () => {
      if (++calls === 1) return new Response("public");
      const headers = { [name]: value };
      return name === "set-cookie" ? new Response(null, { status: 204, headers })
        : new Response(String(calls), { headers });
    });
    const read = async () => (await f(url)).text();
    expect(await read()).toBe("public");
    expect(await read()).toBe("public");
    await vi.waitFor(() => expect(f.coalescer.size).toBe(0));
    expect(f.coalescer.cacheSize).toBe(0);
    expect(await Promise.all([read(), read()])).toEqual(name === "set-cookie" ? ["", ""] : ["3", "4"]);
    expect(calls).toBe(4);
  });

  it("does not start a stalled reader if the cache predicate invalidates the refresh", async () => {
    let calls = 0;
    const cancel = vi.fn();
    const f = coalescedFetch({
      swr: 5000,
      shouldCache(_, key) {
        if (calls === 2) f.coalescer.invalidate(key);
        return true;
      },
    }, async () => ++calls === 1 ? new Response("old") : new Response(new ReadableStream({ cancel })));
    expect(await (await f(url)).text()).toBe("old");
    expect(await (await f(url)).text()).toBe("old");
    await vi.waitFor(() => expect(cancel).toHaveBeenCalledOnce(), { interval: 10, timeout: 500 });
    expect(f.coalescer.size).toBe(0);
    expect(f.coalescer.cacheSize).toBe(0);
    expect(calls).toBe(2);
  });

  it("attaches abort handling only while the response is being consumed", async () => {
    const c = new AbortController();
    const f = coalescedFetch({}, async () => new Response("body"));
    const response = await f(url, { signal: c.signal });
    expect(getEventListeners(c.signal, "abort")).toHaveLength(0);
    expect(await response.text()).toBe("body");
    expect(getEventListeners(c.signal, "abort")).toHaveLength(0);
    const pending = await f(url, { signal: c.signal });
    c.abort();
    await expect(pending.text()).rejects.toMatchObject({ name: "AbortError" });
  });

  it("settles a final read if the caller aborts after the last chunk", async () => {
    const c = new AbortController();
    const f = coalescedFetch({ ttl: 5000 }, async () => new Response("body"));
    expect(await (await f(url)).text()).toBe("body");
    const reader = (await f(url, { signal: c.signal })).body!.getReader();
    expect((await reader.read()).done).toBe(false);
    c.abort();
    await expect(reader.read()).rejects.toMatchObject({ name: "AbortError" });
  }, 1000);
});

describe("GraphQL document and caller identity", () => {
  it("distinguishes variables with only a non-enumerable tenant field", async () => {
    const variables = (tenant: string) => Object.defineProperty({}, "tenant", { value: tenant });
    const query = "{ me }";
    expect(graphqlKey(query, variables("a"))).not.toBe(graphqlKey(query, variables("b")));
    const client = coalescedGraphQL({ async query(r: any) { return r.variables.tenant; } });
    const read = (tenant: string) => client.query({ query, variables: variables(tenant) });
    expect(await Promise.all([read("a"), read("b")])).toEqual(["a", "b"]);
  });

  it("keeps request extras even if toJSON hides them, and never adds a signal to a plain payload", async () => {
    const client = coalescedGraphQL({
      async query(req: any) { return [req.headers.tenant, "signal" in req]; }
    });
    const read = (tenant: string) => client.query({ query: "{ me }", headers: { tenant }, toJSON: () => ({}) });
    expect(await Promise.all([read("a"), read("b")])).toEqual([["a", false], ["b", false]]);
    expect(client.query).toBe(client.query);
  });

  it("preserves private fields and setters on the client and signed requests", async () => {
    class Payload {
      #tenant: string;
      query = "{ me }";
      signal = new AbortController().signal;
      constructor(tenant: string) { this.#tenant = tenant; }
      get tenant() { return this.#tenant; }
    }
    class Client {
      #prefix = "";
      set prefix(prefix: string) { this.#prefix = prefix; }
      async query(req: Payload) { return this.#prefix + req.tenant; }
    }
    const client = coalescedGraphQL(new Client());
    client.prefix = "v:";
    expect(await Promise.all(["a","b"].map(t => client.query(new Payload(t))))).toEqual(["v:a","v:b"]);
  });

  it("keys parsed ASTs by content and separates hidden variables from a user array", () => {
    const doc = { kind: "Document", definitions: [{ kind: "OperationDefinition", operation: "query" }] } as const;
    expect(graphqlKey(doc)).toBe(graphqlKey({ definitions: [{ operation: "query", kind: "OperationDefinition" }], kind: "Document" }));
    expect(graphqlKey(doc)).not.toBe(graphqlKey({ ...doc, definitions: [] }));
    const hidden = Symbol("tenant");
    const vars = Object.defineProperty({}, hidden, { value: "a" });
    expect(graphqlKey(doc, vars)).not.toBe(graphqlKey(doc, [{}, { [hidden]: "a" }]));
    const withJSON = Object.defineProperty({}, "toJSON", { value: () => ({ id: 1 }) });
    expect(graphqlKey(doc, withJSON)).not.toBe(graphqlKey(doc));
  });

  it("bypasses braceless SDL writes and avoids caching errors or forced network reads", async () => {
    const query = vi.fn(async (req: any) => req.fail ? { errors: [{}] } : { data: 1 });
    const client = coalescedGraphQL({ query }, { ttl: 5000 });
    for (const operation of ["mutation", "subscription"]) {
      const req = { query: "scalar Custom\n" + operation + " { update }" };
      await Promise.all([client.query(req), client.query(req)]);
    }
    expect(query).toHaveBeenCalledTimes(4);
    for (const extras of [{ fail: true }, { fetchPolicy: "network-only" }, { fetchPolicy: "no-cache" }, {}]) {
      await client.query({ query: "{ me }", ...extras });
      await client.query({ query: "{ me }", ...extras });
    }
    expect(query).toHaveBeenCalledTimes(11);
  });
});

describe("unary gRPC call boundaries", () => {
  it("does not lose null or misinterpret a signal field in metadata", async () => {
    const read = vi.fn(async (...args: unknown[]) => args.length);
    const c = coalescedGrpc("svc", { read });
    await Promise.all([c.read(1), c.read(1,null), c.read(1,null,{}), c.read(1,undefined,{}),
      c.read(1,{ signal: "BUY" }), c.read(1,{ signal: null })]);
    expect(read).toHaveBeenCalledTimes(6);
    expect(c.read).toBe(c.read);
    expect(await c.read()).toBe(0);
  });

  it("prioritizes exclusions, callbacks, deadlines and streaming flags over methods", async () => {
    const fn = vi.fn(async (..._args: unknown[]) => 1);
    const stream = Object.assign(vi.fn(() => 1), { responseStream: true });
    const c = coalescedGrpc("svc", { read: fn, write: fn, stream }, { methods: ["read","write","stream"], exclude: ["write"] });
    const cb = vi.fn();
    for (let i = 0; i < 2; i++) {
      void c.write(1);
      void c.read(cb);
      void c.read(1, { onHeader: cb });
      void c.read(1, { timeoutMs: 10 });
      expect(c.stream()).toBe(1);
    }
    expect(fn).toHaveBeenCalledTimes(8);
  });

  it("preserves Map slots and substitutes the group signal even before trailing undefined", async () => {
    class Opts extends Map<string, string> { signal = new AbortController().signal; }
    const opts = new Opts([["tenant", "red"]]);
    const client = coalescedGrpc("s", {
      async get(_req: number, metadata: Opts, _extra?: unknown) {
        expect(metadata.signal).not.toBe(opts.signal);
        expect(Object.getOwnPropertyDescriptor(metadata, "signal")!.value).toBe(metadata.signal);
        return metadata.get("tenant");
      }
    });
    expect(await client.get(1, opts, undefined)).toBe("red");
    expect(await client.get(1, opts)).toBe("red");
  });

  it("preserves custom setters and passes frozen private options through intact", async () => {
    class Opts {
      #name = "tenant";
      signal = new AbortController().signal;
      get name() { return this.#name; }
    }
    class Client {
      #prefix = "";
      set prefix(x: string) { this.#prefix = x; }
      async get(_req: number, opts: Opts) { return this.#prefix + opts.name; }
    }
    const client = coalescedGrpc("svc", new Client());
    client.prefix = "v:";
    const opts = new Opts();
    Object.freeze(opts);
    expect(await client.get(1, opts)).toBe("v:tenant");
  });

  it("includes metadata and options when coalescing standalone calls", async () => {
    const c = new Coalescer();
    let calls = 0;
    const read = (tenant: string, locale: string) =>
      dedupeGrpcCall(c, "s", "read", {}, async () => { calls++; return tenant + locale; },
        { metadata: { tenant }, callOptions: { locale } });
    expect(await Promise.all([read("a","en"), read("a","en"), read("b","en"), read("a","fr")]))
      .toEqual(["aen","aen","ben","afr"]);
    expect(calls).toBe(3);
  });
});

describe("dispatch after a deferred start", () => {
  it("dispatches the same inherited RequestInit fields used by the key", async () => {
    const base = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const sent = new Request(input, init);
      return new Response(sent.method + ":" + sent.credentials);
    });
    const f = coalescedFetch({}, base);
    const req = new Request(url, { method: "POST" });
    const options = Object.create({ method: "GET", credentials: "omit" });
    const [a,b] = await Promise.all([f(req, options), f(url, { credentials: "omit" })]);
    expect(await a.text()).toBe("GET:omit");
    expect(await b.text()).toBe("GET:omit");
    expect(base).toHaveBeenCalledOnce();
  });

  it("cancels idle branches when callers abort without reading again", async () => {
    const cancelled = vi.fn();
    const a = new AbortController();
    const b = new AbortController();
    const f = coalescedFetch({}, async () => new Response(new ReadableStream({
      start(c) { c.enqueue(new Uint8Array([1])); },
      cancel: cancelled,
    })));
    const [first,second] = await Promise.all([f(url, { signal: a.signal }), f(url, { signal: b.signal })]);
    a.abort();
    const reader = second.body!.getReader();
    expect((await reader.read()).value).toEqual(new Uint8Array([1]));
    b.abort();
    await vi.waitFor(() => expect(cancelled).toHaveBeenCalledOnce(), { interval: 10, timeout: 300 });
    await expect(first.text()).rejects.toMatchObject({ name: "AbortError" });
    expect(getEventListeners(a.signal, "abort")).toHaveLength(0);
    expect(getEventListeners(b.signal, "abort")).toHaveLength(0);
  });

  it("retains an eligible refresh that finishes after the old value expires", async () => {
    vi.useFakeTimers();
    try {
      const refresh = Promise.withResolvers<Response>();
      let calls = 0;
      const f = coalescedFetch({ ttl: 10, swr: 10 }, async () => ++calls === 1 ? new Response("old") : refresh.promise);
      expect(await (await f(url)).text()).toBe("old");
      await vi.advanceTimersByTimeAsync(11);
      expect(await (await f(url)).text()).toBe("old");
      await vi.advanceTimersByTimeAsync(10);
      refresh.resolve(new Response("new"));
      await vi.advanceTimersByTimeAsync(1);
      expect(f.coalescer.cacheSize).toBe(1);
      expect(await (await f(url)).text()).toBe("new");
      expect(calls).toBe(2);
    } finally {
      vi.useRealTimers();
    }
  });

  it("preserves nested and hidden caller identity even when JSON serialization redacts it", async () => {
    const tenant = Symbol("tenant");
    const redacted = () => ({});
    const headers = (value: string) => ({ tenant: value, toJSON: redacted });
    const metadata = (value: string) => Object.defineProperty({}, tenant, { value });
    const gql = coalescedGraphQL({ async query(r: any) { return r.headers.tenant; } });
    const rpc = coalescedGrpc("svc", { async get(_arg: number, meta: any) { return meta[tenant]; } });
    const read = (t: string) => gql.query({ query: "{me}", headers: headers(t) });
    expect(await Promise.all([read("a"), read("b")])).toEqual(["a", "b"]);
    expect(await Promise.all([rpc.get(1, metadata("a")), rpc.get(1, metadata("b"))])).toEqual(["a", "b"]);
  });

  it("isolates hidden tenant fields carried on built-in containers", async () => {
    const gql = coalescedGraphQL({ async query(r: any) { return r.headers.tenant; } });
    const rpc = coalescedGrpc("svc", { async get(_arg: number, meta: any) { return meta.tenant; } });
    for (const make of [() => new Map(), () => new Set(), () => new Date(0), () => [],
      () => new ArrayBuffer(1), () => new Uint8Array(1), () => new Uint8Array(65537)]) {
      const meta = (value: string) => Object.defineProperty(make(), "tenant", { value });
      const read = (tenant: string) => gql.query({ query: "{me}", headers: meta(tenant) });
      expect(await Promise.all([read("a"), read("b")])).toEqual(["a", "b"]);
      expect(await Promise.all([rpc.get(1, meta("a")), rpc.get(1, meta("b"))])).toEqual(["a", "b"]);
    }
  });

  it("never sends a changed tenant under the previous tenant's key", async () => {
    const headers = { tenant: "a" };
    const gql = coalescedGraphQL({ async query(r: any) { return r.headers.tenant; } }, { ttl: 1000 });
    const rpc = coalescedGrpc("svc", { async get(_arg: number, meta: any) { return meta.tenant; } }, { ttl: 1000 });
    const origin = vi.fn(async () => headers.tenant);
    const coalescer = new Coalescer({ ttl: 1000 });
    const standalone = () => dedupeGrpcCall(coalescer, "svc", "get", 1, origin, { metadata: headers });
    const reads = [gql.query({ query: "{me}", headers }), rpc.get(1, headers), standalone()];
    headers.tenant = "b";
    await Promise.all(reads.map(read => expect(read).rejects.toThrow(/changed/i)));
    expect(origin).not.toHaveBeenCalled();
    headers.tenant = "a";
    expect(await gql.query({ query: "{me}", headers })).toBe("a");
    expect(await rpc.get(1, headers)).toBe("a");
    expect(await standalone()).toBe("a");
    expect(origin).toHaveBeenCalledOnce();
  });
});

describe("wrapper dispatch identity", () => {
  it("keys public authorization even on instances with private fields", async () => {
    class Options {
      #region = "eu";
      signal = new AbortController().signal;
      authorization = "a";
      get region() { return this.#region; }
    }
    const read = vi.fn(async (_: number, opts: Options) => opts.region + opts.authorization);
    const client = coalescedGrpc("s", { read }, { ttl: 1000 });
    const opts = new Options();
    expect(await client.read(1, opts)).toBe("eua");
    opts.authorization = "b";
    expect(await client.read(1, opts)).toBe("eub");
    expect(read).toHaveBeenCalledTimes(2);
  });

  it("forwards the group signal through a custom options getter", async () => {
    class Options {
      constructor(public signal: AbortSignal) {}
      get transportSignal() { return this.signal; }
    }
    const entered = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
    const read = vi.fn(async (_: number, opts: Options) => {
      entered.resolve();
      await release.promise;
      return opts.transportSignal.aborted;
    });
    const client = coalescedGrpc("s", { read });
    const first = new AbortController();
    const a = client.read(1, new Options(first.signal));
    const b = client.read(1, new Options(new AbortController().signal));
    await entered.promise;
    first.abort();
    release.resolve();
    await expect(a).rejects.toMatchObject({ name: "AbortError" });
    expect(await b).toBe(false);
    expect(read).toHaveBeenCalledOnce();
  });

  it("separates options that differ in what spreading them forwards", async () => {
    const make = (enumerable: boolean) => Object.defineProperty(
      { query: "{ me }", signal: new AbortController().signal }, "headers", { enumerable, value: "auth" });
    const query = async (req: any) => ({ ...req }).headers ?? "anonymous";
    const gql = coalescedGraphQL({ query });
    const rpc = coalescedGrpc("s", { read: (_: number, opts: any) => query(opts) });
    const read = (visible: boolean) => Promise.all([gql.query(make(visible)), rpc.read(1, make(visible))]);
    expect(await Promise.all([read(true), read(false)])).toEqual([["auth", "auth"], ["anonymous", "anonymous"]]);
  });

  it("keeps case-sensitive HTTP extension verbs separate", async () => {
    const f = coalescedFetch({ methods: ["PROPFIND"] }, async (input, init) => new Response(new Request(input, init).method));
    const send = async (method: string) => (await f(url, { method })).text();
    expect(await Promise.all([send("PROPFIND"), send("propfind")])).toEqual(["PROPFIND", "propfind"]);
  });
});

it("keeps an active Fetch refresh when the previous body fails", async () => {
  const streams: ReadableStreamDefaultController<Uint8Array>[] = [];
  const f = coalescedFetch({ swr: 5000 }, async () =>
    new Response(new ReadableStream<Uint8Array>({ start(c) { streams.push(c); } })));
  const old = (await f(url)).text().catch(() => "failed");
  const stale = (await f(url)).text().catch(() => "failed");
  await vi.waitFor(() => expect(streams.length).toBe(2));
  streams[0].error(Error("old"));
  expect(await Promise.all([old, stale])).toEqual(["failed", "failed"]);
  streams[1].enqueue(new TextEncoder().encode("new"));
  streams[1].close();
  await vi.waitFor(() => expect(f.coalescer.size).toBe(0));
  expect(f.coalescer.cacheSize).toBe(1);
  expect(await (await f(url)).text()).toBe("new");
  f.coalescer.invalidate();
});

it("coalesces a query whose fragment type is named mutation", async () => {
  const query = vi.fn(async (_req: unknown) => 1);
  const client = coalescedGraphQL({ query });
  const req = { query: "fragment Fields on mutation {id} query Get { item { ...Fields } }" };
  await Promise.all([client.query(req), client.query(req)]);
  expect(query).toHaveBeenCalledOnce();
});

it("shares signal-only options when a method contains a literal hash sign", async () => {
  class SignalOnly {
    constructor(public signal: AbortSignal) {}
    label() { return "#trace"; }
  }
  const read = vi.fn(async (_id: number, options: SignalOnly) => options.label());
  const client = coalescedGrpc("s", { read });
  const call = () => client.read(1, new SignalOnly(new AbortController().signal));
  expect(await Promise.all([call(), call()])).toEqual(["#trace", "#trace"]);
  expect(read).toHaveBeenCalledOnce();
});

describe("adapter boundaries during request sharing", () => {
  it("forces explicitly included tracing and tenant headers into Fetch keys even when ignored", async () => {
    const upstream = vi.fn(async (_input: RequestInfo | URL, init?: RequestInit) => {
      const headers = new Headers(init?.headers);
      return new Response(headers.get("x-tenant") + "/" + headers.get("x-request-id"), {
        headers: { vary: "X-Tenant, X-Request-ID" },
      });
    });
    const f = coalescedFetch({
      ttl: 5000, ignoreHeaders: ["x-tenant"], includeHeaders: ["X-TENANT", "X-Request-ID"],
    }, upstream);
    const read = async (tenant: string, id: string) =>
      (await f(url, { headers: { "x-tenant": tenant, "x-request-id": id } })).text();
    expect(await Promise.all([read("north", "1"), read("north", "1"), read("north", "2"), read("south", "1")]))
      .toEqual(["north/1", "north/1", "north/2", "south/1"]);
    expect(await read("north", "1")).toBe("north/1");
    expect(upstream).toHaveBeenCalledTimes(3);
    f.coalescer.invalidate();
  });

  it("counts streamed bytes against the Fetch cache bound without truncating either caller", async () => {
    const upstream = vi.fn(async () => new Response(new ReadableStream({
      start(controller) {
        controller.enqueue(new TextEncoder().encode("春"));
        controller.enqueue(new TextEncoder().encode("é"));
        controller.close();
      },
    })));
    const f = coalescedFetch({ ttl: 5000, maxCachedBodyBytes: 4 }, upstream);
    const read = async () => (await f(url)).text();
    expect(await Promise.all([read(), read()])).toEqual(["春é", "春é"]);
    await vi.waitFor(() => expect(f.coalescer.cacheSize).toBe(0));
    expect(upstream).toHaveBeenCalledOnce();
    expect(await read()).toBe("春é");
    expect(upstream).toHaveBeenCalledTimes(2);
    f.coalescer.invalidate();
  });

  it("returns a successful Fetch result when a throwing cache rule vetoes storage", async () => {
    const shouldCache = vi.fn(() => { throw Error("unavailable policy"); });
    const upstream = vi.fn(async () => new Response("ok"));
    const f = coalescedFetch({ ttl: 5000, shouldCache }, upstream);
    const read = async () => (await f(url)).text();
    expect(await Promise.all([read(), read()])).toEqual(["ok", "ok"]);
    expect(shouldCache).toHaveBeenCalled();
    expect(f.coalescer.cacheSize).toBe(0);
    expect(await read()).toBe("ok");
    expect(upstream).toHaveBeenCalledTimes(2);
  });

  it("passes stable location-free parsed documents to a custom GraphQL key", async () => {
    const document = (field: string, start: number) => ({
      kind: "Document" as const, loc: { start },
      definitions: [{
        kind: "OperationDefinition", operation: "query",
        selectionSet: { kind: "SelectionSet", selections: [{ kind: "Field", name: { kind: "Name", value: field } }] },
      }],
    });
    const query = vi.fn(async (req: { query: ReturnType<typeof document> }) =>
      req.query.definitions[0].selectionSet.selections[0].name.value);
    const keyFn = vi.fn((text: string) => text);
    const client = coalescedGraphQL({ query }, { keyFn });
    const read = (field: string, start: number) => client.query({ query: document(field, start) });
    expect(await Promise.all([read("stock", 0), read("stock", 10), read("price", 0)]))
      .toEqual(["stock", "stock", "price"]);
    expect(query).toHaveBeenCalledTimes(2);
    const keys = new Set(keyFn.mock.calls.map(([text]) => text));
    expect(keys.size).toBe(2);
    for (const key of keys) expect(key).toMatch(/^ast:/);
  });

  it("keys opted-in POST strings by body and credentials and bypasses binary or consumed input", async () => {
    const upstream = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const req = new Request(input, init);
      return new Response(req.headers.get("authorization") + ":" + await req.text());
    });
    const f = coalescedFetch({ methods: ["POST"], ttl: 5000 }, upstream);
    const send = async (body: BodyInit, authorization = "north") =>
      (await f(url, { method: "POST", headers: { authorization }, body })).text();
    expect(await Promise.all([send("one"), send("one"), send("two"), send("one", "south")]))
      .toEqual(["north:one", "north:one", "north:two", "south:one"]);
    expect(await send("one")).toBe("north:one");
    expect(upstream).toHaveBeenCalledTimes(3);
    expect(await Promise.all([send(Uint8Array.of(65)), send(Uint8Array.of(66))])).toEqual(["north:A", "north:B"]);
    const consumed = new Request(url, { method: "POST", body: "one", headers: { authorization: "north" } });
    await consumed.text();
    await expect(f(consumed)).rejects.toThrow(TypeError);
    expect(upstream).toHaveBeenCalledTimes(6);
    f.coalescer.invalidate();
  });

  it("bypasses sharing and TTL for identical binary POSTs, including the same buffer", async () => {
    const gate = Promise.withResolvers<void>();
    let calls = 0;
    const f = coalescedFetch({ methods: ["POST"], ttl: 5000 }, async (input, init) => {
      const sequence = ++calls;
      const body = await new Request(input, init).text();
      await gate.promise;
      return new Response(sequence + ":" + body);
    });
    const send = async (body: Uint8Array<ArrayBuffer>) =>
      (await f(url, { method: "POST", body })).text();
    const bytes = Uint8Array.of(65, 66);
    const burst = Promise.all([send(bytes), send(bytes), send(bytes.slice())]);
    gate.resolve();
    expect(await burst).toEqual(["1:AB", "2:AB", "3:AB"]);
    expect(await send(bytes)).toBe("4:AB");
    expect(calls).toBe(4);
    expect(f.coalescer.getMetrics()).toMatchObject({ totalRequests: 0, activeCacheEntries: 0 });
  });

  it("keeps operation names and tenant context distinct with a custom GraphQL document key", async () => {
    const text = "query A { viewer } query B { viewer }";
    const query = vi.fn(async (req: { query: string; operationName: string; context: { tenant: string } }) =>
      req.operationName + "/" + req.context.tenant);
    const client = coalescedGraphQL({ query }, {
      keyFn: (source, _variables, name) => source + "/" + name, ttl: 5000,
    });
    const read = (operationName: string, tenant: string) => client.query({ query: text, operationName, context: { tenant } });
    expect(await Promise.all([read("A", "one"), read("B", "one"), read("A", "two"), read("A", "one")]))
      .toEqual(["A/one", "B/one", "A/two", "A/one"]);
    expect(await read("B", "one")).toBe("B/one");
    expect(query).toHaveBeenCalledTimes(3);
  });

  it("does not retry a GraphQL read after the request becomes a mutation", async () => {
    const req = { query: "query { items }" };
    const query = vi.fn(async (_input: typeof req) => { throw Error("reconnect"); });
    const client = coalescedGraphQL({ query }, {
      retry: { attempts: 2, backoffMs: 0, onRetry: () => { req.query = "mutation { edit }"; } },
    });
    await expect(client.query(req)).rejects.toThrow(/changed before dispatch/);
    expect(query).toHaveBeenCalledOnce();
  });
});
