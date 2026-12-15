import { describe, it, expect, vi } from "vitest";
import { coalescedGraphQL, graphqlKey, type GraphQLRequest } from "../src/graphql-wrapper.js";
import { coalescedFetch } from "../src/fetch-wrapper.js";
import { Batcher } from "../src/batcher.js";
import { coalescedGrpc } from "../src/grpc-wrapper.js";
import { executeWithRetry } from "../src/retry.js";
import { StreamFlight } from "../src/stream-multiplexer.js";

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

// ─── 1. src/graphql-wrapper.ts (#6, #16) ──────────────────────────────

describe("graphql-wrapper regressions (#6, #16)", () => {
  it("coalesces queries whose selection sets or arguments contain mutation/subscription tokens", async () => {
    let calls = 0;
    const client = coalescedGraphQL({
      query: async (_req: GraphQLRequest) => {
        calls++;
        await sleep(10);
        return { ok: true };
      },
    });

    const runTwice = async (query: string) => {
      calls = 0;
      await Promise.all([client.query({ query }), client.query({ query })]);
      return calls;
    };

    // Field names inside selection sets at depth > 0
    expect(await runTwice("{ subscription { id } }")).toBe(1);
    expect(await runTwice("query { mutation }")).toBe(1);
    expect(await runTwice("query { user { id } subscription { id } mutation { state } }")).toBe(1);

    // Variable names / arguments inside () and {}
    expect(
      await runTwice("query GetSub($subscription: ID!, $mutation: Input = { mutation: 1 }) { subscription(id: $subscription) { id } }")
    ).toBe(1);

    // Braces/parens inside strings, block strings, and comments must not corrupt depth
    expect(await runTwice('{ field(arg: "}") mutation }')).toBe(1);
    expect(await runTwice('{ field(arg: """ } """) subscription }')).toBe(1);
    expect(await runTwice("{\n  # }\n  mutation\n  subscription { id }\n}")).toBe(1);

    // Query/fragment named `subscription` or `mutation`
    expect(await runTwice("query subscription { id }")).toBe(1);
    expect(await runTwice("fragment subscription on User { id } query { user { ...subscription } }")).toBe(1);

    // Unbalanced closing brace before anonymous query still coalesces selection set
    expect(await runTwice("} { subscription { id } }")).toBe(1);
  });

  it("still refuses to coalesce true top-level mutations and subscriptions", async () => {
    let calls = 0;
    const client = coalescedGraphQL({
      query: async (_req: GraphQLRequest) => {
        calls++;
        await sleep(10);
        return { ok: true };
      },
    });

    const runTwice = async (query: string) => {
      calls = 0;
      await Promise.all([client.query({ query }), client.query({ query })]);
      return calls;
    };

    expect(await runTwice("mutation { pay }")).toBe(2);
    expect(await runTwice("scalar on\nmutation { pay }")).toBe(2);
    expect(await runTwice("scalar Item @on\nsubscription { ticks }")).toBe(2);
    expect(await runTwice("subscription { ticks }")).toBe(2);
    expect(await runTwice("query A { a } mutation B { pay }")).toBe(2);
    expect(await runTwice("query A{a},subscription B{ticks}")).toBe(2);
    expect(await runTwice("fragment F on User { id } mutation Pay { pay }")).toBe(2);

    // Unclosed braces/parens inside description strings, block strings, or comments
    // must not hide a following top-level mutation or subscription
    expect(await runTwice('"desc { (" mutation { pay }')).toBe(2);
    expect(await runTwice('"""block { ( """ subscription { ticks }')).toBe(2);
    expect(await runTwice("# comment { (\nmutation { pay }")).toBe(2);
    expect(await runTwice("query { a } # {\nmutation { pay }")).toBe(2);
    expect(await runTwice("} mutation { pay }")).toBe(2);
  });

  it("preserves Map and Symbol-keyed variables in graphqlKey and request forwarding", async () => {
    const symA = Symbol("auth");
    const symB = Symbol("other");

    // Map variables
    const kMap1 = graphqlKey("{ user }", new Map([["id", 1]]));
    const kMap2 = graphqlKey("{ user }", new Map([["id", 2]]));
    const kMap1Reordered = graphqlKey("{ user }", new Map([["b", 2], ["a", 1]]));
    const kMap1Ordered = graphqlKey("{ user }", new Map([["a", 1], ["b", 2]]));
    const kEmpty = graphqlKey("{ user }", {});
    expect(kMap1).not.toBe(kMap2);
    expect(kMap1).not.toBe(kEmpty);
    expect(kMap1Reordered).toBe(kMap1Ordered);

    // Enumerable Symbol-keyed variables
    expect(graphqlKey("{ user }", { [symA]: "alice" })).not.toBe(graphqlKey("{ user }", { [symA]: "bob" }));
    expect(graphqlKey("{ user }", { [symA]: "alice" })).not.toBe(graphqlKey("{ user }", { [symB]: "alice" }));
    expect(graphqlKey("{ user }", { [symA]: "alice" })).toBe(graphqlKey("{ user }", { [symA]: "alice" }));
    expect(graphqlKey("{ user }", { [symA]: "alice" })).not.toBe(kEmpty);

    // Non-enumerable Symbol-keyed variables
    const hidden1 = Object.defineProperty({}, symA, { value: "alice", enumerable: false });
    const hidden2 = Object.defineProperty({}, symA, { value: "bob", enumerable: false });
    const hidden1Copy = Object.defineProperty({}, symA, { value: "alice", enumerable: false });
    expect(graphqlKey("{ user }", hidden1)).not.toBe(graphqlKey("{ user }", hidden2));
    expect(graphqlKey("{ user }", hidden1)).toBe(graphqlKey("{ user }", hidden1Copy));

    // Forwarding Map and Symbol-keyed variables through coalescedGraphQL
    const received: unknown[] = [];
    const client = coalescedGraphQL({
      query: async (req: GraphQLRequest) => {
        received.push(req.variables);
        await sleep(10);
        return req.variables instanceof Map
          ? `map:${req.variables.get("id")}`
          : `sym:${(req.variables as Record<symbol, unknown>)?.[symA]}`;
      },
    });

    const m1 = new Map([["id", "u1"]]);
    const m1Dup = new Map([["id", "u1"]]);
    const m2 = new Map([["id", "u2"]]);
    const [r1, r1Dup, r2] = await Promise.all([
      client.query({ query: "{ u }", variables: m1 as unknown as Record<string, unknown> }),
      client.query({ query: "{ u }", variables: m1Dup as unknown as Record<string, unknown> }),
      client.query({ query: "{ u }", variables: m2 as unknown as Record<string, unknown> }),
    ]);
    expect([r1, r1Dup, r2]).toEqual(["map:u1", "map:u1", "map:u2"]);
    expect(received.length).toBe(2);
    expect(received[0]).toBe(m1);
    expect(received[1]).toBe(m2);
  });

  it("preserves Symbol own properties on req extras in keying and forwarding", async () => {
    const authSym = Symbol("tenant");
    const hiddenSym = Symbol("hiddenTenant");
    let calls = 0;

    const client = coalescedGraphQL({
      query: async (req: GraphQLRequest) => {
        calls++;
        await sleep(10);
        const bag = req as Record<symbol, unknown>;
        return `${String(bag[authSym] ?? "-")}|${String(bag[hiddenSym] ?? "-")}`;
      },
    });

    // Enumerable Symbol extras
    const [a1, a2, b] = await Promise.all([
      client.query({ query: "{ me }", [authSym]: "alice" }),
      client.query({ query: "{ me }", [authSym]: "alice" }),
      client.query({ query: "{ me }", [authSym]: "bob" }),
    ]);
    expect([a1, a2, b]).toEqual(["alice|-", "alice|-", "bob|-"]);
    expect(calls).toBe(2);

    // Non-enumerable Symbol extras must split keys AND survive forwarding
    calls = 0;
    const makeHiddenReq = (tenant: string): GraphQLRequest => {
      const req: GraphQLRequest = { query: "{ me }" };
      Object.defineProperty(req, hiddenSym, { value: tenant, enumerable: false });
      return req;
    };
    const [h1, h1Dup, h2] = await Promise.all([
      client.query(makeHiddenReq("t1")),
      client.query(makeHiddenReq("t1")),
      client.query(makeHiddenReq("t2")),
    ]);
    expect([h1, h1Dup, h2]).toEqual(["-|t1", "-|t1", "-|t2"]);
    expect(calls).toBe(2);
  });

  it("binds non-wrapped methods to target and respects non-configurable Proxy invariants", async () => {
    const symMethod = Symbol("inspect");

    class PrivateGqlClient {
      #secret = "gql-secret";
      async query(req: GraphQLRequest) {
        return `${this.#secret}:${req.query}`;
      }
      getSecret() {
        return this.#secret;
      }
      get secretProp() {
        return this.#secret;
      }
      [symMethod]() {
        return `sym:${this.#secret}`;
      }
    }

    const raw = new PrivateGqlClient();
    const wrapped = coalescedGraphQL(raw);

    expect(await wrapped.query({ query: "{ ping }" })).toBe("gql-secret:{ ping }");
    expect(wrapped.getSecret()).toBe("gql-secret");
    expect(wrapped.secretProp).toBe("gql-secret");
    expect(wrapped[symMethod]()).toBe("sym:gql-secret");
    expect(wrapped.constructor).toBe(PrivateGqlClient);

    // Destructured non-wrapped method stays bound to target
    const { getSecret } = wrapped;
    expect(getSecret()).toBe("gql-secret");

    // Frozen client with non-configurable, non-writable own methods must not throw Proxy TypeError
    const frozenRaw = Object.freeze({
      query: async (_req: GraphQLRequest) => "frozen-query",
      clearStore: () => "cleared",
    });
    const frozenWrapped = coalescedGraphQL(frozenRaw);
    expect(await frozenWrapped.query({ query: "{ a }" })).toBe("frozen-query");
    expect(frozenWrapped.clearStore()).toBe("cleared");
  });
});

// ─── 2. src/fetch-wrapper.ts (#10) ────────────────────────────────────

describe("fetch-wrapper regressions (#10)", () => {
  it("guards watchCachedBody drop() so an older superseded response cannot evict a newer cached response", async () => {
    let failFirst!: (err: Error) => void;
    let calls = 0;

    const f = coalescedFetch({ ttl: 5000 }, (async () => {
      calls++;
      if (calls === 1) {
        const slowStream = new ReadableStream<Uint8Array>({
          start(controller) {
            controller.enqueue(new TextEncoder().encode("old-chunk"));
            failFirst = (err) => controller.error(err);
          },
        });
        return new Response(slowStream, { status: 200 });
      }
      return new Response("fresh-body", { status: 200 });
    }) as typeof fetch);

    // Fetch #1: cached, body still streaming
    const r1 = await f("https://example.com/item");
    expect(calls).toBe(1);
    // Avoid unhandled rejection when we abort r1's branch later
    r1.text().catch(() => {});

    // Replace cache entry with Fetch #2 before Fetch #1's stream fails
    f.coalescer.invalidate();
    const r2 = await f("https://example.com/item");
    expect(await r2.text()).toBe("fresh-body");
    expect(calls).toBe(2);

    // Now Fetch #1's old stream fails — must NOT evict Fetch #2
    failFirst(new Error("old stream died"));
    await sleep(30);

    const r3 = await f("https://example.com/item");
    expect(await r3.text()).toBe("fresh-body");
    expect(calls).toBe(2); // Still served from cache!
  });

  it("old superseded response exceeding maxCachedBodyBytes or failing while new flight is in-flight cannot evict/poison new entry", async () => {
    let pushOversized!: () => void;
    let calls = 0;

    const f = coalescedFetch({ ttl: 5000, maxCachedBodyBytes: 8 }, (async () => {
      calls++;
      if (calls === 1) {
        const stream = new ReadableStream<Uint8Array>({
          start(controller) {
            controller.enqueue(new TextEncoder().encode("1234"));
            pushOversized = () => {
              controller.enqueue(new TextEncoder().encode("567890123456"));
              controller.close();
            };
          },
        });
        return new Response(stream, { status: 200 });
      }
      await sleep(25);
      return new Response("ok", { status: 200 });
    }) as typeof fetch);

    const r1 = await f("https://example.com/size");
    r1.text().catch(() => {});

    // Start Fetch #2 while Fetch #1's stream is still open; trigger Fetch #1 oversize mid-flight
    f.coalescer.invalidate();
    const p2 = f("https://example.com/size");
    await sleep(5);
    pushOversized();
    const r2 = await p2;
    expect(await r2.text()).toBe("ok");
    await sleep(20);

    const r3 = await f("https://example.com/size");
    expect(await r3.text()).toBe("ok");
    expect(calls).toBe(2);
  });

  it("evicts a broken stale SWR response when background revalidation fails instead of serving a cancelled body", async () => {
    for (const bgMode of ["500", "reject"] as const) {
      let failStale!: (err: Error) => void;
      let calls = 0;

      const f = coalescedFetch({ ttl: 15, swr: 5000 }, (async () => {
        calls++;
        if (calls === 1) {
          const stream = new ReadableStream<Uint8Array>({
            start(controller) {
              controller.enqueue(new TextEncoder().encode("stale-part"));
              failStale = (err) => controller.error(err);
            },
          });
          return new Response(stream, { status: 200 });
        }
        if (calls === 2) {
          if (bgMode === "reject") throw new Error("bg network down");
          return new Response("upstream error", { status: 500 });
        }
        return new Response("recovered", { status: 200 });
      }) as typeof fetch);

      // 1. Populate cache with streaming R1
      const r1 = await f("https://example.com/swr");
      r1.text().catch(() => {});
      expect(calls).toBe(1);

      // 2. Wait past TTL into SWR window; trigger stale hit + failing background Fetch #2
      await sleep(25);
      const stale = await f("https://example.com/swr");
      stale.text().catch(() => {});
      await sleep(20);
      expect(calls).toBe(2);

      // 3. Now R1's stream fails — must evict R1 so cache is not left holding a cancelled body
      failStale(new Error("stale stream died"));
      await sleep(25);

      // 4. Subsequent call during SWR window must refetch cleanly rather than throwing Response.clone TypeError
      const fresh = await f("https://example.com/swr");
      expect(await fresh.text()).toBe("recovered");
      expect(calls).toBe(3);
    }
  });

  it("old superseded response also cannot evict a newer bodyless 204 response", async () => {
    let failFirst!: (err: Error) => void;
    let calls = 0;

    const f = coalescedFetch({ ttl: 5000 }, (async () => {
      calls++;
      if (calls === 1) {
        const slowStream = new ReadableStream<Uint8Array>({
          start(controller) {
            controller.enqueue(new TextEncoder().encode("old"));
            failFirst = (err) => controller.error(err);
          },
        });
        return new Response(slowStream, { status: 200 });
      }
      return new Response(null, { status: 204 });
    }) as typeof fetch);

    const r1 = await f("https://example.com/empty");
    r1.text().catch(() => {});
    f.coalescer.invalidate();

    const r2 = await f("https://example.com/empty");
    expect(r2.status).toBe(204);
    expect(calls).toBe(2);

    failFirst(new Error("old died"));
    await sleep(30);

    const r3 = await f("https://example.com/empty");
    expect(r3.status).toBe(204);
    expect(calls).toBe(2);
  });

  it("enforces HTTP cacheability rules: 200<=status<400, Vary: *, Pragma: no-cache, Expires & max-age/s-maxage precedence", async () => {
    const checkCached = async (makeResponse: () => Response): Promise<boolean> => {
      let calls = 0;
      const f = coalescedFetch({ ttl: 5000 }, (async () => {
        calls++;
        return makeResponse();
      }) as typeof fetch);
      await (await f("https://example.com/check")).text().catch(() => {});
      await sleep(10);
      await (await f("https://example.com/check")).text().catch(() => {});
      return calls === 1;
    };

    // Status bounds: 200 <= status < 400
    expect(await checkCached(() => new Response("ok", { status: 200 }))).toBe(true);
    expect(await checkCached(() => new Response(null, { status: 204 }))).toBe(true);
    expect(await checkCached(() => new Response("moved", { status: 301 }))).toBe(true);
    expect(await checkCached(() => new Response("bad", { status: 400 }))).toBe(false);
    expect(await checkCached(() => new Response("err", { status: 500 }))).toBe(false);
    expect(
      await checkCached(() => {
        const opaque = Response.error(); // status 0
        return opaque;
      })
    ).toBe(false);
    expect(
      await checkCached(() => {
        const r = new Response("switching");
        Object.defineProperty(r, "status", { value: 101 });
        return r;
      })
    ).toBe(false);

    // Vary: *
    expect(await checkCached(() => new Response("ok", { headers: { vary: "*" } }))).toBe(false);
    expect(await checkCached(() => new Response("ok", { headers: { vary: "Accept-Encoding, *" } }))).toBe(false);
    expect(await checkCached(() => new Response("ok", { headers: { vary: "Accept-Encoding" } }))).toBe(true);

    // Pragma: no-cache
    expect(await checkCached(() => new Response("ok", { headers: { pragma: "no-cache" } }))).toBe(false);
    expect(await checkCached(() => new Response("ok", { headers: { pragma: "x-no-cache" } }))).toBe(true);

    // Hyphenated Cache-Control extension directives must not false-match no-cache / no-store
    expect(
      await checkCached(() => new Response("ok", { headers: { "cache-control": "public, x-no-cache, max-age=60" } }))
    ).toBe(true);
    expect(
      await checkCached(() => new Response("ok", { headers: { "cache-control": "public, no-cache-ext, max-age=60" } }))
    ).toBe(true);
    expect(
      await checkCached(() => new Response("ok", { headers: { "cache-control": "public, my-no-store, max-age=60" } }))
    ).toBe(true);
    expect(
      await checkCached(() => new Response("ok", { headers: { "cache-control": 'no-cache="Set-Cookie", max-age=60' } }))
    ).toBe(false);

    // Expires (expired / invalid / future)
    expect(
      await checkCached(() => new Response("ok", { headers: { expires: "Thu, 01 Jan 1970 00:00:00 GMT" } }))
    ).toBe(false);
    expect(await checkCached(() => new Response("ok", { headers: { expires: "0" } }))).toBe(false);
    expect(await checkCached(() => new Response("ok", { headers: { expires: "invalid-date" } }))).toBe(false);
    expect(await checkCached(() => new Response("ok", { headers: { expires: "" } }))).toBe(false);
    expect(
      await checkCached(() => new Response("ok", { headers: { expires: "Wed, 21 Oct 2099 07:28:00 GMT" } }))
    ).toBe(true);

    // Cache-Control: max-age / s-maxage precedence over Expires
    expect(
      await checkCached(
        () =>
          new Response("ok", {
            headers: {
              "cache-control": "max-age=60",
              expires: "Thu, 01 Jan 1970 00:00:00 GMT",
            },
          })
      )
    ).toBe(true);
    expect(
      await checkCached(
        () =>
          new Response("ok", {
            headers: {
              "cache-control": "s-maxage=60",
              expires: "invalid-date",
            },
          })
      )
    ).toBe(true);
    expect(
      await checkCached(() => new Response("ok", { headers: { "cache-control": "s-maxage=0" } }))
    ).toBe(false);
    expect(
      await checkCached(() => new Response("ok", { headers: { "cache-control": "max-age=60, s-maxage=0" } }))
    ).toBe(false);
    expect(
      await checkCached(() => new Response("ok", { headers: { "cache-control": "max-age=0, s-maxage=60" } }))
    ).toBe(true);

    // Duplicate Cache-Control max-age / s-maxage directives must use the conservative minimum
    expect(
      await checkCached(
        () =>
          new Response("ok", {
            headers: [
              ["cache-control", "max-age=60"],
              ["cache-control", "max-age=0"],
            ],
          })
      )
    ).toBe(false);
    expect(
      await checkCached(() => new Response("ok", { headers: { "cache-control": "max-age=60,max-age=0" } }))
    ).toBe(false);
    expect(
      await checkCached(
        () =>
          new Response("ok", {
            headers: [
              ["cache-control", "s-maxage=60"],
              ["cache-control", "s-maxage=0"],
            ],
          })
      )
    ).toBe(false);
    expect(
      await checkCached(() => new Response("ok", { headers: { "cache-control": "max-age=0, s-maxage=60, s-maxage=0" } }))
    ).toBe(false);
    expect(
      await checkCached(() => new Response("ok", { headers: { "cache-control": "max-age=0, s-maxage=60, s-maxage=30" } }))
    ).toBe(true);
  });

  it("guards status range [200, 599] before calling new Response() for opaque/non-standard responses", async () => {
    const makeStatusResponse = (status: number): Response => {
      const base = new Response("opaque-payload", { status: 200 });
      Object.defineProperty(base, "status", { value: status, configurable: true });
      const origClone = base.clone.bind(base);
      Object.defineProperty(base, "clone", {
        value: () => {
          const cloned = origClone();
          Object.defineProperty(cloned, "status", { value: status, configurable: true });
          return cloned;
        },
        configurable: true,
      });
      return base;
    };

    for (const status of [0, 101, 600]) {
      const f = coalescedFetch({ ttl: 1000 }, (async () => makeStatusResponse(status)) as typeof fetch);
      const ctrl = new AbortController();
      const res = await f("https://example.com/nonstandard", { signal: ctrl.signal });
      expect(res.status).toBe(status);
      expect(await res.text()).toBe("opaque-payload");
    }

    // Real Response.error() (status 0, null body) with signal
    const fErr = coalescedFetch({}, (async () => Response.error()) as typeof fetch);
    const ctrl = new AbortController();
    const errRes = await fErr("https://example.com/err", { signal: ctrl.signal });
    expect(errRes.status).toBe(0);
    expect(errRes.type).toBe("error");
  });
});

// ─── 3. src/batcher.ts (#11) ──────────────────────────────────────────

describe("Batcher regressions (#11)", () => {
  it("counts unique serialized keys toward maxBatchSize so duplicates coalesce onto one slot", async () => {
    const batches: number[][] = [];
    const batcher = new Batcher<number, string>({
      maxBatchSize: 2,
      async batchFn(keys) {
        batches.push(keys);
        return keys.map((k) => `v:${k}`);
      },
    });

    // 4 calls but only 2 unique keys: must execute as ONE batch of [1, 2]
    const results = await Promise.all([
      batcher.load(1),
      batcher.load(1),
      batcher.load(1),
      batcher.load(2),
    ]);

    expect(batches).toEqual([[1, 2]]);
    expect(results).toEqual(["v:1", "v:1", "v:1", "v:2"]);
  });

  it("coalesces structurally identical object and Map keys into a single batch slot while preserving original K", async () => {
    const objBatches: Array<Record<string, number>>[] = [];
    const objBatcher = new Batcher<Record<string, number>, number>({
      maxBatchSize: 2,
      async batchFn(keys) {
        objBatches.push(keys);
        return keys.map((k) => k.a * 10 + k.b);
      },
    });

    const objOut = await Promise.all([
      objBatcher.load({ a: 1, b: 2 }),
      objBatcher.load({ b: 2, a: 1 }),
      objBatcher.load({ a: 3, b: 4 }),
    ]);
    expect(objBatches.length).toBe(1);
    expect(objBatches[0].length).toBe(2);
    expect(objOut).toEqual([12, 12, 34]);

    // Map keys preserve Map instances for batchFn while deduplicating by serialized key
    const mapBatches: Map<string, number>[][] = [];
    const mapBatcher = new Batcher<Map<string, number>, number>({
      maxBatchSize: 2,
      async batchFn(keys) {
        mapBatches.push(keys);
        return keys.map((m) => m.get("id") ?? -1);
      },
    });

    const m1 = new Map([["id", 10]]);
    const m1Equal = new Map([["id", 10]]);
    const m2 = new Map([["id", 20]]);
    const mapOut = await Promise.all([mapBatcher.load(m1), mapBatcher.load(m1Equal), mapBatcher.load(m2)]);

    expect(mapBatches.length).toBe(1);
    expect(mapBatches[0]).toEqual([m1, m2]);
    expect(mapBatches[0][0]).toBe(m1);
    expect(mapOut).toEqual([10, 10, 20]);
  });

  it("fans out per-key Errors and whole-batch rejections to all coalesced waiters", async () => {
    const batcher = new Batcher<string, string>({
      maxBatchSize: 2,
      async batchFn(keys) {
        return keys.map((k) => (k === "bad" ? new Error("item failed") : `ok:${k}`));
      },
    });

    const settled = await Promise.allSettled([
      batcher.load("bad"),
      batcher.load("bad"),
      batcher.load("good"),
    ]);

    expect(settled[0].status).toBe("rejected");
    expect((settled[0] as PromiseRejectedResult).reason.message).toBe("item failed");
    expect(settled[1].status).toBe("rejected");
    expect((settled[1] as PromiseRejectedResult).reason.message).toBe("item failed");
    expect(settled[2]).toEqual({ status: "fulfilled", value: "ok:good" });

    // Whole-batch failure rejects all coalesced waiters
    const failing = new Batcher<number, number>({
      maxBatchSize: 2,
      async batchFn() {
        throw new Error("db down");
      },
    });

    const failSettled = await Promise.allSettled([failing.load(1), failing.load(1), failing.load(2)]);
    for (const r of failSettled) {
      expect(r.status).toBe("rejected");
      expect((r as PromiseRejectedResult).reason.message).toBe("db down");
    }
  });

  it("handles re-entrant load() inside batchFn during flush (delayMs=0 and delayMs>0)", async () => {
    for (const delayMs of [0, 15]) {
      const batches: number[][] = [];
      let nestedPromise: Promise<string> | undefined;

      const batcher = new Batcher<number, string>({
        maxBatchSize: 2,
        delayMs,
        async batchFn(keys) {
          batches.push(keys);
          if (keys.includes(1) && !nestedPromise) {
            nestedPromise = batcher.load(99);
          }
          return keys.map((k) => `res:${k}`);
        },
      });

      // Trigger immediate flush via maxBatchSize=2 with re-entrant load(99)
      const [a, aDup, b] = await Promise.all([batcher.load(1), batcher.load(1), batcher.load(2)]);
      expect([a, aDup, b]).toEqual(["res:1", "res:1", "res:2"]);
      expect(await nestedPromise).toBe("res:99");
      expect(batches).toEqual([[1, 2], [99]]);

      // Also test scheduled flush (below maxBatchSize) with re-entrant load
      batches.length = 0;
      nestedPromise = undefined;
      const single = await batcher.load(1);
      expect(single).toBe("res:1");
      expect(await nestedPromise).toBe("res:99");
      expect(batches).toEqual([[1], [99]]);
    }
  });

  it("rejects all coalesced waiters when batchFn returns wrong-length or non-array results", async () => {
    const wrongLen = new Batcher<number, string>({
      maxBatchSize: 2,
      async batchFn() {
        return ["only-one"];
      },
    });
    const wrongSettled = await Promise.allSettled([wrongLen.load(1), wrongLen.load(1), wrongLen.load(2)]);
    for (const r of wrongSettled) {
      expect(r.status).toBe("rejected");
      expect((r as PromiseRejectedResult).reason.message).toMatch(/Arrays must match in size/);
    }

    const nonArray = new Batcher<number, string>({
      maxBatchSize: 2,
      async batchFn() {
        return new Map([[1, "a"], [2, "b"]]) as unknown as string[];
      },
    });
    const nonArrSettled = await Promise.allSettled([nonArray.load(1), nonArray.load(1), nonArray.load(2)]);
    for (const r of nonArrSettled) {
      expect(r.status).toBe("rejected");
      expect((r as PromiseRejectedResult).reason.message).toMatch(/Arrays must match in size/);
    }
  });
});

// ─── 4. src/grpc-wrapper.ts (#15) ─────────────────────────────────────

describe("grpc-wrapper regressions (#15)", () => {
  it("binds non-coalesced methods to target and respects non-configurable Proxy invariants", async () => {
    const symMethod = Symbol("channelInfo");

    class PrivateGrpcClient {
      #channel = "ch-42";
      async getUser(req: { id: number }) {
        return `${this.#channel}:user:${req.id}`;
      }
      async createOrder(req: { id: number }) {
        return `${this.#channel}:order:${req.id}`;
      }
      close() {
        return `closed:${this.#channel}`;
      }
      getChannel() {
        return this.#channel;
      }
      get channelProp() {
        return this.#channel;
      }
      [symMethod]() {
        return `sym:${this.#channel}`;
      }
    }

    const raw = new PrivateGrpcClient();
    const client = coalescedGrpc("svc.User", raw, { exclude: ["createOrder"] });

    expect(await client.getUser({ id: 7 })).toBe("ch-42:user:7");
    expect(await client.createOrder({ id: 9 })).toBe("ch-42:order:9");
    expect(client.close()).toBe("closed:ch-42");
    expect(client.getChannel()).toBe("ch-42");
    expect(client.channelProp).toBe("ch-42");
    expect(client[symMethod]()).toBe("sym:ch-42");
    expect(client.constructor).toBe(PrivateGrpcClient);

    // Destructured non-coalesced methods keep their target binding
    const { close, createOrder } = client;
    expect(close()).toBe("closed:ch-42");
    expect(await createOrder({ id: 10 })).toBe("ch-42:order:10");

    // Frozen client respects Proxy non-configurable, non-writable data descriptor invariant
    const frozenRaw = Object.freeze({
      getUser: async () => "frozen-user",
      close: () => "frozen-closed",
    });
    const frozenClient = coalescedGrpc("svc.Frozen", frozenRaw);
    expect(await frozenClient.getUser()).toBe("frozen-user");
    expect(frozenClient.close()).toBe("frozen-closed");
  });

  it("preserves Symbol own keys and custom prototypes on callOpts when keying and forwarding", async () => {
    const authSym = Symbol("grpcAuth");
    const hiddenSym = Symbol("grpcHidden");

    class CallOptions {
      deadline: number;
      signal?: AbortSignal;
      [authSym]?: string;
      constructor(deadline: number, signal?: AbortSignal, auth?: string) {
        this.deadline = deadline;
        if (signal) this.signal = signal;
        if (auth !== undefined) this[authSym] = auth;
      }
      describe() {
        return `deadline=${this.deadline},auth=${this[authSym] ?? "-"}`;
      }
    }

    class AltCallOptions {
      deadline: number;
      signal?: AbortSignal;
      constructor(deadline: number, signal?: AbortSignal) {
        this.deadline = deadline;
        if (signal) this.signal = signal;
      }
    }

    const observed: unknown[] = [];
    let calls = 0;
    const raw = {
      getUser: async (_req: { id: number }, opts?: Record<string | symbol, unknown>) => {
        calls++;
        observed.push(opts);
        await sleep(15);
        return opts instanceof CallOptions
          ? `${opts.describe()}|hidden=${String(opts[hiddenSym] ?? "-")}|hasSignal=${opts.signal instanceof AbortSignal}`
          : `plain:${String(opts?.[authSym] ?? "-")}|hidden=${String(opts?.[hiddenSym] ?? "-")}`;
      },
    };

    const client = coalescedGrpc("svc.User", raw);

    // 1. Plain callOpts with enumerable Symbol own keys
    const ac1 = new AbortController();
    const ac2 = new AbortController();
    const ac3 = new AbortController();
    const [p1, p1Dup, p2] = await Promise.all([
      client.getUser({ id: 1 }, { signal: ac1.signal, [authSym]: "alice" }),
      client.getUser({ id: 1 }, { signal: ac2.signal, [authSym]: "alice" }),
      client.getUser({ id: 1 }, { signal: ac3.signal, [authSym]: "bob" }),
    ]);
    expect([p1, p1Dup, p2]).toEqual(["plain:alice|hidden=-", "plain:alice|hidden=-", "plain:bob|hidden=-"]);
    expect(calls).toBe(2);

    // 2. Plain callOpts with non-enumerable Symbol own keys
    calls = 0;
    const makeHiddenOpts = (val: string) => {
      const o: Record<string | symbol, unknown> = { signal: new AbortController().signal };
      Object.defineProperty(o, hiddenSym, { value: val, enumerable: false });
      return o;
    };
    const [h1, h1Dup, h2] = await Promise.all([
      client.getUser({ id: 2 }, makeHiddenOpts("x")),
      client.getUser({ id: 2 }, makeHiddenOpts("x")),
      client.getUser({ id: 2 }, makeHiddenOpts("y")),
    ]);
    expect([h1, h1Dup, h2]).toEqual(["plain:-|hidden=x", "plain:-|hidden=x", "plain:-|hidden=y"]);
    expect(calls).toBe(2);

    // 3. Custom prototype CallOptions preserves prototype, prototype methods, Symbol own keys, and group signal
    calls = 0;
    observed.length = 0;
    const oA1 = new CallOptions(500, new AbortController().signal, "alice");
    Object.defineProperty(oA1, hiddenSym, { value: "h1", enumerable: false });
    const oA2 = new CallOptions(500, new AbortController().signal, "alice");
    Object.defineProperty(oA2, hiddenSym, { value: "h1", enumerable: false });
    const oB = new CallOptions(500, new AbortController().signal, "bob");
    const oAlt = new AltCallOptions(500, new AbortController().signal);

    const [c1, c1Dup, c2, cAlt] = await Promise.all([
      client.getUser({ id: 3 }, oA1 as unknown as Record<string | symbol, unknown>),
      client.getUser({ id: 3 }, oA2 as unknown as Record<string | symbol, unknown>),
      client.getUser({ id: 3 }, oB as unknown as Record<string | symbol, unknown>),
      client.getUser({ id: 3 }, oAlt as unknown as Record<string | symbol, unknown>),
    ]);

    expect(calls).toBe(3); // oA1 & oA2 coalesced; oB and oAlt stayed separate
    expect(c1).toBe("deadline=500,auth=alice|hidden=h1|hasSignal=true");
    expect(c1Dup).toBe(c1);
    expect(c2).toBe("deadline=500,auth=bob|hidden=-|hasSignal=true");
    expect(cAlt).toBe("plain:-|hidden=-");
    expect(Object.getPrototypeOf(observed[0])).toBe(CallOptions.prototype);
    expect(observed[0]).toBeInstanceOf(CallOptions);
    expect((observed[0] as CallOptions).signal).not.toBe(oA1.signal); // group signal, not caller's signal
  });

  it("coalesces custom-prototype Symbol-only / signal-only callOpts, separates toJSON()+Symbol tenants, and isolates #private opts", async () => {
    const authSym = Symbol("symOnlyAuth");
    const hiddenSym = Symbol("symOnlyHidden");
    const tenantSym = Symbol("jsonTenant");

    class SymOnly {
      signal?: AbortSignal;
      [authSym]?: string;
      constructor(s: AbortSignal, a?: string, hidden?: string) {
        this.signal = s;
        if (a !== undefined) this[authSym] = a;
        if (hidden !== undefined) {
          Object.defineProperty(this, hiddenSym, { value: hidden, enumerable: false });
        }
      }
    }

    class SignalOnly {
      signal: AbortSignal;
      constructor(s: AbortSignal) {
        this.signal = s;
      }
    }

    class OtherSignalOnly {
      signal: AbortSignal;
      constructor(s: AbortSignal) {
        this.signal = s;
      }
    }

    class JsonOpts {
      deadline: number;
      signal: AbortSignal;
      [tenantSym]: string;
      constructor(deadline: number, signal: AbortSignal, tenant: string) {
        this.deadline = deadline;
        this.signal = signal;
        this[tenantSym] = tenant;
      }
      toJSON() {
        return { deadline: this.deadline };
      }
    }

    class PrivateOpts {
      #secret: string;
      signal: AbortSignal;
      constructor(secret: string, signal: AbortSignal) {
        this.#secret = secret;
        this.signal = signal;
      }
      getSecret() {
        return this.#secret;
      }
    }

    let calls = 0;
    const raw = {
      fetch: async (_req: { id: number }, opts?: Record<string | symbol, unknown>) => {
        calls++;
        await sleep(15);
        if (opts instanceof PrivateOpts) return `priv:${opts.getSecret()}`;
        if (opts instanceof JsonOpts) return `json:${opts[tenantSym]}`;
        if (opts instanceof SymOnly) return `sym:${String(opts[authSym] ?? "-")}|${String(opts[hiddenSym] ?? "-")}`;
        if (opts instanceof SignalOnly) return "sig-only";
        if (opts instanceof OtherSignalOnly) return "other-sig-only";
        return `plain:${String(opts?.[tenantSym] ?? "-")}`;
      },
    };
    const client = coalescedGrpc("svc.Proto", raw);

    // 1. SymOnly (enumerable): identical Symbol values coalesce, different stay separate, same instance coalesces
    calls = 0;
    const [s1, s2, s3] = await Promise.all([
      client.fetch({ id: 1 }, new SymOnly(new AbortController().signal, "alice") as unknown as Record<string | symbol, unknown>),
      client.fetch({ id: 1 }, new SymOnly(new AbortController().signal, "alice") as unknown as Record<string | symbol, unknown>),
      client.fetch({ id: 1 }, new SymOnly(new AbortController().signal, "bob") as unknown as Record<string | symbol, unknown>),
    ]);
    expect([s1, s2, s3]).toEqual(["sym:alice|-", "sym:alice|-", "sym:bob|-"]);
    expect(calls).toBe(2);

    // SymOnly (non-enumerable)
    calls = 0;
    const [nh1, nh2, nh3] = await Promise.all([
      client.fetch({ id: 2 }, new SymOnly(new AbortController().signal, undefined, "hA") as unknown as Record<string | symbol, unknown>),
      client.fetch({ id: 2 }, new SymOnly(new AbortController().signal, undefined, "hA") as unknown as Record<string | symbol, unknown>),
      client.fetch({ id: 2 }, new SymOnly(new AbortController().signal, undefined, "hB") as unknown as Record<string | symbol, unknown>),
    ]);
    expect([nh1, nh2, nh3]).toEqual(["sym:-|hA", "sym:-|hA", "sym:-|hB"]);
    expect(calls).toBe(2);

    // 2. SignalOnly: two instances coalesce, same instance coalesces, distinct prototype & plain stay separate
    calls = 0;
    const sharedSig = new SignalOnly(new AbortController().signal);
    const [so1, so2, so3, soOther, soPlain] = await Promise.all([
      client.fetch({ id: 3 }, sharedSig as unknown as Record<string | symbol, unknown>),
      client.fetch({ id: 3 }, sharedSig as unknown as Record<string | symbol, unknown>),
      client.fetch({ id: 3 }, new SignalOnly(new AbortController().signal) as unknown as Record<string | symbol, unknown>),
      client.fetch({ id: 3 }, new OtherSignalOnly(new AbortController().signal) as unknown as Record<string | symbol, unknown>),
      client.fetch({ id: 3 }, { signal: new AbortController().signal }),
    ]);
    expect([so1, so2, so3, soOther, soPlain]).toEqual(["sig-only", "sig-only", "sig-only", "other-sig-only", "plain:-"]);
    expect(calls).toBe(3);

    // 3. JsonOpts with toJSON() + Symbol key: no cross-tenant leak; identical Alice calls coalesce
    calls = 0;
    const [j1, j2, j3] = await Promise.all([
      client.fetch({ id: 4 }, new JsonOpts(500, new AbortController().signal, "alice") as unknown as Record<string | symbol, unknown>),
      client.fetch({ id: 4 }, new JsonOpts(500, new AbortController().signal, "alice") as unknown as Record<string | symbol, unknown>),
      client.fetch({ id: 4 }, new JsonOpts(500, new AbortController().signal, "bob") as unknown as Record<string | symbol, unknown>),
    ]);
    expect([j1, j2, j3]).toEqual(["json:alice", "json:alice", "json:bob"]);
    expect(calls).toBe(2);

    // Plain object with own toJSON() + Symbol key must not leak across tenants either
    calls = 0;
    const sharedToJson = () => ({ deadline: 500 });
    const [pj1, pj2] = await Promise.all([
      client.fetch({ id: 5 }, { signal: new AbortController().signal, toJSON: sharedToJson, [tenantSym]: "alice" }),
      client.fetch({ id: 5 }, { signal: new AbortController().signal, toJSON: sharedToJson, [tenantSym]: "bob" }),
    ]);
    expect([pj1, pj2]).toEqual(["plain:alice", "plain:bob"]);
    expect(calls).toBe(2);

    // 4. PrivateOpts (#secret): distinct instances never coalesce; same instance coalesces; #secret remains readable
    calls = 0;
    const privA = new PrivateOpts("alice", new AbortController().signal);
    const privB = new PrivateOpts("bob", new AbortController().signal);
    const [pr1, pr1Dup, pr2] = await Promise.all([
      client.fetch({ id: 6 }, privA as unknown as Record<string | symbol, unknown>),
      client.fetch({ id: 6 }, privA as unknown as Record<string | symbol, unknown>),
      client.fetch({ id: 6 }, privB as unknown as Record<string | symbol, unknown>),
    ]);
    expect([pr1, pr1Dup, pr2]).toEqual(["priv:alice", "priv:alice", "priv:bob"]);
    expect(calls).toBe(2);
  });
});

// ─── 5. src/retry.ts (#17) ────────────────────────────────────────────

describe("retry regressions (#17)", () => {
  it("aborts immediately without sleeping when onRetry aborts the signal", async () => {
    const controller = new AbortController();
    let attempts = 0;
    const onRetry = vi.fn(() => {
      controller.abort();
    });

    const started = performance.now();
    await expect(
      executeWithRetry(
        async () => {
          attempts++;
          throw new Error("transient");
        },
        {
          attempts: 5,
          backoffMs: 60_000,
          maxBackoffMs: 60_000,
          jitter: false,
          onRetry,
        },
        controller.signal
      )
    ).rejects.toMatchObject({ name: "AbortError" });
    const elapsed = performance.now() - started;

    expect(attempts).toBe(1);
    expect(onRetry).toHaveBeenCalledTimes(1);
    expect(elapsed).toBeLessThan(500);
  });

  it("still aborts immediately when onRetry aborts signal and then throws", async () => {
    const controller = new AbortController();
    let attempts = 0;

    const started = performance.now();
    await expect(
      executeWithRetry(
        async () => {
          attempts++;
          throw new Error("transient");
        },
        {
          attempts: 5,
          backoffMs: 60_000,
          maxBackoffMs: 60_000,
          jitter: false,
          onRetry: () => {
            controller.abort();
            throw new Error("observer boom");
          },
        },
        controller.signal
      )
    ).rejects.toMatchObject({ name: "AbortError" });
    const elapsed = performance.now() - started;

    expect(attempts).toBe(1);
    expect(elapsed).toBeLessThan(500);
  });
});

// ─── 6. src/stream-multiplexer.ts (#18) ───────────────────────────────

describe("stream-multiplexer regressions (#18)", () => {
  async function makeFinishedFlight(chunks: string[]): Promise<StreamFlight<string>> {
    let completed!: () => void;
    const done = new Promise<void>((r) => (completed = r));
    const flight = new StreamFlight<string>(100, completed);
    flight.start(async function* () {
      for (const c of chunks) yield c;
    }, new AbortController().signal);
    await done;
    return flight;
  }

  it("rejects with AbortError when subscribing with an already-aborted signal to a finished StreamFlight", async () => {
    const flight = await makeFinishedFlight(["a", "b", "c"]);
    const ac = new AbortController();
    ac.abort();

    const received: string[] = [];
    await expect(
      (async () => {
        for await (const c of flight.subscribe(ac.signal)) {
          received.push(c);
        }
      })()
    ).rejects.toMatchObject({ name: "AbortError" });

    expect(received).toEqual([]);
  });

  it("stops immediately and throws AbortError when aborted before or during replayRemaining()", async () => {
    const flight = await makeFinishedFlight(["c1", "c2", "c3", "c4"]);

    // Case 1: aborted after subscribe() but before reading first chunk
    const acBefore = new AbortController();
    const streamBefore = flight.subscribe(acBefore.signal);
    acBefore.abort();
    const gotBefore: string[] = [];
    await expect(
      (async () => {
        for await (const c of streamBefore) {
          gotBefore.push(c);
        }
      })()
    ).rejects.toMatchObject({ name: "AbortError" });
    expect(gotBefore).toEqual([]);

    // Case 2: aborted mid-replay after first chunk
    const acMid = new AbortController();
    const gotMid: string[] = [];
    await expect(
      (async () => {
        for await (const c of flight.subscribe(acMid.signal)) {
          gotMid.push(c);
          if (gotMid.length === 1) acMid.abort();
        }
      })()
    ).rejects.toMatchObject({ name: "AbortError" });
    expect(gotMid).toEqual(["c1"]);

    // Case 3: aborted after reading the final chunk before terminating next()
    const acEnd = new AbortController();
    const itEnd = flight.subscribe(acEnd.signal)[Symbol.asyncIterator]();
    for (let i = 0; i < 4; i++) {
      const step = await itEnd.next();
      expect(step.done).toBe(false);
    }
    acEnd.abort();
    await expect(itEnd.next()).rejects.toMatchObject({ name: "AbortError" });

    // Case 4: non-aborted subscriber still receives full replay
    const gotAll: string[] = [];
    for await (const c of flight.subscribe(new AbortController().signal)) {
      gotAll.push(c);
    }
    expect(gotAll).toEqual(["c1", "c2", "c3", "c4"]);
  });
});
