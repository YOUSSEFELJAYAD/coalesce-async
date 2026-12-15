/**
 * Regressions from the sixth review round.
 */
import { describe, it, expect, afterEach } from "vitest";
import { createServer, request as httpRequest, type Server } from "node:http";
import { connect as h2connect, createServer as createH2Server } from "node:http2";
import type { AddressInfo } from "node:net";
import express from "express";
import {
  Coalescer,
  TracedCoalescer,
  createExpressMiddleware,
  coalescedFetch,
  coalescedGrpc,
  normalizeUrlQuery,
  canonicalHttpKey,
  stableStringify,
} from "../src/index.js";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

describe("Express middleware (real server), round 6", () => {
  let server: Server | undefined;
  afterEach(() => new Promise<void>((r) => (server ? server.close(() => r()) : r())));

  const listen = async (app: express.Express) => {
    server = createServer(app);
    await new Promise<void>((r) => server!.listen(0, "127.0.0.1", () => r()));
    return `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  };

  it("is not fooled by a parser that sets req.body = {} without reading the body", async () => {
    const app = express();
    app.use(express.json()); // skips this content type, but leaves req.body = {}
    app.use(createExpressMiddleware({ methods: ["GET", "POST"], ttl: 5000 }));
    let runs = 0;
    app.post("/pay", express.urlencoded({ extended: false }), async (req, res) => {
      runs++;
      await sleep(30);
      res.json(req.body);
    });
    const base = await listen(app);
    const post = (body: string) =>
      fetch(`${base}/pay`, { method: "POST", headers: { "content-type": "application/x-www-form-urlencoded" }, body }).then((r) =>
        r.text()
      );
    expect(await Promise.all([post("to=alice"), post("to=mallory")])).toEqual(['{"to":"alice"}', '{"to":"mallory"}']);
    expect(runs).toBe(2);
  });

  it("still shares when the parser really parsed the body", async () => {
    const app = express();
    app.use(express.json());
    app.use(createExpressMiddleware({ methods: ["POST"] }));
    let runs = 0;
    app.post("/search", async (req, res) => (runs++, await sleep(30), res.json(req.body)));
    const base = await listen(app);
    const post = (q: string) =>
      fetch(`${base}/search`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ q }) }).then((r) =>
        r.text()
      );
    expect(await Promise.all([post("cats"), post("cats"), post("dogs")])).toEqual(['{"q":"cats"}', '{"q":"cats"}', '{"q":"dogs"}']);
    expect(runs).toBe(2);
  });

  it("replays header removals and headers re-set to their old value", async () => {
    const app = express();
    app.use((req, res, next) => {
      res.setHeader("access-control-allow-origin", "*");
      if (req.headers["x-first"]) res.setHeader("x-robots-tag", "noindex");
      next();
    });
    app.use(createExpressMiddleware({ ttl: 5000, ignoreHeaders: ["x-first"] }));
    app.get("/private", async (_q, res) => {
      await sleep(20);
      res.removeHeader("access-control-allow-origin");
      res.setHeader("x-robots-tag", "noindex"); // same value the first request already had
      res.send("p");
    });
    const base = await listen(app);
    const [a, b] = await Promise.all([fetch(`${base}/private`, { headers: { "x-first": "1" } }), fetch(`${base}/private`)]);
    const c = await fetch(`${base}/private`);
    for (const r of [a, b, c]) {
      expect(r.headers.get("access-control-allow-origin")).toBeNull();
      expect(r.headers.get("x-robots-tag")).toBe("noindex");
    }
  });

  it("does not share a response that sends trailers without announcing them", async () => {
    const app = express();
    app.use(createExpressMiddleware());
    let runs = 0;
    app.get("/t", async (_q, res) => {
      runs++;
      await sleep(20);
      res.write("body");
      res.addTrailers({ "x-checksum": "abc" });
      res.end();
    });
    const base = await listen(app);
    const get = () =>
      new Promise<Record<string, unknown>>((resolve, reject) => {
        httpRequest(`${base}/t`, (res) => {
          res.resume();
          res.on("end", () => resolve(res.trailers));
        })
          .on("error", reject)
          .end();
      });
    const [a, b] = await Promise.all([get(), get()]);
    expect(a["x-checksum"]).toBe("abc");
    expect(b["x-checksum"]).toBe("abc");
    expect(runs).toBe(2);
  });

  it("keeps a #fragment in the request target apart, and still normalises at a mount root", async () => {
    expect(canonicalHttpKey("GET", "/login#x")).not.toBe(canonicalHttpKey("GET", "/login"));

    const app = express();
    const api = express.Router();
    let runs = 0;
    api.use(createExpressMiddleware());
    api.get("/", async (_q, res) => (runs++, await sleep(20), res.send("root")));
    app.use("/api", api);
    const base = await listen(app);
    await Promise.all([fetch(`${base}/api?a=1&b=2`), fetch(`${base}/api?b=2&a=1`)]);
    expect(runs).toBe(1);
  });
});

describe("HTTP/2 compatibility API", () => {
  it("coalesces and replays within each HTTP/2 authority on one connection", async () => {
    const mw = createExpressMiddleware({ ttl: 5000 });
    let runs = 0;
    const server = createH2Server((req, res) => {
      mw(req, res, (err?: unknown) => {
        if (err) {
          res.statusCode = 500;
          return res.end(String(err));
        }
        runs++;
        setTimeout(() => {
          res.setHeader("content-type", "text/plain");
          res.end(`call#${runs}`);
        }, 20);
      });
    });
    await new Promise<void>((r) => server.listen(0, "127.0.0.1", () => r()));
    const client = h2connect(`http://127.0.0.1:${(server.address() as AddressInfo).port}`);
    const get = (authority = "north.example.test") =>
      new Promise<string>((resolve, reject) => {
        const stream = client.request({ ":path": "/x", ":authority": authority });
        let status = "";
        let body = "";
        stream.on("response", (h) => (status = String(h[":status"])));
        stream.setEncoding("utf8");
        stream.on("data", (c) => (body += c));
        stream.on("end", () => resolve(`${status} ${body}`));
        stream.on("error", reject);
        stream.end();
      });
    try {
      expect(await Promise.all([get(), get()])).toEqual(["200 call#1", "200 call#1"]);
      expect(await get()).toBe("200 call#1"); // cache hit
      expect(runs).toBe(1);
      expect(await Promise.all([get("south.example.test"), get("south.example.test"), get()]))
        .toEqual(["200 call#2", "200 call#2", "200 call#1"]);
      expect(await get("south.example.test")).toBe("200 call#2");
      expect(runs).toBe(2);
    } finally {
      client.close();
      await new Promise<void>((r) => server.close(() => r()));
    }
  });
});

describe("coalescedFetch, round 6", () => {
  const recording = () => {
    const sent: string[] = [];
    const base = (async (input: any, init: any) => {
      const req = new Request(input, init);
      sent.push(`${new URL(req.url).pathname}${new URL(req.url).search} auth=${req.headers.get("authorization")}`);
      return new Response(sent[sent.length - 1]);
    }) as typeof fetch;
    return { sent, base };
  };

  it("keys on the URL fetch() will actually request", async () => {
    const { sent, base } = recording();
    const f = coalescedFetch({ ttl: 5000 }, base);
    const out = await Promise.all(
      ["http://h/a\tb", "http://h/a%09b", "http://h/a ", "http://h/a%20"].map((u) => f(u).then((r) => r.text()))
    );
    expect(out.map((t) => t.split(" ")[0])).toEqual(["/ab", "/a%09b", "/a", "/a%20"]);
    expect(sent.length).toBe(4);
    // ...while two spellings of the same request still share
    await Promise.all([f("http://h/x y"), f("http://h/x%20y")]);
    expect(sent.length).toBe(5);
  });

  it("treats init.headers as replacing a Request's headers, like fetch()", async () => {
    const { sent, base } = recording();
    const f = coalescedFetch({}, base);
    const withAuth = () => new Request("http://h/me", { headers: { authorization: "Bearer alice" } });
    const [a, b] = await Promise.all([f(withAuth()), f(withAuth(), { headers: {} })]);
    expect(await a.text()).toContain("auth=Bearer alice");
    expect(await b.text()).toContain("auth=null");
    expect(sent.length).toBe(2);
  });

  it("serves cache hits from the stored bytes and keeps url/redirected/type on clones", async () => {
    let hits = 0;
    const f = coalescedFetch({ ttl: 5000 }, (async () => {
      hits++;
      const r = new Response("payload");
      Object.defineProperty(r, "url", { value: "http://h/final" });
      Object.defineProperty(r, "redirected", { value: true });
      return r;
    }) as typeof fetch);
    await (await f("http://h/start")).text();
    await sleep(10); // the watcher has read the body to the end
    const ctrl = new AbortController();
    const hit = await f("http://h/start", { signal: ctrl.signal });
    const twin = hit.clone();
    expect([hit.url, hit.redirected, twin.url, twin.redirected]).toEqual(["http://h/final", true, "http://h/final", true]);
    expect([await hit.text(), await twin.text()]).toEqual(["payload", "payload"]);
    for (let i = 0; i < 50; i++) await f("http://h/start"); // never read: nothing to chain up
    expect(await (await f("http://h/start")).text()).toBe("payload");
    expect(hits).toBe(1);
  });
});

describe("keys, round 6", () => {
  it("recognises private members lowered by esbuild", () => {
    const store = new WeakMap<object, string>();
    const __privateAdd = (obj: object, _member: unknown, value: string) => void store.set(obj, value);
    class Session {
      region = "eu";
      constructor(token: string) {
        __privateAdd(this, undefined, token); // what `#token = token` compiles to
      }
    }
    expect(stableStringify(new Session("a"))).not.toBe(stableStringify(new Session("b")));
  });

  it("includes own fields of arrays, Maps, Sets, Dates and an Error's cause", () => {
    const m1 = /b/.exec("abc")!;
    const m2 = /b/.exec("xxb")!;
    expect(stableStringify(m1)).not.toBe(stableStringify(m2));
    expect(stableStringify(["b"])).toBe(stableStringify(["b"]));
    class Bag extends Map<string, number> {
      constructor(public owner: string) {
        super();
      }
    }
    expect(stableStringify(new Bag("a"))).not.toBe(stableStringify(new Bag("b")));
    const d1 = Object.assign(new Date(5), { zone: "utc" });
    const d2 = Object.assign(new Date(5), { zone: "cet" });
    expect(stableStringify(d1)).not.toBe(stableStringify(d2));
    expect(stableStringify(new Error("e", { cause: 1 }))).not.toBe(stableStringify(new Error("e", { cause: 2 })));
  });

  it("treats [a] as a spelling of a when ordering query parameters", () => {
    expect(normalizeUrlQuery("/s?a=2&[a]=1")).not.toBe(normalizeUrlQuery("/s?[a]=1&a=2"));
    expect(normalizeUrlQuery("/s?z=1&[a]=1")).toBe(normalizeUrlQuery("/s?[a]=1&z=1"));
  });
});

describe("coalescedGrpc typing", () => {
  it("accepts a class-based client and keeps its method types", async () => {
    class Client {
      async getUser(req: { id: number }): Promise<{ id: number }> {
        return { id: req.id };
      }
    }
    const client = coalescedGrpc("svc", new Client(), { methods: ["getUser"] });
    const user = await client.getUser({ id: 7 });
    expect(user.id).toBe(7);
  });
});

const within = <T>(p: Promise<T>, ms = 1500) =>
  Promise.race([p, sleep(ms).then(() => Promise.reject(new Error("did not settle")))]);

describe("Coalescer, round 6", () => {
  it("a queued call is not treated as part of the execution that freed its slot", async () => {
    const c = new Coalescer({ maxInflight: 2, overflow: "queue", ttl: 1000 });
    let x = 0;
    let mutating = false;
    let sawMutating: boolean | undefined;
    const m = c.mutate("X", async () => {
      mutating = true;
      await c.dedupe("Y", async () => void (await sleep(20))); // its end starts the queued call
      await sleep(40);
      x = 1;
      mutating = false;
    });
    const filler = c.dedupe("F", async () => void (await sleep(100)));
    await sleep(5);
    // An unrelated caller, queued; its function reads X
    const k = c.dedupe("K", async () => c.dedupe("X", async () => ((sawMutating = mutating), x)));
    expect(await within(k)).toBe(1);
    expect(sawMutating).toBe(false);
    await Promise.all([m, filler]);
  });

  it("recognises a wait cycle that closes through a mutation that ran ahead", async () => {
    const c = new Coalescer();
    let open!: () => void;
    const gate = new Promise<void>((r) => (open = r));
    // Somebody else's read of B, whose function reads A
    const b = c.dedupe("B", async (_s, ctx) => (await gate, ctx.dedupe("A", async () => "a-from-b")));
    await sleep(5);
    let outside!: Promise<string>;
    const a = c.dedupe("A", async (_s, ctx) => {
      outside = c.mutate("A", async () => "m1"); // lined up behind this read
      await sleep(5);
      return ctx.mutate("A", async (tx) => {
        const joined = tx.dedupe("B", async () => "never");
        open();
        return joined;
      });
    });
    expect(await within(a)).toBe("a-from-b");
    expect(await within(b)).toBe("a-from-b");
    expect(await within(outside)).toBe("m1");
  });

  it("keeps recognising a cycle when one of two waits on the same key is aborted", async () => {
    const c = new Coalescer();
    let open!: () => void;
    const gate = new Promise<void>((r) => (open = r));
    const b = c.dedupe("B", async (_s, ctx) => (await gate, ctx.dedupe("A", async () => "b")));
    await sleep(5);
    const ctrl = new AbortController();
    const a = c.dedupe("A", async (_s, ctx) => {
      const first = ctx.dedupe("B", async () => "never", { signal: ctrl.signal }).catch(() => "aborted");
      const second = ctx.dedupe("B", async () => "never");
      ctrl.abort();
      open();
      return Promise.all([first, second]);
    });
    expect(await within(a)).toEqual(["aborted", "b"]);
    expect(await within(b)).toBe("b");
  });

  it("runs sibling mutations started from one read one after another", async () => {
    const c = new Coalescer();
    let active = 0;
    let most = 0;
    const write = async () => {
      most = Math.max(most, ++active);
      await sleep(15);
      active--;
    };
    await within(c.dedupe("A", (_s, ctx) => Promise.all([ctx.mutate("A", write), ctx.mutate("A", write)])));
    expect(most).toBe(1);
  });

  it("indexes tags named by a caller that was served stale", async () => {
    const c = new Coalescer({ ttl: 20, swr: 5000 });
    let n = 0;
    const load = async () => ++n;
    await c.dedupe("k", load);
    await sleep(30);
    expect(await c.dedupe("k", load, { tags: ["t"] })).toBe(1); // stale, refresh starts
    c.invalidateTag("t");
    await sleep(5);
    expect(await c.dedupe("k", load)).toBeGreaterThan(1); // not the stale 1 again
  });

  it("does not treat a background refresh as part of the mutation that triggered it", async () => {
    const c = new Coalescer({ ttl: 10, swr: 5000 });
    let value = 0;
    let writers = 0;
    let seenWriters = -1;
    const loadB = async () => c.dedupe("C", async () => ((seenWriters = writers), value));
    await c.dedupe("B", loadB);
    await sleep(20); // B is stale now
    await c.mutate("C", async () => {
      writers++;
      await c.dedupe("B", loadB); // served stale; the refresh must wait for this mutation
      await sleep(20);
      value = 1;
      writers--;
    });
    await sleep(20);
    expect(seenWriters).toBe(0);
    expect(await c.dedupe("B", loadB)).toBe(1);
  });
});

describe("wait cycles through the queue and through streams", () => {
  it("recognises a cycle with a caller that had been waiting in the queue", async () => {
    const c = new Coalescer({ maxInflight: 2, overflow: "queue" });
    const filler = c.dedupe("X", async () => void (await sleep(30)));
    const a = c.dedupe("A", async (_s, ctx) => {
      await sleep(5);
      return `A<${await ctx.dedupe("C", async () => "never")}>`; // joins the queued group for C
    });
    await sleep(1);
    // Queued: both slots are taken. Its function reads A.
    const top = c.dedupe("C", async (_s, ctx) => `C<${await ctx.dedupe("A", async () => "a-direct")}>`);
    expect(await within(top)).toBe("C<a-direct>");
    expect(await within(a)).toBe("A<C<a-direct>>");
    await filler;
  });

  it("does not make a stream wait for a mutation that is waiting for its caller", async () => {
    const c = new Coalescer();
    const chunks: string[] = [];
    const read = c.dedupe("A", async () => {
      await sleep(10); // a mutation of A lines up meanwhile and waits for this read
      for await (const x of c.dedupeStream("A", async function* () {
        yield "s1";
      })) {
        chunks.push(x);
      }
      return "read-done";
    });
    await sleep(2);
    const m = c.mutate("A", async () => "mutated");
    expect(await within(read)).toBe("read-done");
    expect(await within(m)).toBe("mutated");
    expect(chunks).toEqual(["s1"]);
  });
});

describe("keys, round 6 (core)", () => {
  it("stays fast on shared records that point back at each other", () => {
    const records: any[] = Array.from({ length: 14 }, (_, id) => ({ id }));
    for (const r of records) r.peers = records;
    const started = Date.now();
    const a = stableStringify(records);
    expect(Date.now() - started).toBeLessThan(500);
    expect(stableStringify(records)).toBe(a); // deterministic for the same graph
  });

  it("does not use up an iterator, and tells named array properties apart", () => {
    const gen = (function* () {
      yield 1;
      yield 2;
    })();
    stableStringify({ gen });
    expect([...gen]).toEqual([1, 2]);

    const a: any = [1];
    a.tenant = "a";
    a["4294967295"] = 1; // looks numeric, is not an array index
    const b: any = [1];
    b.tenant = "b";
    b["4294967295"] = 1;
    expect(stableStringify(a)).not.toBe(stableStringify(b));

    class Hash extends Uint8Array {}
    const big = { text: "x".repeat(5000) };
    expect(stableStringify(big)).not.toBe(stableStringify(new Hash(4)));
    class Bag extends Map<number, number> {}
    expect(stableStringify(new Bag([[1, 2]]))).not.toBe(stableStringify(new Map([[1, 2]])));
  });
});

describe("calls that are not waited for", () => {
  it("a fire-and-forget call inside a mutation does not let its target read during the mutation", async () => {
    {
      const c = new Coalescer();
      let writing = false;
      let seen: boolean | undefined;
      const loadB = async () => (await sleep(20), c.dedupe("A", async () => ((seen = writing), 1)));
      const b = c.dedupe("B", loadB); // someone else's read of B, which reads A
      const m = c.mutate("A", async (tx) => {
        writing = true;
        void tx.dedupe("B", loadB); // not awaited, no handlers
        await sleep(60);
        writing = false;
      });
      await within(Promise.all([b, m]));
      expect(seen).toBe(false);
    }
  });

  it("an awaited call in the same position still resolves instead of deadlocking", async () => {
    const c = new Coalescer();
    const loadB = async () => (await sleep(20), c.dedupe("A", async () => "a"));
    const b = c.dedupe("B", loadB);
    const m = c.mutate("A", async (tx) => `m:${await tx.dedupe("B", loadB)}`);
    expect(await within(Promise.all([b, m]))).toEqual(["a", "m:a"]);
  });

  it("a call awaited through .catch() is still recognised as waited for", async () => {
    const c = new Coalescer();
    const loadB = async () => (await sleep(20), c.dedupe("A", async () => "a"));
    const b = c.dedupe("B", loadB);
    const m = c.mutate("A", async (tx) => `m:${await tx.dedupe("B", loadB).catch(() => "failed")}`);
    expect(await within(Promise.all([b, m]))).toEqual(["a", "m:a"]);
  });

  it("a call picked up later counts as waited for from then on", async () => {
    const c = new Coalescer();
    const loadB = async () => (await sleep(20), c.dedupe("A", async () => "a"));
    const b = c.dedupe("B", loadB);
    const m = c.mutate("A", async (tx) => {
      const later = tx.dedupe("B", loadB);
      await sleep(5); // long after the call was made
      return `m:${await later}`;
    });
    expect(await within(Promise.all([b, m]))).toEqual(["a", "m:a"]);
  });

  it("a queued mutation waits for a nested mutation its read walked away from", async () => {
    const c = new Coalescer();
    let nestedWriting = false;
    let sawNestedWriting: boolean | undefined;
    const read = c.dedupe("A", async (_s, ctx) => {
      await sleep(10); // an outside mutation lines up meanwhile
      const nested = ctx.mutate("A", async () => {
        nestedWriting = true;
        await sleep(40);
        nestedWriting = false;
      });
      await Promise.race([nested, sleep(5)]); // gives up waiting
      return "read";
    });
    await sleep(2);
    const outside = c.mutate("A", async () => void (sawNestedWriting = nestedWriting));
    await within(Promise.all([read, outside]));
    expect(sawNestedWriting).toBe(false);
  });
});

describe("TracedCoalescer, exact attribute", () => {
  it("says for certain whether a caller's function ran", async () => {
    const spans: Array<Record<string, unknown>> = [];
    const tracer = {
      startSpan: (_name: string, o: any) => {
        const attrs: Record<string, unknown> = { ...o.attributes };
        spans.push(attrs);
        return {
          setAttribute(k: string, v: unknown) {
            attrs[k] = v;
            return this;
          },
          recordException() {},
          setStatus() {
            return this;
          },
          end() {},
          spanContext: () => ({ traceId: "", spanId: "" }),
        };
      },
    };
    const traced = new TracedCoalescer(new Coalescer({ ttl: 1000 }), { tracer } as any);
    await Promise.all([traced.dedupe("k", async () => (await sleep(5), 1)), traced.dedupe("k", async () => 1)]);
    await traced.dedupe("k", async () => 1); // cache hit
    expect(spans.map((a) => a["coalesce.is_shared_result"])).toEqual([false, true, true]);
  });
});

describe("typed arrays", () => {
  it("includes named properties added to a view", () => {
    const a = Object.assign(new Uint8Array([1, 2]), { tenant: "a" });
    const b = Object.assign(new Uint8Array([1, 2]), { tenant: "b" });
    expect(stableStringify(a)).not.toBe(stableStringify(b));
    expect(stableStringify(new Uint8Array([1, 2]))).toBe(stableStringify(new Uint8Array([1, 2])));
  });
});

describe("un-awaited and late-awaited nested calls", () => {
  it("treats a call silenced with .catch() as fire-and-forget", async () => {
    const c = new Coalescer();
    let writing = false;
    let seen: boolean | undefined;
    const loadB = async () => (await sleep(20), c.dedupe("A", async () => ((seen = writing), 1)));
    const b = c.dedupe("B", loadB);
    const m = c.mutate("A", async (tx) => {
      writing = true;
      void tx.dedupe("B", loadB).catch(() => {}); // nobody waits for the result
      await sleep(60);
      writing = false;
    });
    await within(Promise.all([b, m]));
    expect(seen).toBe(false);
  });

  it("does not hang when a nested call is only awaited some time after it was made", async () => {
    for (const shape of ["read", "mutate", "join"] as const) {
      const c = new Coalescer();
      // B's function touches A almost at once; the execution on A awaits B only later
      const loadB = async () => {
        await sleep(2);
        return shape === "mutate" ? c.mutate("A", async () => "a") : c.dedupe("A", async () => "a");
      };
      const b = c.dedupe("B", loadB);
      const outer =
        shape === "join"
          ? c.dedupe("A", async (_s, ctx) => {
              const later = ctx.dedupe("B", loadB);
              await sleep(15);
              return `x:${await later}`;
            })
          : c.mutate("A", async (tx) => {
              const later = tx.dedupe("B", loadB);
              await sleep(15);
              return `x:${await later}`;
            });
      const [, out] = await within(Promise.all([b, outer]));
      expect(out).toBe("x:a");
    }
  });

  it("a mutation is not over while a nested mutation it never awaited is still writing", async () => {
    const c = new Coalescer();
    let writing = false;
    const seen: boolean[] = [];
    const outer = c.mutate("A", async (tx) => {
      void tx.mutate("A", async () => {
        writing = true;
        await sleep(40);
        writing = false;
      });
      return "outer-returned";
    });
    expect(await within(outer)).toBe("outer-returned"); // the caller is not held up
    const next = c.mutate("A", async () => void seen.push(writing));
    const read = c.dedupe("A", async () => void seen.push(writing));
    await within(Promise.all([next, read]));
    expect(seen).toEqual([false, false]);
  });
});

describe("sibling calls on one key inside a single execution", () => {
  it("runs two nested mutations of a mutation's own key one after the other", async () => {
    const c = new Coalescer();
    let active = 0;
    let most = 0;
    const write = async () => {
      most = Math.max(most, ++active);
      await sleep(15);
      active--;
    };
    await within(c.mutate("A", (tx) => Promise.all([tx.mutate("A", write), tx.mutate("A", write)]).then(() => {})));
    expect(most).toBe(1);
  });

  it("keeps a nested read and a nested mutation in the order they were called", async () => {
    const c = new Coalescer();
    const order: string[] = [];
    await within(
      c.mutate("A", async (tx) => {
        const read = tx.dedupe("A", async () => {
          order.push("read start");
          await sleep(15);
          order.push("read end");
        });
        const write = tx.mutate("A", async () => {
          order.push("write start");
          await sleep(5);
          order.push("write end");
        });
        const after = tx.dedupe("A", async () => void order.push("second read"));
        await Promise.all([read, write, after]);
      })
    );
    expect(order).toEqual(["read start", "read end", "write start", "write end", "second read"]);
  });

  it("still lets a mutation read its own key from inside a nested mutation", async () => {
    const c = new Coalescer();
    const out = await within(
      c.mutate("A", (tx) => tx.mutate("A", (inner) => inner.dedupe("A", async () => "deep")))
    );
    expect(out).toBe("deep");
  });
});

describe("sibling calls inside a read", () => {
  it("a mutation started from a read waits for a re-entrant read called before it", async () => {
    const c = new Coalescer();
    const order: string[] = [];
    await within(
      c.dedupe("A", async (_s, ctx) => {
        const read = ctx.dedupe("A", async () => {
          order.push("read start");
          await sleep(15);
          order.push("read end");
        });
        const write = ctx.mutate("A", async () => void order.push("write"));
        await Promise.all([read, write]);
        return "done";
      })
    );
    expect(order).toEqual(["read start", "read end", "write"]);
  });

  it("does not deadlock when that earlier read itself reads the key again", async () => {
    const c = new Coalescer();
    const out = await within(
      c.dedupe("A", async (_s, ctx) => {
        const read = ctx.dedupe("A", async (_s2, inner) => {
          await sleep(5);
          return inner.dedupe("A", async () => "inner");
        });
        const write = ctx.mutate("A", async () => "written");
        return Promise.all([read, write]);
      })
    );
    expect(out).toEqual(["inner", "written"]);
  });
});
