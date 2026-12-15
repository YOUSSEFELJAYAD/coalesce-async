import { describe, it, expect, vi } from "vitest";
import { Coalescer, type DedupeOptions } from "../src/coalescer.js";
import { coalescedGrpc, dedupeGrpcCall } from "../src/grpc-wrapper.js";

function delay(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

describe("coalescedGrpc", () => {
  // Fake gRPC client
  function makeFakeClient() {
    const getUser = vi.fn(async (req: { id: number }) => {
      await delay(30);
      return { name: `User ${req.id}` };
    });

    const listUsers = vi.fn(async () => {
      await delay(30);
      return { users: [] };
    });

    return { getUser, listUsers, serviceName: "UserService" };
  }

  it("coalesces concurrent identical unary calls", async () => {
    const raw = makeFakeClient();
    const client = coalescedGrpc("myapp.UserService", raw);

    const [a, b] = await Promise.all([
      client.getUser({ id: 42 }),
      client.getUser({ id: 42 }),
    ]);

    expect(raw.getUser).toHaveBeenCalledTimes(1);
    expect(a).toEqual({ name: "User 42" });
    expect(b).toEqual({ name: "User 42" });
  });

  it("does NOT coalesce calls with different payloads", async () => {
    const raw = makeFakeClient();
    const client = coalescedGrpc("myapp.UserService", raw);

    const [a, b] = await Promise.all([
      client.getUser({ id: 1 }),
      client.getUser({ id: 2 }),
    ]);

    expect(raw.getUser).toHaveBeenCalledTimes(2);
    expect(a).toEqual({ name: "User 1" });
    expect(b).toEqual({ name: "User 2" });
  });

  it("does NOT coalesce different methods", async () => {
    const raw = makeFakeClient();
    const client = coalescedGrpc("myapp.UserService", raw);

    await Promise.all([
      client.getUser({ id: 1 }),
      client.listUsers(),
    ]);

    expect(raw.getUser).toHaveBeenCalledTimes(1);
    expect(raw.listUsers).toHaveBeenCalledTimes(1);
  });

  it("passes through non-function properties unchanged", () => {
    const raw = makeFakeClient();
    const client = coalescedGrpc("myapp.UserService", raw);
    expect(client.serviceName).toBe("UserService");
  });
});

describe("dedupeGrpcCall", () => {
  it("deduplicates a standalone gRPC call", async () => {
    const coal = new Coalescer();
    const fn = vi.fn(async () => ({ name: "Alice" }));

    const [a, b] = await Promise.all([
      dedupeGrpcCall(coal, "UserSvc", "Get", { id: 1 }, fn),
      dedupeGrpcCall(coal, "UserSvc", "Get", { id: 1 }, fn),
    ]);

    expect(fn).toHaveBeenCalledTimes(1);
    expect(a).toEqual({ name: "Alice" });
    expect(b).toEqual({ name: "Alice" });
  });

  it("supports per-caller AbortSignal", async () => {
    const coal = new Coalescer();
    const ctrl = new AbortController();

    let resolve!: (v: { name: string }) => void;
    const gate = new Promise<{ name: string }>((r) => (resolve = r));
    const fn = vi.fn(() => gate);

    const p1 = dedupeGrpcCall(coal, "Svc", "Get", { id: 1 }, fn);
    const p2 = dedupeGrpcCall(coal, "Svc", "Get", { id: 1 }, fn, {
      signal: ctrl.signal,
    });

    ctrl.abort();
    await expect(p2).rejects.toThrow("aborted");

    resolve({ name: "Alice" });
    expect(await p1).toEqual({ name: "Alice" });
  });
});

describe("unary call policy", () => {
  it("adds metadata and call options even when a custom key groups request variants", async () => {
    const read = vi.fn(async (_req: { id: number; trace: string }, meta: { tenant: string }, opts: { locale: string }) =>
      meta.tenant + "/" + opts.locale);
    const write = vi.fn(async () => "saved");
    const client = coalescedGrpc("catalog.Items", { read, write }, {
      methods: ["read"], ttl: 5000,
      keyFn: (service, method, req) => [service, method, (req as { id: number }).id].join("/"),
    });
    const get = (trace: string, tenant: string, locale: string) =>
      client.read({ id: 42, trace }, { tenant }, { locale });
    expect(await Promise.all([get("1", "a", "en"), get("2", "a", "en"), get("3", "b", "en"), get("4", "a", "fr")]))
      .toEqual(["a/en", "a/en", "b/en", "a/fr"]);
    expect(await get("5", "b", "en")).toBe("b/en");
    expect(read).toHaveBeenCalledTimes(3);
    await Promise.all([client.write(), client.write()]);
    expect(write).toHaveBeenCalledTimes(2);
  });

  it("shares a retry with the surviving caller and honors its storage veto", async () => {
    const c = new Coalescer({ ttl: 5000 });
    const first = new AbortController();
    const started = Promise.withResolvers<void>();
    const retry = Promise.withResolvers<void>();
    const signals: AbortSignal[] = [];
    const read = async (signal: AbortSignal) => {
      signals.push(signal);
      if (signals.length === 1) {
        started.resolve();
        await retry.promise;
        throw Error("temporarily unavailable");
      }
      return "ready";
    };
    const get = (options: DedupeOptions<string> = {}) => dedupeGrpcCall(c, "catalog", "Get", { id: 42 }, read, {
      metadata: { tenant: "a" }, retry: { attempts: 2, backoffMs: 0 }, ...options,
    });
    const a = get({ signal: first.signal });
    const b = get({ shouldCache: () => false });
    await started.promise;
    first.abort();
    await expect(a).rejects.toMatchObject({ name: "AbortError" });
    expect(signals[0].aborted).toBe(false);
    retry.resolve();
    expect(await b).toBe("ready");
    expect(signals).toHaveLength(2);
    expect(c.cacheSize).toBe(0);
    expect(await get()).toBe("ready");
    expect(await get()).toBe("ready");
    expect(signals).toHaveLength(3);
    c.invalidate();
  });

  it.each(["metadata", "callOptions"] as const)("rejects changed %s before a standalone retry", async part => {
    const c = new Coalescer({ ttl: 5000 });
    const identity = { tenant: "one" };
    const sent: string[] = [];
    const read = () => dedupeGrpcCall(c, "s", "read", 1, async () => {
      sent.push(identity.tenant);
      if (sent.length === 1) throw Error("retry");
      return identity.tenant;
    }, {
      [part]: identity,
      retry: { attempts: 2, backoffMs: 0, onRetry: () => { identity.tenant = "two"; } },
    });
    await expect(read()).rejects.toThrow(/changed before dispatch/);
    expect(sent).toEqual(["one"]);
    expect(c.cacheSize).toBe(0);
    expect(await read()).toBe("two");
    expect(sent).toEqual(["one", "two"]);
    c.invalidate();
  });

  it("honors transport option setters without allowing replacement of the shared signal", async () => {
    class Options {
      #count = 0;
      constructor(public signal: AbortSignal) {}
      set count(value: number) { this.#count = value; }
      get count() { return this.#count; }
    }
    const original = new AbortController().signal;
    const options = new Options(original);
    const client = coalescedGrpc("s", {
      async read(_id: number, opts: Options) {
        opts.count++;
        expect(Reflect.set(opts, "signal", original)).toBe(false);
        return opts.signal;
      },
    });
    const forwarded = await client.read(42, options);
    expect(forwarded).toBeInstanceOf(AbortSignal);
    expect(forwarded).not.toBe(original);
    expect(options.signal).toBe(original);
    expect(options.count).toBe(1);
  });
});
