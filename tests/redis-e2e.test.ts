/**
 * End-to-end tests for RedisDistributedCoalescer against a REAL Redis server
 * (real SET NX/XX PX expiry, EVAL, Pub/Sub on separate connections).
 *
 * Runs when REDIS_TEST_PORT points at a Redis, or when Docker has the
 * redis:7-alpine image locally. Skipped otherwise.
 */
import { DatabaseSync } from "node:sqlite";
import { describe, it, expect, beforeAll, beforeEach, afterAll, afterEach, vi } from "vitest";
import { Coalescer, compositeKey, RedisDistributedCoalescer, type RedisDistributedCoalescerOptions } from "../src/index.js";
import { RespRedis, startRedisServer, waitUntilReady } from "./helpers/resp-redis.js";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
let server: ReturnType<typeof startRedisServer>;

type Capability = "eval" | "del" | "pexpire";
const CLIENT_KINDS: Array<{ name: string; hide: Capability[] }> = [
  { name: "client with EVAL", hide: [] },
  { name: "client with DEL/PEXPIRE only", hide: ["eval"] },
  { name: "client with plain SET only", hide: ["eval", "del", "pexpire"] },
];

describe("RedisDistributedCoalescer against real Redis", () => {
  const clients: RespRedis[] = [];
  const instances: RedisDistributedCoalescer[] = [];
  function createInstance(options: RedisDistributedCoalescerOptions) {
    const instance = new RedisDistributedCoalescer(options);
    instances.push(instance);
    return instance;
  }
  let admin: RespRedis;
  let prefixSeq = 0;

  const connect = (hide: Capability[] = []) => {
    const c = new RespRedis(server!.port).without(...hide);
    clients.push(c);
    return c;
  };

  /** One "pod": its own command + subscriber connections, like a separate process. */
  const pod = (prefix: string, hide: Capability[], extra: Partial<RedisDistributedCoalescerOptions> = {}) =>
    createInstance({
      redis: connect(hide),
      subscriberRedis: connect(),
      prefix,
      pollIntervalMs: 20,
      ...extra,
    });

  const newPrefix = () => `t${Date.now()}-${++prefixSeq}:`;

  beforeAll(async () => {
    server = startRedisServer();
    if (!server) return;
    await waitUntilReady(server.port);
    admin = new RespRedis(server.port);
  }, 30_000);

  beforeEach(({ skip }) => {
    if (!server) skip("No disposable Redis available");
  });

  afterEach(async () => {
    // close() also drains announcements and releases internally duplicated sockets.
    try {
      await Promise.all(instances.splice(0).map(instance => instance.close()));
    } finally {
      for (const c of clients.splice(0)) c.close();
    }
  });

  afterAll(() => {
    admin?.close();
    server?.stop();
  });

  for (const kind of CLIENT_KINDS) {
    describe(kind.name, () => {
      it("shares one origin result across four instances", async () => {
        const prefix = newPrefix();
        const pods = [1, 2, 3, 4].map(() => pod(prefix, kind.hide));
        let runs = 0;
        const fn = async () => { runs++; await sleep(80); return { sku: "X", stock: 12 }; };

        const results = await Promise.all(pods.map((p) => p.dedupe("product:1", fn)));
        expect(runs).toBe(1);
        for (const r of results) expect(r).toEqual({ sku: "X", stock: 12 });
      });

      it("releases the lock when done, so the next call runs fresh without waiting", async () => {
        const prefix = newPrefix();
        const p = pod(prefix, kind.hide, { lockTimeoutMs: 30_000 });
        let runs = 0;
        const fn = async () => ++runs;

        expect(await p.dedupe("k", fn)).toBe(1);
        await sleep(20); // the SET-only release expires the lock after 1 ms
        expect(await admin.get(`${prefix}k:lock`)).toBeNull();

        const t0 = Date.now();
        expect(await p.dedupe("k", fn)).toBe(2);
        expect(Date.now() - t0).toBeLessThan(500);
      });

      it("renews the lease so a slow fn is not run twice", async () => {
        const prefix = newPrefix();
        const opts = { lockTimeoutMs: 150, waitTimeoutMs: 5_000 };
        const a = pod(prefix, kind.hide, opts);
        const b = pod(prefix, kind.hide, opts);
        let runs = 0;
        const slow = async () => { runs++; await sleep(700); return "done"; }; // > 4 leases

        const first = a.dedupe("slow", slow);
        await sleep(350); // far beyond the original 150 ms lease
        expect(await admin.get(`${prefix}slow:lock`)).not.toBeNull();
        const second = b.dedupe("slow", slow);

        expect(await Promise.all([first, second])).toEqual(["done", "done"]);
        expect(runs).toBe(1);
      });

      it("propagates the winning pod's error to waiting pods", async () => {
        const prefix = newPrefix();
        const a = pod(prefix, kind.hide);
        const b = pod(prefix, kind.hide);
        let runs = 0;
        const failing = async () => { runs++; await sleep(60); throw new Error("payment service timeout"); };

        const results = await Promise.allSettled([a.dedupe("pay", failing), b.dedupe("pay", failing)]);
        expect(runs).toBe(1);
        for (const r of results) {
          expect(r.status).toBe("rejected");
          expect((r as PromiseRejectedResult).reason.message).toBe("payment service timeout");
        }
      });
    });
  }

  it("uses redis.duplicate() for the subscriber when none is given", async () => {
    const prefix = newPrefix();
    const make = () => createInstance({ redis: connect(), prefix, pollIntervalMs: 20 });
    const [a, b] = [make(), make()];
    let runs = 0;
    const fn = async () => { runs++; await sleep(60); return "ok"; };
    expect(await Promise.all([a.dedupe("k", fn), b.dedupe("k", fn)])).toEqual(["ok", "ok"]);
    expect(runs).toBe(1);
    await Promise.all([a.close(), b.close()]);
  });

  it("preserves a newer local value when a remote cache veto arrives", async () => {
    const prefix = newPrefix();
    const origin = pod(prefix, []);
    const waiting = pod(prefix, [], { ttl: 5000 });
    const started = Promise.withResolvers<void>();
    const release = Promise.withResolvers<string>();
    try {
      const first = origin.dedupe("veto", () => {
        started.resolve();
        return release.promise;
      }, { shouldCache: () => false });
      await started.promise;
      const other = vi.fn(() => "duplicate");
      const second = waiting.dedupe("veto", other);
      await vi.waitFor(async () => {
        const [, count] = await admin.command("PUBSUB", "NUMSUB", `${prefix}pub:veto`);
        expect(count).toBe(1);
      }, { interval: 10 });
      expect(waiting.getLocalCoalescer().prime("veto", "newer")).toBe(true);
      release.resolve("shared");
      expect(await Promise.all([first, second])).toEqual(["shared", "shared"]);
      expect(await waiting.dedupe("veto", other)).toBe("newer");
      expect(other).not.toHaveBeenCalled();
    } finally {
      release.resolve("cleanup");
      await Promise.all([origin.close(), waiting.close()]);
    }
  });

  it("checks ownership atomically when the lease changes just before writing :latest", async () => {
    const prefix = newPrefix();
    const redis = connect();
    const run = redis.eval!.bind(redis);
    let replaced = false;
    redis.eval = async (script, count, ...args) => {
      if (count === 2 && args[1] === `${prefix}race:latest`) {
        await admin.set(`${prefix}race:lock`, "successor", "PX", 5_000, "XX");
        replaced = true;
      }
      return run(script, count, ...args);
    };
    const a = createInstance({ redis, subscriberRedis: connect(), prefix, resultReuseMs: 1_000 });
    expect(await a.dedupe("race", () => "old")).toBe("old");
    await a.close();
    expect(replaced).toBe(true);
    expect(await admin.get(`${prefix}race:latest`)).toBeNull();
    expect(await admin.get(`${prefix}race:lock`)).toBe("successor");
  });

  it("bounds the arrival counter even if PEXPIRE is denied after INCR", async () => {
    const prefix = newPrefix();
    const redis = connect(["eval"]);
    redis.pexpire = async () => { throw new Error("NOPERM pexpire"); };
    const a = createInstance({
      redis, subscriberRedis: connect(), prefix, lockTimeoutMs: 30_000,
    });
    expect(await a.dedupe("expiry", () => "served")).toBe("served");
    await a.close();
    expect(await admin.command("PTTL", `${prefix}expiry:seq`)).toBeGreaterThan(900_000);
  });

  it("retries the elected origin without broadcasting an intermediate failure", async () => {
    const prefix = newPrefix();
    const a = pod(prefix, [], { retry: { attempts: 2, backoffMs: 0 } });
    const b = pod(prefix, []);
    const started = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    let calls = 0;
    const first = a.dedupe("retry", async () => {
      if (++calls === 1) {
        started.resolve();
        await release.promise;
        throw new Error("transient");
      }
      return "recovered";
    });
    await started.promise;
    const second = b.dedupe("retry", () => { calls++; return "duplicate"; });
    await vi.waitFor(async () => {
      const [, count] = await admin.command("PUBSUB", "NUMSUB", `${prefix}pub:retry`);
      expect(count).toBe(1);
    }, { interval: 10 });
    release.resolve();
    expect(await Promise.all([first, second])).toEqual(["recovered", "recovered"]);
    expect(calls).toBe(2);
    await Promise.all([a.close(), b.close()]);
  });

  it("a caller arriving after a run finished gets a fresh run by default, or reuses it with resultReuseMs", async () => {
    let runs = 0;
    const fn = async () => ++runs;

    const fresh = pod(newPrefix(), []);
    expect(await fresh.dedupe("k", fn)).toBe(1);
    expect(await fresh.dedupe("k", fn)).toBe(2);

    runs = 0;
    const prefix = newPrefix();
    const a = pod(prefix, [], { resultReuseMs: 200 });
    const b = pod(prefix, [], { resultReuseMs: 200 });
    expect(await a.dedupe("k", fn)).toBe(1);
    expect(await b.dedupe("k", fn)).toBe(1); // reused across pods
    await sleep(260);
    expect(await b.dedupe("k", fn)).toBe(2); // window over: fresh
  });

  it("a caller cancelling does not break other pods waiting on the same key", async () => {
    const prefix = newPrefix();
    const a = pod(prefix, []);
    const b = pod(prefix, []);
    const c = pod(prefix, []);
    let runs = 0;
    const fn = async () => { runs++; await sleep(120); return "v"; };

    const first = a.dedupe("k", fn);
    await sleep(20);
    const ac = new AbortController();
    const cancelled = b.dedupe("k", fn, { signal: ac.signal });
    const patient = c.dedupe("k", fn);
    cancelled.catch(() => {});
    await sleep(20);
    ac.abort();

    await expect(cancelled).rejects.toThrow("aborted");
    expect(await first).toBe("v");
    expect(await patient).toBe("v");
    expect(runs).toBe(1);
  });

  it("rejects malformed UTF-16 keys before Redis can collapse them into one byte sequence", async () => {
    const prefix = newPrefix();
    const a = pod(prefix, [], { resultReuseMs: 5000 });
    const run = vi.fn(() => "ok");
    try {
      await expect(a.dedupe("tenant:\ud800", run)).rejects.toThrow(/UTF-16/);
      await expect(a.dedupe("tenant:\ud801", run)).rejects.toThrow(/UTF-16/);
      expect(run).not.toHaveBeenCalled();
      expect(await a.dedupe("tenant:\ufffd", run)).toBe("ok");
      expect(await a.dedupe("tenant:🐟", run)).toBe("ok");
      expect(run).toHaveBeenCalledTimes(2);
      expect(() => pod(prefix + "\ud800", [])).toThrow(/UTF-16/);
    } finally { await a.close(); }
  });

  for (const hide of [[], ["eval"]] as Capability[][]) {
    it(`does not reuse the previous generation after two arrivals reset the counter (${hide.length ? "INCR" : "Lua"})`, async () => {
      const prefix = newPrefix();
      const key = prefix + "reset";
      const pods = [pod(prefix, hide), pod(prefix, hide)];
      const fresh = vi.fn(async () => { await sleep(30); return "fresh"; });
      try {
        await admin.set(key + ":lock", "old", "PX", 5000, "NX");
        await admin.set(key + ":seq", "2", "PX", 5000, "NX");
        const old = JSON.stringify({
          type: "success", id: "old", data: "stale", at: Date.now() - 1000, startSeq: 1, seq: 2,
        });
        await admin.command("DEL", key + ":seq");
        const reads = pods.map(client => client.dedupe("reset", fresh));
        await vi.waitFor(async () => {
          const [, count] = await admin.command("PUBSUB", "NUMSUB", prefix + "pub:reset");
          expect(count).toBe(2);
        }, { interval: 10 });
        await admin.set(key + ":result:old", old, "PX", 5000, "NX");
        await admin.command("DEL", key + ":lock");
        await admin.publish(prefix + "pub:reset", old);
        expect(await Promise.all(reads)).toEqual(["fresh", "fresh"]);
        expect(fresh).toHaveBeenCalledOnce();
      } finally { await Promise.all(pods.map(client => client.close())); }
    });
  }

  it("isolates the same multilingual key across prefixes and reuses falsy JSON values remotely", async () => {
    const prefix = newPrefix();
    const make = (tenant: string) => pod(prefix + tenant + ":", [], { resultReuseMs: 5000 });
    const north = make("north"), south = make("south");
    const otherNorth = make("north"), otherSouth = make("south");
    const unexpected = vi.fn(() => "cache miss");
    try {
      for (const [i, value] of [false, 0, null, ""].entries()) {
        const id = `product:été:春:${i}`;
        expect(await Promise.all([
          north.dedupe(id, () => value),
          south.dedupe(id, () => "south"),
        ])).toEqual([value, "south"]);
        expect(await otherNorth.dedupe(id, unexpected)).toBe(value);
        expect(await otherSouth.dedupe(id, unexpected)).toBe("south");
      }
      expect(unexpected).not.toHaveBeenCalled();
    } finally {
      await Promise.all([north, south, otherNorth, otherSouth].map(p => p.close()));
    }
  });

  it.each([false, true])("distinguishes local eviction from Redis reuse after a write (reuse=%s)", async reuse => {
    const prefix = newPrefix();
    const config = { ttl: 30_000, ...(reuse ? { resultReuseMs: 30_000 } : {}) };
    const writer = pod(prefix, [], config);
    const command = connect();
    const reader = createInstance({ redis: command, subscriberRedis: connect(), prefix, ...config });
    const get = vi.spyOn(command, "get");
    const key = (revision: number) => compositeKey("catalog", "north", "member", "item", revision);
    const latest = prefix + key(1) + ":latest";
    let current = "original";
    const lookup = vi.fn(() => current);
    const read = (client: RedisDistributedCoalescer, revision: number) =>
      client.dedupe(key(revision), lookup, { tags: ["catalog"] });
    try {
      expect(await read(writer, 1)).toBe("original");
      expect(await read(reader, 1)).toBe("original");
      expect(lookup).toHaveBeenCalledTimes(reuse ? 1 : 2);
      const local = writer.getLocalCoalescer();
      const peer = reader.getLocalCoalescer();
      expect(local.hasCached(key(1))).toBe(true);
      await local.mutate(key(1), async () => { current = "updated"; });
      expect(local.hasCached(key(1))).toBe(false);
      expect(peer.hasCached(key(1))).toBe(true);
      const stored = await admin.get(latest);
      if (reuse) expect(JSON.parse(stored!)).toMatchObject({ type: "success", data: "original" });
      else expect(stored).toBeNull();

      get.mockClear();
      lookup.mockClear();
      expect(await read(reader, 1)).toBe("original");
      expect(get).not.toHaveBeenCalledWith(latest);
      expect(lookup).not.toHaveBeenCalled();
      peer.invalidateTag("catalog");
      expect(peer.hasCached(key(1))).toBe(false);
      expect(await read(reader, 1)).toBe(reuse ? "original" : "updated");
      if (!reuse) {
        expect(get).not.toHaveBeenCalledWith(latest);
        expect(lookup).toHaveBeenCalledOnce();
        return;
      }
      // Observe the actual Redis reply, instead of inferring its source from the value.
      const index = get.mock.calls.findIndex(([key]) => key === latest);
      expect(index).toBeGreaterThanOrEqual(0);
      expect(await get.mock.results[index].value).toBe(stored);
      expect(lookup).not.toHaveBeenCalled();
      expect(await read(reader, 2)).toBe("updated");
      expect(await read(writer, 2)).toBe("updated");
      expect(lookup).toHaveBeenCalledOnce();
    } finally {
      await Promise.all([writer.close(), reader.close()]);
    }
  });

  it("keeps local fallbacks separate after a real remote error and retries a later read", async () => {
    const prefix = newPrefix();
    const leader = pod(prefix, []);
    const follower = pod(prefix, [], { ttl: 5000 });
    const gate = Promise.withResolvers<string>();
    const entered = Promise.withResolvers<void>();
    const retry = vi.fn(() => "restored");
    const failure = Object.assign(new RangeError("temporarily unavailable"), {
      code: 14, metadata: { "reply-sequence": "1" }, details: "local details",
    });
    try {
      const first = leader.dedupe("report", () => { entered.resolve(); return gate.promise; });
      const failed = expect(first).rejects.toBe(failure);
      await entered.promise;
      const joined = expect(leader.dedupe("report", retry)).rejects.toBe(failure);
      const remote = follower.dedupe("report", retry).catch((error: Error) => error);
      const a = follower.dedupe("report", retry, { fallback: error => "A:" + error.name });
      const b = follower.dedupe("report", retry, { fallback: error => "B:" + error.message });
      await vi.waitFor(async () => {
        const [, count] = await admin.command("PUBSUB", "NUMSUB", prefix + "pub:report");
        expect(count).toBe(1);
      }, { interval: 10 });
      gate.reject(failure);
      await Promise.all([failed, joined]);
      const error = await remote;
      expect(error).toBeInstanceOf(Error);
      expect(error).not.toBeInstanceOf(RangeError);
      expect(error).toMatchObject({ name: failure.name, message: failure.message });
      for (const field of ["code", "metadata", "details"]) expect(error).not.toHaveProperty(field);
      expect(await Promise.all([a, b])).toEqual(["A:RangeError", "B:temporarily unavailable"]);
      expect(retry).not.toHaveBeenCalled();
      for (const instance of [leader, follower]) {
        const local = instance.getLocalCoalescer();
        expect(local.getMetrics()).toMatchObject({ originExecutions: 1, originErrors: 1 });
        expect(local.toPrometheusMetrics()).toMatch(/^coalesce_origin_errors_total 1$/m);
      }
      expect(follower.getLocalCoalescer().cacheSize).toBe(0);
      expect(await follower.dedupe("report", retry)).toBe("restored");
      expect(await follower.dedupe("report", retry)).toBe("restored");
      expect(retry).toHaveBeenCalledOnce();
    } finally {
      gate.resolve("released");
      await Promise.all([leader.close(), follower.close()]);
    }
  });

  it("delivers a live Pub/Sub result when the leader cannot store the outcome", async () => {
    const prefix = newPrefix();
    const command = connect();
    const set = command.set.bind(command);
    const resultPrefix = prefix + "item:result:";
    let rejectedKey: string | undefined;
    vi.spyOn(command, "set").mockImplementation(async (key, ...args) => {
      if (key.startsWith(resultPrefix)) {
        rejectedKey = key;
        throw new Error("storage unavailable");
      }
      return set(key, ...args);
    });
    const leader = createInstance({ redis: command, subscriberRedis: connect(), prefix });
    const peer = connect(), subscriber = connect();
    const follower = createInstance({ redis: peer, subscriberRedis: subscriber, prefix, pollIntervalMs: 5000 });
    const received = vi.fn();
    subscriber.on("message", received);
    const get = peer.get.bind(peer);
    const waiting = Promise.withResolvers<void>();
    vi.spyOn(peer, "get").mockImplementation(async key => {
      const value = await get(key);
      if (key.startsWith(resultPrefix) && value === null) waiting.resolve();
      return value;
    });
    const entered = Promise.withResolvers<void>();
    const gate = Promise.withResolvers<string>();
    const duplicate = vi.fn(() => "duplicate");
    try {
      const first = leader.dedupe("item", () => { entered.resolve(); return gate.promise; });
      await entered.promise;
      const second = follower.dedupe("item", duplicate);
      await waiting.promise;
      gate.resolve("live");
      expect(await Promise.all([first, second])).toEqual(["live", "live"]);
      expect(duplicate).not.toHaveBeenCalled();
      expect(received).toHaveBeenCalledExactlyOnceWith(prefix + "pub:item", expect.any(String));
      const payload = JSON.parse(received.mock.calls[0][1]);
      expect(payload).toMatchObject({ type: "success", data: "live" });
      expect(rejectedKey).toBe(resultPrefix + payload.id);
      expect(await admin.get(rejectedKey!)).toBeNull();
    } finally {
      gate.resolve("released");
      subscriber.removeListener("message", received);
    }
  });

  it("delivers the stored result to a subscribed follower even when the publisher rejects", async () => {
    const prefix = newPrefix();
    const command = connect();
    const publish = vi.spyOn(command, "publish").mockRejectedValueOnce(new Error("notification unavailable"));
    const leader = createInstance({ redis: command, subscriberRedis: connect(), prefix });
    const follower = pod(prefix, []);
    const gate = Promise.withResolvers<string>();
    const entered = Promise.withResolvers<void>();
    const replacement = vi.fn(() => "fresh");
    const checkSubscribers = (expected: number) => vi.waitFor(async () => {
      const [, count] = await admin.command("PUBSUB", "NUMSUB", prefix + "pub:item");
      expect(count).toBe(expected);
    }, { interval: 10 });
    try {
      const run = vi.fn(() => { entered.resolve(); return gate.promise; });
      const first = leader.dedupe("item", run);
      await entered.promise;
      const second = follower.dedupe("item", replacement);
      await checkSubscribers(1);
      gate.resolve("stored");
      expect(await Promise.all([first, second])).toEqual(["stored", "stored"]);
      expect(publish).toHaveBeenCalledExactlyOnceWith(prefix + "pub:item", expect.any(String));
      expect(run).toHaveBeenCalledOnce();
      expect(replacement).not.toHaveBeenCalled();
      for (const instance of [leader, follower]) {
        const local = instance.getLocalCoalescer();
        expect(local.getMetrics()).toMatchObject({ originExecutions: 1, originErrors: 0 });
        expect(local.toPrometheusMetrics()).toMatch(/^coalesce_origin_executions_total 1$/m);
      }
      await checkSubscribers(0);
      expect(await admin.get(prefix + "item:lock")).toBeNull();
      expect(await follower.dedupe("item", replacement)).toBe("fresh");
      expect(replacement).toHaveBeenCalledOnce();
    } finally {
      gate.resolve("released");
      await Promise.all([leader.close(), follower.close()]);
    }
  });

  it("refreshes a late verified lease in Redis before admitting an origin and its peer", async () => {
    const prefix = newPrefix(), lock = prefix + "late:lock";
    const command = connect(), get = command.get.bind(command);
    const options = { prefix, lockTimeoutMs: 1200, waitTimeoutMs: 4000, pollIntervalMs: 25 };
    const owner = createInstance({ ...options, redis: command, subscriberRedis: connect() });
    const peer = pod(prefix, [], options);
    const finish = Promise.withResolvers<string>();
    const pttl = async () => Number(await admin.command("PTTL", lock));
    let token: string | null = null, remaining = 0, dispatchTtl = 0;
    vi.spyOn(command, "get").mockImplementation(async key => {
      const reply = await get(key);
      if (key === lock && !token) {
        token = reply;
        // Redis has already replied. Hold the local observation until
        // less than one renewal interval remains on the real server.
        while ((remaining = await pttl()) > 200) await sleep(15);
      }
      return reply;
    });
    const run = vi.fn(async () => {
      dispatchTtl = await pttl();
      return finish.promise;
    });
    const duplicate = vi.fn(() => "duplicate");
    try {
      const first = owner.dedupe("late", run);
      await vi.waitFor(() => expect(dispatchTtl).not.toBe(0), { timeout: 3000 });
      expect(remaining).toBeGreaterThan(0);
      expect(remaining).toBeLessThan(400);
      expect(dispatchTtl).toBeGreaterThan(400);
      await sleep(300);
      expect(await admin.get(lock)).toBe(token);
      const other = peer.dedupe("late", duplicate);
      await vi.waitFor(async () => {
        const [, count] = await admin.command("PUBSUB", "NUMSUB", prefix + "pub:late");
        expect(count).toBe(1);
      });
      finish.resolve("shared");
      expect(await Promise.all([first, other])).toEqual(["shared", "shared"]);
      expect(run).toHaveBeenCalledOnce();
      expect(duplicate).not.toHaveBeenCalled();
    } finally {
      finish.resolve("shared");
    }
  });

  it("isolates Redis reuse across scope changes on the same typed view at the scan limit and above", async () => {
    const prefix = newPrefix();
    const client = pod(prefix, [], { resultReuseMs: 5000 });
    for (const length of [65536, 65537]) {
      const view = Object.assign(new Uint8Array(length), { tenant: "north" });
      const key = () => compositeKey("lookup", view);
      const read = vi.fn(() => view.tenant);
      const before = key();
      expect(await client.dedupe(before, read)).toBe("north");
      expect(await admin.command("PTTL", prefix + before + ":latest")).toBeGreaterThan(0);
      view.tenant = "south";
      const after = key();
      expect(await client.dedupe(after, read)).toBe("south");
      expect(after).not.toBe(before);
      expect(read).toHaveBeenCalledTimes(2);
    }
  });

  for (const mode of ["timeout", "abort"] as const) {
    it(`handles a real Redis lease acknowledged after caller ${mode}`, async () => {
      const prefix = newPrefix(), lock = prefix + "item:lock";
      const command = connect(), set = command.set.bind(command);
      const release = Promise.withResolvers<void>();
      const ctrl = new AbortController();
      const run = vi.fn(() => "unexpected");
      const client = createInstance({
        redis: command, subscriberRedis: connect(), prefix, waitTimeoutMs: mode === "abort" ? 3000 : 400,
      });
      let token: string | undefined;
      vi.spyOn(command, "set").mockImplementation(async (key, ...args) => {
        const response = await set(key, ...args);
        if (key === lock && response === "OK" && args[3] === "NX") {
          token = args[0];
          await release.promise;
        }
        return response;
      });
      const publish = vi.spyOn(command, "publish");
      try {
        const outcome = client.dedupe("item", run, { signal: ctrl.signal }).catch(error => error);
        await vi.waitFor(() => expect(token).toBeTruthy());
        expect(await admin.get(lock)).toBe(token);
        if (mode === "abort") ctrl.abort();
        expect(await outcome).toMatchObject({
          message: expect.stringMatching(mode === "abort" ? /abort/i : /timed out/),
        });
        if (mode === "timeout") expect(await admin.set(lock, "successor", "PX", 5000, "XX")).toBe("OK");
        release.resolve();
        await vi.waitFor(() => expect(publish).toHaveBeenCalledWith(prefix + "pub:item", expect.any(String)));
        expect(JSON.parse(publish.mock.calls[0][1])).toMatchObject({ type: "abandoned", id: token });
        expect(await admin.get(lock)).toBe(mode === "abort" ? null : "successor");
        expect(run).not.toHaveBeenCalled();
      } finally {
        release.resolve();
        await client.close();
        await admin.command("DEL", lock);
      }
    });
  }

  it("releases the newly acquired lease when the second reuse check fails", async () => {
    const prefix = newPrefix();
    const peer = pod(prefix, [], { resultReuseMs: 5000 });
    const command = connect();
    const client = createInstance({
      redis: command, subscriberRedis: connect(), prefix, resultReuseMs: 5000,
    });
    const run = vi.fn(() => "recovered");
    const get = command.get.bind(command);
    let checks = 0;
    vi.spyOn(command, "get").mockImplementation(async key => {
      if (key === prefix + "item:latest" && ++checks === 2) {
        expect(await admin.get(prefix + "item:lock")).toBeTruthy();
        throw new Error("second lookup unavailable");
      }
      return get(key);
    });
    try {
      await expect(client.dedupe("item", run)).rejects.toThrow("second lookup unavailable");
      expect(await admin.get(prefix + "item:lock")).toBeNull();
      expect(run).not.toHaveBeenCalled();
      expect(await client.dedupe("item", run)).toBe("recovered");
      expect(await peer.dedupe("item", run)).toBe("recovered");
      expect(run).toHaveBeenCalledOnce();
    } finally {
      await Promise.all([client.close(), peer.close()]);
    }
  });

  it("cleans up its duplicate subscriber exactly once and leaves the command client usable", async () => {
    const command = connect();
    const duplicate = connect();
    command.duplicate = () => duplicate;
    const close = vi.spyOn(duplicate, "close");
    const client = createInstance({ redis: command, prefix: newPrefix(), ttl: 1000 });
    try {
      expect(duplicate.listenerCount("error")).toBe(1);
      expect(() => duplicate.emit("error", new Error("transient disconnect"))).not.toThrow();
      expect(await client.dedupe("item", () => 42)).toBe(42);
      await Promise.all([client.close(), client.close()]);
      expect(close).toHaveBeenCalledOnce();
      expect(duplicate.listenerCount("error")).toBe(0);
      expect(duplicate.listenerCount("message")).toBe(0);
      expect(client.getLocalCoalescer().cacheSize).toBe(0);
      await expect(client.dedupe("item", () => 43)).rejects.toThrow(/closed/);
      expect(await command.command("PING")).toBe("PONG");
    } finally {
      await client.close();
      close.mockRestore();
    }
  });

  it("waits for a free fallback slot with a SET XX capable adapter", async () => {
    const prefix = newPrefix();
    const key = prefix + "slow";
    const redis = connect(["eval", "del", "pexpire"]);
    const client = createInstance({
      redis, subscriberRedis: connect(), prefix, allowNonRenewableLocks: true, pollIntervalMs: 20,
    });
    const run = vi.fn(() => "ok");
    const signal = new AbortController();
    try {
      // A SET-only adapter may leave finished locks in place until expiry.
      for (let i = 0; i < 8; i++) {
        const slot = i === 0 ? ":lock" : ":next:" + i;
        await admin.set(key + slot, "past" + i, "PX", 10_000, "NX");
        await admin.set(key + ":done:past" + i, "1", "PX", 10_000, "NX");
      }
      const get = vi.spyOn(redis, "get");
      const waiting = client.dedupe("slow", run, { signal: signal.signal });
      await vi.waitFor(() => {
        expect(get.mock.calls.filter(([k]) => k === key + ":done:past7").length).toBeGreaterThan(1);
      }, { interval: 5 });
      signal.abort();
      await expect(waiting).rejects.toMatchObject({ name: "AbortError" });
      expect(run).not.toHaveBeenCalled();
      await admin.command("DEL", key + ":next:4");
      expect(await client.dedupe("slow", async () => {
        const slots = [key + ":lock", ...Array.from({ length: 7 }, (_, i) => key + ":next:" + (i + 1))];
        const owners = await admin.command("MGET", ...slots);
        expect(owners).toEqual(["past0", "past1", "past2", "past3", expect.any(String), "past5", "past6", "past7"]);
        expect(owners[4]).not.toBe("past4");
        return run();
      })).toBe("ok");
      expect(run).toHaveBeenCalledOnce();
      expect(await admin.get(key + ":lock")).toBe("past0");
    } finally {
      signal.abort();
      await client.close();
    }
  });

  it("uses a local Coalescer for Redis look-aside misses and one bound SQLite lookup per tenant", async () => {
    const prefix = newPrefix();
    const cache = new Coalescer();
    const db = new DatabaseSync(":memory:");
    const item = "Été d'Azur";
    try {
      db.exec("CREATE TABLE products (tenant TEXT, name TEXT, stock INTEGER)");
      const insert = db.prepare("INSERT INTO products VALUES (?, ?, ?)");
      insert.run("west", item, 3);
      insert.run("east", item, 9);
      const query = db.prepare("SELECT stock FROM products WHERE tenant = ? AND name = ?");
      const lookup = vi.fn((tenant: string) => query.get(tenant, item)!.stock);
      const misses = Promise.withResolvers<void>();
      let count = 0;
      const read = async (tenant: string) => {
        const key = prefix + compositeKey("products", tenant, item);
        const cached = await admin.get(key);
        if (cached !== null) return JSON.parse(cached);
        if (++count === 4) misses.resolve();
        return cache.dedupe(key, async () => {
          await misses.promise;
          const stock = lookup(tenant);
          await admin.command("SET", key, JSON.stringify(stock), "EX", 60);
          return stock;
        });
      };
      expect(await Promise.all([read("west"), read("east"), read("west"), read("east")])).toEqual([3, 9, 3, 9]);
      expect(await Promise.all([read("east"), read("west")])).toEqual([9, 3]);
      expect(lookup).toHaveBeenCalledTimes(2);
      expect(cache.getMetrics()).toMatchObject({ totalRequests: 4, coalescedHits: 2 });
    } finally {
      db.close();
    }
  });
});
