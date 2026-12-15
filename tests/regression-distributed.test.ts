import { describe, it, expect, vi } from "vitest";
import { RedisDistributedCoalescer, type RedisClientLike } from "../src/index.js";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

interface FakeRedisOptions {
  eval?: boolean;
  del?: boolean;
  pexpire?: boolean;
  incr?: boolean;
  xx?: boolean;
  latencyMs?: number;
}

function createFakeRedis(opts: FakeRedisOptions = {}) {
  const store = new Map<string, { v: string; exp: number }>();
  const listeners: Array<(ch: string, m: string) => void> = [];
  const subscribed = new Set<string>();
  const calls = {
    eval: 0,
    evalIncr: 0,
    evalRenew: 0,
    evalRelease: 0,
    incr: 0,
    pexpire: 0,
    del: 0,
    setNX: 0,
    setXX: 0,
    subscribe: 0,
    unsubscribe: 0,
    quit: 0,
    close: 0,
    disconnect: 0,
  };

  const live = (k: string) => {
    const e = store.get(k);
    if (!e) return undefined;
    if (e.exp <= Date.now()) {
      store.delete(k);
      return undefined;
    }
    return e;
  };
  const lag = () => (opts.latencyMs ? sleep(opts.latencyMs) : Promise.resolve());

  const redis: RedisClientLike & {
    store: typeof store;
    listeners: typeof listeners;
    subscribed: typeof subscribed;
    calls: typeof calls;
  } = {
    store,
    listeners,
    subscribed,
    calls,
    async get(k: string) {
      await lag();
      return live(k)?.v ?? null;
    },
    async set(k: string, v: string, mode: "PX" | "EX", d: number, flag: "NX" | "XX") {
      await lag();
      if (flag === "XX") calls.setXX++;
      else calls.setNX++;
      const e = live(k);
      const honourXX = opts.xx !== false;
      if (flag === "XX") {
        if (!honourXX || !e) return null;
      } else {
        if (e) return null;
      }
      const ttlMs = mode === "PX" ? d : d * 1000;
      store.set(k, { v, exp: Date.now() + ttlMs });
      return "OK";
    },
    async publish(ch: string, m: string) {
      await lag();
      for (const l of listeners.slice()) l(ch, m);
      return 1;
    },
    async subscribe(ch: string) {
      await lag();
      calls.subscribe++;
      subscribed.add(ch);
      return "OK";
    },
    async unsubscribe(ch: string) {
      await lag();
      calls.unsubscribe++;
      subscribed.delete(ch);
      return "OK";
    },
    on(_e: "message", l: (ch: string, m: string) => void) {
      listeners.push(l);
      return redis;
    },
    removeListener(_e: "message", l: (ch: string, m: string) => void) {
      const i = listeners.indexOf(l);
      if (i >= 0) listeners.splice(i, 1);
      return redis;
    },
  };

  if (opts.eval !== false) {
    redis.eval = async (script: string, n: number, key: string, arg1: string, arg2?: string, ...args: string[]) => {
      await lag();
      calls.eval++;
      if (n === 2 && script.includes('redis.call("set", KEYS[2]')) {
        const [flag, expected, value, ttl] = args;
        if (live(key)?.v !== arg2) return 0;
        const current = live(arg1)?.v;
        if (flag === "NX" ? current !== undefined : current !== expected) return 2;
        if (flag === "NX") await redis.set(arg1, value, "PX", Number(ttl), "NX");
        else await redis.set(arg1, value, "PX", Number(ttl), "XX");
        return 1;
      }
      if (script.includes('"incr"')) {
        calls.evalIncr++;
        const next = Number(live(key)?.v ?? arg2 ?? 0) + 1;
        store.set(key, { v: String(next), exp: Date.now() + Number(arg1) });
        return next;
      }
      const e = live(key);
      if (!e || e.v !== arg1) return 0;
      if (script.includes("pexpire")) {
        calls.evalRenew++;
        e.exp = Date.now() + Number(arg2);
      } else {
        calls.evalRelease++;
        store.delete(key);
      }
      return 1;
    };
  }

  if (opts.del) {
    redis.del = async (key: string) => {
      await lag();
      calls.del++;
      return store.delete(key) ? 1 : 0;
    };
  }

  if (opts.pexpire) {
    redis.pexpire = async (key: string, ms: number) => {
      await lag();
      calls.pexpire++;
      const e = live(key);
      if (!e) return 0;
      e.exp = Date.now() + ms;
      return 1;
    };
  }

  if (opts.incr) {
    redis.incr = async (key: string) => {
      await lag();
      calls.incr++;
      const e = live(key);
      const next = Number(e?.v ?? 0) + 1;
      store.set(key, { v: String(next), exp: e ? e.exp : Date.now() + 60_000 });
      return next;
    };
  }

  return redis;
}

/** Simulates a remote pod holding the lock and publishing an outcome with configurable clock skew. */
async function simulateRemotePod(
  redis: ReturnType<typeof createFakeRedis>,
  key: string,
  o: {
    clockOffsetMs: number;
    finishAfterMs: number;
    announceDelayMs: number;
    counts?: boolean;
    data?: unknown;
  }
) {
  const id = "remote-" + Math.random().toString(36).slice(2);
  await redis.set(`coalesce:${key}:lock`, id, "PX", 10_000, "NX");
  await sleep(o.finishAfterMs);
  const finishedAt = Date.now();
  const seq = o.counts === false ? undefined : Number((await redis.get(`coalesce:${key}:seq`)) ?? 0);
  void (async () => {
    await sleep(o.announceDelayMs);
    const payload = JSON.stringify({
      type: "success",
      id,
      at: finishedAt + o.clockOffsetMs,
      seq,
      data: o.data ?? "remote result",
    });
    await redis.set(`coalesce:${key}:result:${id}`, payload, "PX", 2_000, "NX");
    redis.store.delete(`coalesce:${key}:lock`);
    await redis.publish(`coalesce:pub:${key}`, payload);
  })();
  return { id, finishedAt, seq };
}

// ───────────────────────────────────────────────────────────────────────────
// #5a: eval() NOPERM / unknown-command same-call fallback
// ───────────────────────────────────────────────────────────────────────────

describe("#5a: eval() NOPERM / unknown-command fallback", () => {
  it("takeArrival falls through in the SAME call to incr+pexpire on NOPERM and disables eval", async () => {
    const redis = createFakeRedis({ eval: true, incr: true, pexpire: true, del: true });
    // Retain an existing counter from a legacy client and increment exactly once.
    await redis.set("coalesce:k:seq", "0", "PX", 5000, "NX");
    let evalCalls = 0;
    redis.eval = async () => {
      evalCalls++;
      throw new Error("NOPERM this user has no permissions to run the 'eval' command");
    };

    const pod = new RedisDistributedCoalescer({ redis, pollIntervalMs: 5 });
    expect(await pod.dedupe("k", async () => "v1")).toBe("v1");
    await sleep(10); // allow background announce + release to finish

    // eval was tried exactly once, then permanently disabled for this instance
    expect(evalCalls).toBe(1);
    // Same-call fallthrough incremented the counter and set its expiry
    expect(redis.calls.incr).toBe(1);
    expect(redis.calls.pexpire).toBeGreaterThanOrEqual(1);
    expect(redis.store.get("coalesce:k:seq")?.v).toBe("1");
    // Lock release also used del without calling eval again
    expect(redis.calls.del).toBe(1);
    expect(redis.store.has("coalesce:k:lock")).toBe(false);

    // Subsequent call never touches eval
    expect(await pod.dedupe("k", async () => "v2")).toBe("v2");
    expect(evalCalls).toBe(1);
    expect(redis.calls.incr).toBe(2);
  });

  it("keepLease falls through in the SAME renewal tick on unknown-command to pexpire or SET XX", async () => {
    for (const hasPexpire of [true, false]) {
      const redis = createFakeRedis({ eval: true, pexpire: hasPexpire, del: true });
      const origEval = redis.eval!;
      let renewEvalAttempts = 0;
      redis.eval = async (script, numKeys, ...args) => {
        if (script.includes("pexpire") && !script.includes('"incr"')) {
          renewEvalAttempts++;
          throw new Error("ERR unknown command `EVAL`, with args beginning with: ...");
        }
        return origEval(script, numKeys, ...args);
      };

      const opts = { redis, lockTimeoutMs: 45, pollIntervalMs: 5, waitTimeoutMs: 2_000 };
      const podA = new RedisDistributedCoalescer(opts);
      const podB = new RedisDistributedCoalescer(opts);
      let runs = 0;
      const slow = async () => {
        runs++;
        await sleep(200); // > 4 lease lengths
        return "done";
      };

      const a = podA.dedupe("slow", slow);
      await sleep(120); // past original 45ms lease; renewal MUST have fallen through
      const b = podB.dedupe("slow", slow);
      expect(await Promise.all([a, b])).toEqual(["done", "done"]);
      expect(runs).toBe(1);
      expect(renewEvalAttempts).toBe(1);
      if (hasPexpire) {
        expect(redis.calls.pexpire).toBeGreaterThanOrEqual(1);
      } else {
        expect(redis.calls.setXX).toBeGreaterThanOrEqual(1);
      }
    }
  });

  it("release falls through in the SAME call on NOPERM to del or SET PX 1 XX", async () => {
    for (const hasDel of [true, false]) {
      const redis = createFakeRedis({ eval: true, del: hasDel, pexpire: true });
      const origEval = redis.eval!;
      let releaseEvalAttempts = 0;
      redis.eval = async (script, numKeys, ...args) => {
        if (script.includes('"del"')) {
          releaseEvalAttempts++;
          throw new Error("NOPERM this user has no permissions to run the 'eval' command");
        }
        return origEval(script, numKeys, ...args);
      };

      const pod = new RedisDistributedCoalescer({
        redis,
        lockTimeoutMs: 30_000,
        pollIntervalMs: 5,
        waitTimeoutMs: 2_000,
      });

      let runs = 0;
      expect(await pod.dedupe("r", async () => ++runs)).toBe(1);
      await sleep(15); // let background release (and 1ms SET XX expiry) finish

      expect(releaseEvalAttempts).toBe(1);
      if (hasDel) {
        expect(redis.calls.del).toBe(1);
      } else {
        expect(redis.calls.setXX).toBeGreaterThanOrEqual(1);
      }
      // Lock is freed (no done marker needed); next call executes immediately
      expect(await redis.get("coalesce:r:lock")).toBeNull();
      const t0 = Date.now();
      expect(await pod.dedupe("r", async () => ++runs)).toBe(2);
      expect(Date.now() - t0).toBeLessThan(300);
      // Subsequent release did not retry eval
      await sleep(10);
      expect(releaseEvalAttempts).toBe(1);
    }
  });

  it("does NOT disable eval on transient transport or (raw or wrapped) OOM errors", async () => {
    const redis = createFakeRedis({ eval: true, incr: true, pexpire: true, del: true });
    const origEval = redis.eval!;
    let attempts = 0;
    redis.eval = async (script, numKeys, ...args) => {
      attempts++;
      if (attempts === 1) throw new Error("ECONNRESET");
      if (attempts === 2) throw new Error("OOM command not allowed when used memory > 'maxmemory'");
      if (attempts === 3) {
        throw new Error("ReplyError: OOM command not allowed when used memory > 'maxmemory'");
      }
      return origEval(script, numKeys, ...args);
    };

    const pod = new RedisDistributedCoalescer({ redis, pollIntervalMs: 5 });
    expect(await pod.dedupe("t1", async () => 1)).toBe(1);
    await sleep(10);
    expect(await pod.dedupe("t2", async () => 2)).toBe(2);
    await sleep(10);
    expect(await pod.dedupe("t3", async () => 3)).toBe(3);
    await sleep(10);

    // eval stayed enabled and handled subsequent arrival/release scripts
    expect(attempts).toBeGreaterThan(3);
    expect(redis.calls.evalIncr).toBeGreaterThanOrEqual(1);
    expect(redis.calls.incr).toBe(0);
  });

  it("re-checks renewability when eval fails with NOPERM on a client lacking pexpire and SET XX", async () => {
    const redis = createFakeRedis({ eval: true, pexpire: false, xx: false });
    redis.eval = async () => {
      throw new Error("NOPERM this user has no permissions to run the 'eval' command");
    };

    const pod = new RedisDistributedCoalescer({ redis, pollIntervalMs: 5 });
    let runs = 0;
    await expect(pod.dedupe("k", async () => ++runs)).rejects.toThrow(/cannot renew a lock/);
    expect(runs).toBe(0);
  });

  it("omits seq from published payloads once eval is disabled on a client without incr+pexpire", async () => {
    const redis = createFakeRedis({ eval: true, incr: false, pexpire: false, xx: true });
    redis.eval = async () => {
      throw new Error("ERR unknown command 'eval'");
    };

    const published: string[] = [];
    const origPublish = redis.publish.bind(redis);
    redis.publish = async (ch, msg) => {
      published.push(msg);
      return origPublish(ch, msg);
    };

    const pod = new RedisDistributedCoalescer({ redis, pollIntervalMs: 5 });
    expect(await pod.dedupe("noseq", async () => "ok")).toBe("ok");
    await sleep(15);

    expect(published).toHaveLength(1);
    const payload = JSON.parse(published[0]);
    expect(payload.seq).toBeUndefined();
    expect(payload.data).toBe("ok");
  });
});

// ───────────────────────────────────────────────────────────────────────────
// #5b: Decision 2A — sequence-first freshness in usable() and predatesCall()
// ───────────────────────────────────────────────────────────────────────────

describe("#5b: Decision 2A sequence-first freshness", () => {
  it("usable() trusts arrival <= parsed.seq even with negative clock offset and non-zero clockSkewMs", async () => {
    const redis = createFakeRedis({ eval: true });
    const local = new RedisDistributedCoalescer({
      redis,
      pollIntervalMs: 3,
      waitTimeoutMs: 2_000,
      clockSkewMs: 10_000,
    });
    let localRuns = 0;
    const remote = simulateRemotePod(redis, "k", {
      clockOffsetMs: -60_000,
      finishAfterMs: 40,
      announceDelayMs: 5,
    });
    await sleep(10);
    const res = await local.dedupe("k", async () => {
      localRuns++;
      return "fresh";
    });
    await remote;
    expect(res).toBe("remote result");
    expect(localRuns).toBe(0);
  });

  it("usable() rejects arrival > parsed.seq even when remote clock is far ahead", async () => {
    const redis = createFakeRedis({ eval: true });
    const local = new RedisDistributedCoalescer({ redis, pollIntervalMs: 3, waitTimeoutMs: 2_000 });
    await simulateRemotePod(redis, "k", {
      clockOffsetMs: 60_000,
      finishAfterMs: 20,
      announceDelayMs: 40,
    });
    await sleep(10); // arrive after remote finished and read seq=0
    expect(await local.dedupe("k", async () => "fresh")).toBe("fresh");
  });

  it("predatesCall() trusts arrival <= settled.seq for local joiners even when remote clock is behind", async () => {
    const redis = createFakeRedis({ eval: true });
    const podB = new RedisDistributedCoalescer({
      redis,
      pollIntervalMs: 3,
      waitTimeoutMs: 2_000,
      clockSkewMs: 5_000,
    });
    let podBRuns = 0;
    const remote = simulateRemotePod(redis, "join-behind", {
      clockOffsetMs: -5_000,
      finishAfterMs: 50,
      announceDelayMs: 5,
      data: "shared-from-remote",
    });

    await sleep(10);
    // Starter on podB starts waiting on remote pod
    const p1 = podB.dedupe("join-behind", async () => {
      podBRuns++;
      return "local-1";
    });
    await sleep(10);
    // Local joiner on podB joins while remote pod is still running (mine <= settled.seq)
    const p2 = podB.dedupe("join-behind", async () => {
      podBRuns++;
      return "local-2";
    });

    expect(await Promise.all([p1, p2])).toEqual(["shared-from-remote", "shared-from-remote"]);
    await remote;
    expect(podBRuns).toBe(0);
  });

  it("predatesCall() rejects a local joiner whose arrival > settled.seq even when remote clock is ahead", async () => {
    const redis = createFakeRedis({ eval: true });
    const podB = new RedisDistributedCoalescer({ redis, pollIntervalMs: 3, waitTimeoutMs: 2_000 });
    const remote = simulateRemotePod(redis, "join-late", {
      clockOffsetMs: 60_000,
      finishAfterMs: 30,
      announceDelayMs: 50,
      data: "old-remote",
    });

    await sleep(10);
    // Starter arrives BEFORE remote finishes (seq = 1)
    const starter = podB.dedupe("join-late", async () => "fresh-starter");

    await remote; // remote has now finished and read seq = 1, announce still delayed 50ms
    await sleep(10);
    // Late local joiner joins podB's in-flight wait AFTER remote finished (mine = 2 > settled.seq = 1)
    const lateJoiner = podB.dedupe("join-late", async () => "fresh-late");

    expect(await starter).toBe("old-remote");
    expect(await lateJoiner).toBe("fresh-late");
  });

  it("falls back to calledAt + clockSkewMs in usable() and predatesCall() when arrival sequencing is unavailable", async () => {
    // 1) usable() fallback when counter is unavailable: behind-clock is refused
    {
      const redis = createFakeRedis({ eval: false, incr: false, pexpire: false, xx: true });
      const local = new RedisDistributedCoalescer({ redis, pollIntervalMs: 3, waitTimeoutMs: 2_000 });
      const remote = simulateRemotePod(redis, "no-seq", {
        clockOffsetMs: -300,
        finishAfterMs: 40,
        announceDelayMs: 5,
        counts: false,
      });
      await sleep(10);
      expect(await local.dedupe("no-seq", async () => "fresh")).toBe("fresh");
      await remote;
    }

    // 2) predatesCall() fallback when counter is unavailable: local joiner checks settled.at <= calledAt + clockSkewMs
    {
      const redis = createFakeRedis({ eval: false, incr: false, pexpire: false, xx: true });
      const podB = new RedisDistributedCoalescer({
        redis,
        pollIntervalMs: 3,
        waitTimeoutMs: 2_000,
        clockSkewMs: 0,
      });
      const remote = simulateRemotePod(redis, "no-seq-join", {
        clockOffsetMs: 0,
        finishAfterMs: 30,
        announceDelayMs: 50,
        counts: false,
        data: "remote",
      });
      await sleep(10);
      const starter = podB.dedupe("no-seq-join", async () => "fresh-starter");
      await remote; // finishedAt <= lateJoiner.calledAt
      await sleep(10);
      const lateJoiner = podB.dedupe("no-seq-join", async () => "fresh-late");
      expect(await starter).toBe("remote");
      expect(await lateJoiner).toBe("fresh-late");
    }
  });
});

// ───────────────────────────────────────────────────────────────────────────
// #5c: Synchronous serialization in execute()
// ───────────────────────────────────────────────────────────────────────────

describe("#5c: Synchronous serialization in execute()", () => {
  it("prevents post-return caller mutations (including adding circular refs) from corrupting remote pods", async () => {
    // Give Redis latency so background announce runs AFTER podA.dedupe() resolves to caller
    const redis = createFakeRedis({ eval: true, latencyMs: 10 });
    const opts = { redis, pollIntervalMs: 5, waitTimeoutMs: 2_000 };
    const podA = new RedisDistributedCoalescer(opts);
    const podB = new RedisDistributedCoalescer(opts);

    let runs = 0;
    const fn = async () => {
      runs++;
      await sleep(40);
      return { items: ["a", "b"], count: 2 } as { items: string[]; count: number; self?: unknown };
    };

    const pA = podA.dedupe("mut", fn);
    await sleep(15);
    const pB = podB.dedupe("mut", fn);

    // Immediately mutate the returned object on the winning pod in the very next microtask
    const resA = await pA;
    resA.items.push("CORRUPTED");
    resA.count = 999;
    resA.self = resA; // would throw in JSON.stringify if announce serialized lazily!

    const resB = await pB;
    expect(runs).toBe(1);
    expect(resB).toEqual({ items: ["a", "b"], count: 2 });
  });

  it("preserves unmutated snapshot in :latest when resultReuseMs > 0", async () => {
    const redis = createFakeRedis({ eval: true, latencyMs: 5 });
    const podA = new RedisDistributedCoalescer({ redis, resultReuseMs: 500, pollIntervalMs: 5 });
    const podB = new RedisDistributedCoalescer({ redis, resultReuseMs: 500, pollIntervalMs: 5 });

    const resA = await podA.dedupe("reuse-mut", async () => ({ list: [1, 2] }));
    resA.list.push(999);

    const resB = await podB.dedupe("reuse-mut", async () => ({ list: [0] }));
    expect(resB).toEqual({ list: [1, 2] });
  });

  it("handles non-JSON-serializable results gracefully locally while informing remote pods", async () => {
    const redis = createFakeRedis({ eval: true });
    const opts = { redis, pollIntervalMs: 5, waitTimeoutMs: 2_000, resultReuseMs: 500 };
    const podA = new RedisDistributedCoalescer(opts);
    const podB = new RedisDistributedCoalescer(opts);

    const pA = podA.dedupe("bigint", async () => {
      await sleep(30);
      return { id: 42n };
    });
    await sleep(10);
    const pB = podB.dedupe("bigint", async () => ({ id: 0n }));

    expect(await pA).toEqual({ id: 42n });
    await expect(pB).rejects.toThrow(/not JSON-serialisable/);
    // :latest was NOT poisoned with an error payload
    expect(await redis.get("coalesce:bigint:latest")).toBeNull();
  });

  it("serializes undefined results cleanly across remote pods and :latest reuse", async () => {
    const redis = createFakeRedis({ eval: true });
    const opts = { redis, pollIntervalMs: 5, waitTimeoutMs: 2_000, resultReuseMs: 500 };
    const podA = new RedisDistributedCoalescer(opts);
    const podB = new RedisDistributedCoalescer(opts);
    const podC = new RedisDistributedCoalescer(opts);

    let runs = 0;
    const fn = async (): Promise<undefined> => {
      runs++;
      await sleep(30);
      return undefined;
    };

    const pA = podA.dedupe("undef", fn);
    await sleep(10);
    const pB = podB.dedupe("undef", fn);
    expect(await Promise.all([pA, pB])).toEqual([undefined, undefined]);
    expect(runs).toBe(1);

    // Subsequent pod reuses :latest and also receives undefined without re-running
    expect(await podC.dedupe("undef", fn)).toBeUndefined();
    expect(runs).toBe(1);
  });
});

// ───────────────────────────────────────────────────────────────────────────
// #5d: ensureRenewable() transient errors & :latest write ordering
// ───────────────────────────────────────────────────────────────────────────

describe("#5d: ensureRenewable() and :latest write ordering", () => {
  it("ensureRenewable() does NOT cache transient transport errors and recovers once Redis is reachable", async () => {
    const redis = createFakeRedis({ eval: false, pexpire: false, xx: true });
    const origSet = redis.set.bind(redis);
    let failCount = 2;
    redis.set = async (k, v, m, d, flag) => {
      if (failCount > 0) {
        failCount--;
        throw new Error("ECONNRESET");
      }
      return flag === "NX" ? origSet(k, v, m, d, "NX") : origSet(k, v, m, d, "XX");
    };

    const pod = new RedisDistributedCoalescer({ redis, pollIntervalMs: 5 });

    // Transient failures propagate the real transport error, NOT "cannot renew a lock"
    await expect(pod.dedupe("k1", async () => "a")).rejects.toThrow("ECONNRESET");
    await expect(pod.dedupe("k2", async () => "b")).rejects.toThrow("ECONNRESET");

    // Once Redis recovers, probe succeeds and dedupe works normally
    expect(await pod.dedupe("k3", async () => "recovered")).toBe("recovered");
  });

  it("ensureRenewable() still rejects permanently when set() genuinely ignores XX", async () => {
    const redis = createFakeRedis({ eval: false, pexpire: false, xx: false });
    const pod = new RedisDistributedCoalescer({ redis, pollIntervalMs: 5 });

    await expect(pod.dedupe("k1", async () => 1)).rejects.toThrow(/cannot renew a lock/);
    await expect(pod.dedupe("k2", async () => 2)).rejects.toThrow(/allowNonRenewableLocks/);
  });

  it("updates existing :latest entries via SET XX (refreshing value and TTL) and creates via SET NX when absent", async () => {
    const redis = createFakeRedis({ eval: true });
    const pod = new RedisDistributedCoalescer({ redis, resultReuseMs: 300, pollIntervalMs: 5 });

    // Case 1: :latest absent -> created directly via SET NX (no blind SET XX overwrite race)
    const setXXBeforeCreate = redis.calls.setXX;
    const res1 = await pod.dedupe("lat", async () => "v1");
    expect(res1).toBe("v1");
    expect(redis.calls.setXX).toBe(setXXBeforeCreate);
    expect(redis.calls.setNX).toBeGreaterThanOrEqual(2); // lock NX + latest NX
    expect(JSON.parse((await redis.get("coalesce:lat:latest"))!).data).toBe("v1");

    // Case 2: :latest already exists with an older entry while an execution is running -> XX refreshes it!
    redis.store.delete("coalesce:lat:latest"); // allow dedupe to start executing
    const setXXBefore = redis.calls.setXX;
    const res2 = await pod.dedupe("lat", async () => {
      // Simulate an older flight's :latest entry appearing before we finish
      const older = JSON.stringify({
        type: "success",
        id: "older-flight",
        at: Date.now() - 1_000,
        seq: 1,
        data: "stale-v1",
      });
      redis.store.set("coalesce:lat:latest", { v: older, exp: Date.now() + 20 });
      await sleep(5);
      return "fresh-v2";
    });

    expect(res2).toBe("fresh-v2");
    expect(redis.calls.setXX).toBeGreaterThan(setXXBefore);
    const updatedEntry = redis.store.get("coalesce:lat:latest")!;
    expect(JSON.parse(updatedEntry.v).data).toBe("fresh-v2");
    // TTL was refreshed close to 300ms (well beyond the 20ms remaining on the old entry)
    expect(updatedEntry.exp - Date.now()).toBeGreaterThan(150);
  });

  it("respects monotonic sequence and timestamp guards when writing :latest", async () => {
    // 1) Sequence guard: never overwrite a higher seq even if our wall clock is newer
    {
      const redis = createFakeRedis({ eval: true });
      const pod = new RedisDistributedCoalescer({ redis, resultReuseMs: 500, pollIntervalMs: 5 });

      await redis.set("coalesce:mono-seq:seq", "0", "PX", 5000, "NX");
      await pod.dedupe("mono-seq", async () => {
        // Newer flight (seq: 100) already committed :latest before this older flight finishes
        const newer = JSON.stringify({
          type: "success",
          id: "newer-flight",
          at: Date.now() - 5_000,
          seq: 100,
          data: "newer-value",
        });
        redis.store.set("coalesce:mono-seq:latest", { v: newer, exp: Date.now() + 500 });
        return "older-value";
      });

      expect(JSON.parse((await redis.get("coalesce:mono-seq:latest"))!).data).toBe("newer-value");
    }

    // 2) Timestamp guard (no arrival counter): never overwrite a newer timestamp
    {
      const redis = createFakeRedis({ eval: false, incr: false, pexpire: false, xx: true });
      const pod = new RedisDistributedCoalescer({ redis, resultReuseMs: 500, pollIntervalMs: 5 });

      await pod.dedupe("mono-ts", async () => {
        const newer = JSON.stringify({
          type: "success",
          id: "newer-flight",
          at: Date.now() + 5_000,
          data: "newer-ts-value",
        });
        redis.store.set("coalesce:mono-ts:latest", { v: newer, exp: Date.now() + 500 });
        return "older-ts-value";
      });

      expect(JSON.parse((await redis.get("coalesce:mono-ts:latest"))!).data).toBe("newer-ts-value");
    }
  });

  it("calls noteSettled() strictly AFTER awaiting the :latest write", async () => {
    const redis = createFakeRedis({ eval: true });
    const origSet = redis.set.bind(redis);
    const events: string[] = [];

    redis.set = async (k, v, m, d, flag) => {
      if (k.endsWith(":latest") && flag === "NX") {
        events.push("latest-write-start");
        await sleep(30);
        const res = await origSet(k, v, m, d, flag);
        events.push("latest-write-done");
        return res;
      }
      return flag === "NX" ? origSet(k, v, m, d, "NX") : origSet(k, v, m, d, "XX");
    };

    const podA = new RedisDistributedCoalescer({ redis, resultReuseMs: 500, pollIntervalMs: 5 });
    const podB = new RedisDistributedCoalescer({ redis, resultReuseMs: 500, pollIntervalMs: 5 });

    const origNoteSettled = (podA as any).noteSettled.bind(podA);
    (podA as any).noteSettled = (...args: unknown[]) => {
      events.push("noteSettled");
      // :latest MUST already be visible in Redis when noteSettled runs
      expect(redis.store.has("coalesce:order:latest")).toBe(true);
      return origNoteSettled(...args);
    };

    let runs = 0;
    const fn = async () => {
      runs++;
      return "value-1";
    };

    expect(await podA.dedupe("order", fn)).toBe("value-1");
    expect(events).toEqual(["latest-write-start", "latest-write-done", "noteSettled"]);

    // An immediate follow-up call on another pod (or locally) sees :latest right away
    expect(await podB.dedupe("order", fn)).toBe("value-1");
    expect(runs).toBe(1);
  });
});

// ───────────────────────────────────────────────────────────────────────────
// #19: sharedArrival skip, ref-counted subscribe, and async close()
// ───────────────────────────────────────────────────────────────────────────

describe("#19: sharedArrival skip, ref-counted subscribe, and async close()", () => {
  it("skips sharedArrival() when localExecuting.has(key) (0 extra Redis arrival round-trips)", async () => {
    const redis = createFakeRedis({ eval: true });
    const pod = new RedisDistributedCoalescer({ redis, pollIntervalMs: 5 });

    let runs = 0;
    let releaseFn!: () => void;
    let enteredFn!: () => void;
    const fnEntered = new Promise<void>((r) => (enteredFn = r));
    const fnGate = new Promise<void>((r) => (releaseFn = r));

    const starter = pod.dedupe("hot", async () => {
      runs++;
      enteredFn();
      await fnGate;
      return "computed";
    });

    // Wait until fn() is actively executing locally (localExecuting.has("hot") === true)
    await fnEntered;
    const arrivalCallsBeforeFollowers = redis.calls.evalIncr;
    expect(arrivalCallsBeforeFollowers).toBe(1);

    // Burst of 50 local followers join while fn() is executing locally
    const followers = Array.from({ length: 50 }, () =>
      pod.dedupe("hot", async () => {
        runs++;
        return "should-not-run";
      })
    );
    await sleep(10);
    // ZERO additional arrival round-trips to Redis!
    expect(redis.calls.evalIncr).toBe(arrivalCallsBeforeFollowers);

    releaseFn();
    const results = await Promise.all([starter, ...followers]);
    expect(runs).toBe(1);
    expect(new Set(results)).toEqual(new Set(["computed"]));
    expect(redis.calls.evalIncr).toBe(1);
  });

  it("still takes sharedArrival() for local joiners when waiting on a remote pod", async () => {
    const redis = createFakeRedis({ eval: true });
    const podB = new RedisDistributedCoalescer({ redis, pollIntervalMs: 5, waitTimeoutMs: 2_000 });
    const remote = simulateRemotePod(redis, "remote-hot", {
      clockOffsetMs: 0,
      finishAfterMs: 50,
      announceDelayMs: 5,
    });

    await sleep(5);
    const p1 = podB.dedupe("remote-hot", async () => "local");
    await sleep(10); // podB is waiting on remote, NOT locally executing
    const beforeJoin = redis.calls.evalIncr;
    const p2 = podB.dedupe("remote-hot", async () => "local");

    expect(await Promise.all([p1, p2])).toEqual(["remote result", "remote result"]);
    await remote;
    expect(redis.calls.evalIncr).toBeGreaterThan(beforeJoin);
  });

  it("calls subRedis.subscribe(channel) ONLY on refs 0->1 and unsubscribe on 1->0, handling concurrent races", async () => {
    const redis = createFakeRedis({ eval: true });
    let releaseSub!: () => void;
    let subGate = new Promise<void>((r) => (releaseSub = r));
    const origSub = redis.subscribe.bind(redis);
    const origUnsub = redis.unsubscribe.bind(redis);
    const order: string[] = [];

    redis.subscribe = async (ch) => {
      order.push(`sub-start:${ch}`);
      await subGate;
      const r = await origSub(ch);
      order.push(`sub-done:${ch}`);
      return r;
    };

    const pod = new RedisDistributedCoalescer({ redis, pollIntervalMs: 5 });

    // 3 concurrent listen() calls on the same channel while 0->1 subscribe is still in flight
    const p1 = (pod as any).listen("ch:1");
    const p2 = (pod as any).listen("ch:1");
    const p3 = (pod as any).listen("ch:1");

    // subRedis.subscribe was invoked ONLY ONCE (refs: 0 -> 1)
    expect(redis.calls.subscribe).toBe(0); // origSub hasn't run yet because subGate is held
    expect(order).toEqual(["sub-start:ch:1"]);

    releaseSub();
    const [s1, s2, s3] = await Promise.all([p1, p2, p3]);
    expect(redis.calls.subscribe).toBe(1);
    expect(redis.calls.unsubscribe).toBe(0);
    expect(redis.listeners).toHaveLength(1);

    // All 3 receive messages
    await redis.publish("ch:1", "hello");
    expect(await Promise.all([s1.next(50), s2.next(50), s3.next(50)])).toEqual(["hello", "hello", "hello"]);

    // 3 -> 2 and 2 -> 1 do NOT unsubscribe
    s1.close();
    s2.close();
    expect(redis.calls.unsubscribe).toBe(0);
    expect(redis.subscribed.has("ch:1")).toBe(true);

    // Remaining subscriber still receives messages
    await redis.publish("ch:1", "still-here");
    expect(await s3.next(50)).toBe("still-here");

    // Now test concurrent 1 -> 0 unsubscribe racing with immediate 0 -> 1 subscribe
    let releaseUnsub!: () => void;
    const unsubGate = new Promise<void>((r) => (releaseUnsub = r));
    subGate = Promise.resolve();
    redis.unsubscribe = async (ch) => {
      order.push(`unsub-start:${ch}`);
      await unsubGate;
      const r = await origUnsub(ch);
      order.push(`unsub-done:${ch}`);
      return r;
    };

    // 1 -> 0 starts unsubscribe
    s3.close();
    expect(order[order.length - 1]).toBe("unsub-start:ch:1");

    // Immediately re-subscribe (0 -> 1) while unsubscribe is still in flight!
    const p4 = (pod as any).listen("ch:1");
    const p5 = (pod as any).listen("ch:1");
    await sleep(5);
    // New subscribe MUST NOT start until in-flight unsubscribe completes
    expect(order.filter((e) => e === "sub-start:ch:1")).toHaveLength(1);

    releaseUnsub();
    const [s4, s5] = await Promise.all([p4, p5]);
    expect(order).toEqual([
      "sub-start:ch:1",
      "sub-done:ch:1",
      "unsub-start:ch:1",
      "unsub-done:ch:1",
      "sub-start:ch:1",
      "sub-done:ch:1",
    ]);
    expect(redis.calls.subscribe).toBe(2);
    expect(redis.calls.unsubscribe).toBe(1);
    expect(redis.subscribed.has("ch:1")).toBe(true);

    // Delivered messages work on the re-subscribed channel
    await redis.publish("ch:1", "after-resub");
    expect(await Promise.all([s4.next(50), s5.next(50)])).toEqual(["after-resub", "after-resub"]);

    redis.unsubscribe = origUnsub;
    s4.close();
    s5.close();
    await sleep(5);
    expect(redis.calls.unsubscribe).toBe(2);
    expect(redis.listeners).toHaveLength(0);
  });

  it("cleans up cleanly if subRedis.subscribe() rejects with concurrent waiters", async () => {
    const redis = createFakeRedis({ eval: true });
    const origSub = redis.subscribe.bind(redis);
    let shouldFail = true;
    redis.subscribe = async (ch) => {
      await sleep(10);
      if (shouldFail) throw new Error("sub failed");
      return origSub(ch);
    };

    const pod = new RedisDistributedCoalescer({ redis, pollIntervalMs: 5 });
    const [r1, r2] = await Promise.allSettled([(pod as any).listen("ch:err"), (pod as any).listen("ch:err")]);
    expect(r1.status).toBe("rejected");
    expect(r2.status).toBe("rejected");
    expect(redis.calls.unsubscribe).toBe(0);
    expect(redis.listeners).toHaveLength(0);

    // Retry succeeds after transient subscribe failure
    shouldFail = false;
    const s = await (pod as any).listen("ch:err");
    expect(redis.calls.subscribe).toBe(1);
    s.close();
    await sleep(0);
    expect(redis.calls.unsubscribe).toBe(1);
    expect(redis.listeners).toHaveLength(0);
  });

  it("close() unsubscribes, removes listeners, and closes ONLY owned subscriberRedis (quit / close / disconnect)", async () => {
    // 1) Owned duplicate with quit()
    {
      const main = createFakeRedis({ eval: true });
      const dup = createFakeRedis({ eval: true });
      main.quit = vi.fn(async () => "OK");
      main.close = vi.fn();
      main.disconnect = vi.fn();
      dup.quit = vi.fn(async () => "OK");
      main.duplicate = () => dup;

      const pod = new RedisDistributedCoalescer({ redis: main, pollIntervalMs: 5 });
      await (pod as any).listen("ch:owned-quit");
      expect(dup.listeners).toHaveLength(1);
      expect(dup.subscribed.has("ch:owned-quit")).toBe(true);

      await pod.close();
      await pod.close(); // idempotent

      expect(dup.subscribed.size).toBe(0);
      expect(dup.calls.unsubscribe).toBe(1);
      expect(dup.listeners).toHaveLength(0);
      expect(dup.quit).toHaveBeenCalledTimes(1);
      // User-supplied main redis is NEVER closed
      expect(main.quit).not.toHaveBeenCalled();
      expect(main.close).not.toHaveBeenCalled();
      expect(main.disconnect).not.toHaveBeenCalled();
    }

    // 2) Owned duplicate with close() only (like RespRedis)
    {
      const main = createFakeRedis({ eval: true });
      const dup = createFakeRedis({ eval: true });
      dup.close = vi.fn();
      main.duplicate = () => dup;

      const pod = new RedisDistributedCoalescer({ redis: main });
      await pod.close();
      expect(dup.close).toHaveBeenCalledTimes(1);
    }

    // 3) Owned duplicate with disconnect() fallback when quit() rejects
    {
      const main = createFakeRedis({ eval: true });
      const dup = createFakeRedis({ eval: true });
      dup.quit = vi.fn(async () => {
        throw new Error("Connection is closed");
      });
      dup.disconnect = vi.fn();
      main.duplicate = () => dup;

      const pod = new RedisDistributedCoalescer({ redis: main });
      await pod.close();
      expect(dup.quit).toHaveBeenCalledTimes(1);
      expect(dup.disconnect).toHaveBeenCalledTimes(1);
    }

    // 4) User-supplied subscriberRedis is NOT closed, only unsubscribed & listeners removed
    {
      const main = createFakeRedis({ eval: true });
      const userSub = createFakeRedis({ eval: true });
      main.quit = vi.fn(async () => "OK");
      userSub.quit = vi.fn(async () => "OK");
      userSub.close = vi.fn();
      userSub.disconnect = vi.fn();

      const pod = new RedisDistributedCoalescer({ redis: main, subscriberRedis: userSub });
      await (pod as any).listen("ch:user-sub");
      expect(userSub.subscribed.has("ch:user-sub")).toBe(true);
      expect(userSub.listeners).toHaveLength(1);

      await pod.close();

      expect(userSub.subscribed.size).toBe(0);
      expect(userSub.calls.unsubscribe).toBe(1);
      expect(userSub.listeners).toHaveLength(0);
      expect(userSub.quit).not.toHaveBeenCalled();
      expect(userSub.close).not.toHaveBeenCalled();
      expect(userSub.disconnect).not.toHaveBeenCalled();
      expect(main.quit).not.toHaveBeenCalled();
    }

    // 5) Shared main redis (no duplicate, no subscriberRedis) is NOT closed
    {
      const main = createFakeRedis({ eval: true });
      main.quit = vi.fn(async () => "OK");
      main.close = vi.fn();
      main.disconnect = vi.fn();

      const pod = new RedisDistributedCoalescer({ redis: main });
      await (pod as any).listen("ch:shared-main");
      await pod.close();

      expect(main.subscribed.size).toBe(0);
      expect(main.listeners).toHaveLength(0);
      expect(main.quit).not.toHaveBeenCalled();
      expect(main.close).not.toHaveBeenCalled();
      expect(main.disconnect).not.toHaveBeenCalled();
    }

    // 6) close() while a subscribe(channel) is in flight awaits it, unsubscribes, then quits
    {
      const main = createFakeRedis({ eval: true });
      const dup = createFakeRedis({ eval: true });
      const events: string[] = [];
      let releaseSub!: () => void;
      const subGate = new Promise<void>((r) => (releaseSub = r));
      const origSub = dup.subscribe.bind(dup);
      const origUnsub = dup.unsubscribe.bind(dup);
      dup.subscribe = async (ch) => {
        events.push("sub-start");
        await subGate;
        const r = await origSub(ch);
        events.push("sub-done");
        return r;
      };
      dup.unsubscribe = async (ch) => {
        events.push("unsub");
        return origUnsub(ch);
      };
      dup.quit = vi.fn(async () => {
        events.push("quit");
        return "OK";
      });
      main.duplicate = () => dup;

      const pod = new RedisDistributedCoalescer({ redis: main });
      const listenP = (pod as any).listen("ch:inflight");
      listenP.catch(() => {});
      const closeP = pod.close();

      await sleep(10);
      expect(events).toEqual(["sub-start"]);
      releaseSub();

      await closeP;
      await expect(listenP).rejects.toThrow(/closed/);
      expect(events).toEqual(["sub-start", "sub-done", "unsub", "quit"]);
      expect(dup.subscribed.size).toBe(0);
      expect(dup.listeners).toHaveLength(0);
    }
  });

  it("close() rejects an in-flight waiting dedupe() promptly without busy-spinning Redis", async () => {
    const redis = createFakeRedis({ eval: true });
    let getCalls = 0;
    const origGet = redis.get.bind(redis);
    redis.get = async (k) => {
      getCalls++;
      return origGet(k);
    };

    const podA = new RedisDistributedCoalescer({ redis, pollIntervalMs: 50, waitTimeoutMs: 15_000 });
    const podB = new RedisDistributedCoalescer({ redis, pollIntervalMs: 50, waitTimeoutMs: 15_000 });

    let releaseA!: () => void;
    const gateA = new Promise<void>((r) => (releaseA = r));
    const pA = podA.dedupe("spin-key", async () => {
      await gateA;
      return "from-A";
    });
    await sleep(15);

    const pB = podB.dedupe("spin-key", async () => "from-B");
    pB.catch(() => {});
    await sleep(15); // podB is now subscribed and waiting in sub.next()

    const t0 = Date.now();
    await podB.close();
    await expect(pB).rejects.toThrow(/closed/);
    expect(Date.now() - t0).toBeLessThan(150);

    const setNXAfterClose = redis.calls.setNX;
    const getAfterClose = getCalls;
    await sleep(40);
    // Zero busy-spin Redis calls after close()
    expect(redis.calls.setNX).toBe(setNXAfterClose);
    expect(getCalls).toBe(getAfterClose);

    releaseA();
    expect(await pA).toBe("from-A");
    await podA.close();
  });

  it("close() swallows synchronous throws from an owned subscriberRedis's close() / disconnect()", async () => {
    // 1) Owned duplicate whose close() throws synchronously
    {
      const main = createFakeRedis({ eval: true });
      const dup = createFakeRedis({ eval: true });
      dup.close = vi.fn(() => {
        throw new Error("sync close failure");
      });
      main.duplicate = () => dup;

      const pod = new RedisDistributedCoalescer({ redis: main });
      await expect(pod.close()).resolves.toBeUndefined();
      expect(dup.close).toHaveBeenCalledTimes(1);
    }

    // 2) Owned duplicate whose disconnect() throws synchronously (including fallback after quit() throws)
    {
      const main = createFakeRedis({ eval: true });
      const dup = createFakeRedis({ eval: true });
      dup.quit = vi.fn(() => {
        throw new Error("sync quit failure");
      });
      dup.disconnect = vi.fn(() => {
        throw new Error("sync disconnect failure");
      });
      main.duplicate = () => dup;

      const pod = new RedisDistributedCoalescer({ redis: main });
      await expect(pod.close()).resolves.toBeUndefined();
      expect(dup.quit).toHaveBeenCalledTimes(1);
      expect(dup.disconnect).toHaveBeenCalledTimes(1);
    }

    // 3) Owned duplicate with only disconnect() throwing synchronously
    {
      const main = createFakeRedis({ eval: true });
      const dup = createFakeRedis({ eval: true });
      dup.disconnect = vi.fn(() => {
        throw new Error("sync disconnect failure");
      });
      main.duplicate = () => dup;

      const pod = new RedisDistributedCoalescer({ redis: main });
      await expect(pod.close()).resolves.toBeUndefined();
      expect(dup.disconnect).toHaveBeenCalledTimes(1);
    }
  });

  it("clears localExecuting on flight abort so subsequent remote waits still take sharedArrival and ignore abandoned noteSettled", async () => {
    const redis = createFakeRedis({ eval: true });
    const podA = new RedisDistributedCoalescer({
      redis,
      pollIntervalMs: 3,
      waitTimeoutMs: 2_000,
    });

    // Flight 1 enters execute() with an fn that ignores signal abort and settles later
    let entered1!: () => void;
    let resolve1!: (v: string) => void;
    const fn1Entered = new Promise<void>((r) => (entered1 = r));
    const fn1Done = new Promise<string>((r) => (resolve1 = r));
    const ac1 = new AbortController();

    const f1 = podA.dedupe(
      "abort-key",
      async () => {
        entered1();
        return fn1Done;
      },
      { signal: ac1.signal }
    );
    f1.catch(() => {});
    await fn1Entered;

    // Abort Caller 1: localCoalescer evicts "abort-key" and localExecuting must clear immediately
    ac1.abort();
    await expect(f1).rejects.toThrow(/aborted/i);

    // Clear Flight 1's lock so a remote pod holds the lock with a -5000ms behind clock
    redis.store.delete("coalesce:abort-key:lock");
    const remote = simulateRemotePod(redis, "abort-key", {
      clockOffsetMs: -5_000,
      finishAfterMs: 60,
      announceDelayMs: 5,
      data: "remote-fresh",
    });
    await sleep(10);

    let flight2Runs = 0;
    const f2Starter = podA.dedupe("abort-key", async () => {
      flight2Runs++;
      return "local-2";
    });
    await sleep(10);
    // Local joiner J2 joins Flight 2 while Flight 1's fn1 is STILL unsettled!
    const beforeJoin = redis.calls.evalIncr;
    const f2Joiner = podA.dedupe("abort-key", async () => {
      flight2Runs++;
      return "local-joiner";
    });
    await sleep(10);
    // J2 MUST have taken a sharedArrival (localExecuting was cleared on Flight 1 abort)
    expect(redis.calls.evalIncr).toBeGreaterThan(beforeJoin);

    // Abandoned Flight 1 settles while Flight 2 is active: must NOT clobber lastSettled
    resolve1("abandoned-1");
    await sleep(5);

    expect(await Promise.all([f2Starter, f2Joiner])).toEqual(["remote-fresh", "remote-fresh"]);
    await remote;
    expect(flight2Runs).toBe(0);
    await podA.close();
  });

  it("dedupe() after close() (and close() racing during handshake) rejects without mutating Redis or returning :latest", async () => {
    // 1) dedupe() after close() with resultReuseMs > 0 and pre-existing :latest
    {
      const redis = createFakeRedis({ eval: true });
      redis.store.set("coalesce:post-close:latest", {
        v: JSON.stringify({ type: "success", id: "prev", at: Date.now(), seq: 1, data: "cached-val" }),
        exp: Date.now() + 5_000,
      });
      const pod = new RedisDistributedCoalescer({ redis, resultReuseMs: 5_000, pollIntervalMs: 5 });
      await pod.close();

      let getCalls = 0;
      const origGet = redis.get.bind(redis);
      redis.get = async (k) => {
        getCalls++;
        return origGet(k);
      };
      const evalBefore = redis.calls.eval;
      const setNXBefore = redis.calls.setNX;

      let fnRuns = 0;
      await expect(pod.dedupe("post-close", async () => (++fnRuns, "fresh"))).rejects.toThrow(/closed/);
      expect(fnRuns).toBe(0);
      expect(redis.calls.eval).toBe(evalBefore);
      expect(redis.calls.setNX).toBe(setNXBefore);
      expect(getCalls).toBe(0);
      expect(redis.store.has("coalesce:post-close:seq")).toBe(false);
    }

    // 2) dedupe() after close() with resultReuseMs = 0 also performs zero Redis ops
    {
      const redis = createFakeRedis({ eval: true });
      const pod = new RedisDistributedCoalescer({ redis, resultReuseMs: 0, pollIntervalMs: 5 });
      await pod.close();

      const evalBefore = redis.calls.eval;
      const setNXBefore = redis.calls.setNX;
      await expect(pod.dedupe("post-close-0", async () => "fresh")).rejects.toThrow(/closed/);
      expect(redis.calls.eval).toBe(evalBefore);
      expect(redis.calls.setNX).toBe(setNXBefore);
      expect(redis.store.has("coalesce:post-close-0:seq")).toBe(false);
    }

    // 3) close() racing during takeArrival() rejects instead of returning :latest
    {
      const redis = createFakeRedis({ eval: true });
      redis.store.set("coalesce:race-close:latest", {
        v: JSON.stringify({ type: "success", id: "prev", at: Date.now(), seq: 1, data: "cached-val" }),
        exp: Date.now() + 5_000,
      });
      const origEval = redis.eval!;
      let releaseEval!: () => void;
      let evalEntered!: () => void;
      const evalStarted = new Promise<void>((r) => (evalEntered = r));
      const evalGate = new Promise<void>((r) => (releaseEval = r));
      redis.eval = async (script, n, ...args) => {
        evalEntered();
        await evalGate;
        return origEval(script, n, ...args);
      };

      const pod = new RedisDistributedCoalescer({ redis, resultReuseMs: 5_000, pollIntervalMs: 5 });
      const p = pod.dedupe("race-close", async () => "fresh");
      p.catch(() => {});
      await evalStarted;

      const closeP = pod.close();
      releaseEval();
      await closeP;
      await expect(p).rejects.toThrow(/closed/);
    }
  });
});

describe("distributed execution boundaries", () => {
  it("checks invalidation triggered by a cache predicate before publishing a reusable value", async () => {
    const redis = createFakeRedis();
    const pod = new RedisDistributedCoalescer({ redis, resultReuseMs: 5000, ttl: 5000 });
    try {
      const value = await pod.dedupe("changed", () => "old", {
        shouldCache() {
          pod.getLocalCoalescer().invalidate("changed");
          return true;
        },
      });
      expect(value).toBe("old");
      expect(pod.getLocalCoalescer().hasCached("changed")).toBe(false);
      expect(await redis.get("coalesce:changed:latest")).toBeNull();
      expect(await pod.dedupe("changed", () => "new")).toBe("new");
    } finally {
      await pod.close();
    }
  });

  it("honors a throwing cache predicate on both the elected pod and Redis", async () => {
    const redis = createFakeRedis();
    const shouldCache = vi.fn(() => true).mockImplementationOnce(() => { throw Error("no cache"); });
    const pod = new RedisDistributedCoalescer({ redis, resultReuseMs: 5000, ttl: 5000, shouldCache });
    try {
      expect(await pod.dedupe("veto", () => "first")).toBe("first");
      expect(await redis.get("coalesce:veto:latest")).toBeNull();
      expect(pod.getLocalCoalescer().hasCached("veto")).toBe(false);
      expect(await pod.dedupe("veto", () => "second")).toBe("second");
      expect(pod.getLocalCoalescer().hasCached("veto")).toBe(true);
    } finally {
      await pod.close();
    }
  });

  it("aborts an active origin on close and never publishes its late result", async () => {
    const redis = createFakeRedis();
    const pod = new RedisDistributedCoalescer({ redis, resultReuseMs: 1_000, ttl: 1_000 });
    const start = Promise.withResolvers<AbortSignal>();
    const gate = Promise.withResolvers<number>();
    const result = pod.dedupe("active", (signal) => {
      start.resolve(signal);
      return gate.promise;
    });
    const settled = Promise.allSettled([result]);
    const signal = await start.promise;
    await pod.close();
    expect(signal.aborted).toBe(true);
    expect(await redis.get("coalesce:active:lock")).toBeNull();
    expect((await settled)[0]).toMatchObject({ status: "rejected", reason: { message: expect.stringMatching(/closed/) } });
    gate.resolve(7);
    await sleep(5);
    expect(await redis.get("coalesce:active:latest")).toBeNull();
    expect(pod.getLocalCoalescer().hasCached("active")).toBe(false);
    expect([...redis.store.keys()].some((k) => k.startsWith("coalesce:active:result:"))).toBe(false);
  });

  it("does not publish partial success after all callers leave, even when the origin ignores abort", async () => {
    const redis = createFakeRedis();
    const pod = new RedisDistributedCoalescer({ redis, resultReuseMs: 500 });
    const ac = new AbortController();
    const start = Promise.withResolvers<void>();
    const gate = Promise.withResolvers<number>();
    const call = pod.dedupe("ignored", () => {
      start.resolve();
      return gate.promise;
    }, { signal: ac.signal });
    await start.promise;
    ac.abort();
    await expect(call).rejects.toMatchObject({ name: "AbortError" });
    await vi.waitFor(async () => expect(await redis.get("coalesce:ignored:lock")).toBeNull(), { interval: 5, timeout: 200 });
    const next = await pod.dedupe("ignored", () => 8);
    gate.resolve(3);
    await pod.close();
    expect(next).toBe(8);
    expect(JSON.parse((await redis.get("coalesce:ignored:latest"))!).data).toBe(8);
  });

  it("does not trip an origin breaker or retry when Redis coordination fails", async () => {
    const redis = createFakeRedis();
    const set = redis.set.bind(redis);
    const lockAttempt = vi.spyOn(redis, "set").mockRejectedValueOnce(new Error("Redis offline"));
    const fn = vi.fn(() => "ok");
    const pod = new RedisDistributedCoalescer({
      redis, circuitBreaker: { failureThreshold: 1 }, retry: { attempts: 3 },
    });
    await expect(pod.dedupe("redis-outage", fn)).rejects.toThrow("Redis offline");
    expect(lockAttempt).toHaveBeenCalledTimes(1);
    redis.set = set;
    await expect(pod.dedupe("service", fn)).resolves.toBe("ok");
    expect(fn).toHaveBeenCalledTimes(1);
    await pod.close();
  });

  it("counts only terminal origin failures towards the distributed breaker", async () => {
    const redis = createFakeRedis();
    const pod = new RedisDistributedCoalescer({ redis, circuitBreaker: { failureThreshold: 1 } });
    const fn = vi.fn().mockRejectedValueOnce(new Error("first")).mockResolvedValueOnce("ok");
    await expect(pod.dedupe("first", fn, { retry: { attempts: 2, backoffMs: 0 } })).resolves.toBe("ok");
    expect(fn).toHaveBeenCalledTimes(2);
    await expect(pod.dedupe("second", () => Promise.reject(new Error("second")))).rejects.toThrow("second");
    await expect(pod.dedupe("third", fn)).rejects.toMatchObject({ name: "CircuitBreakerOpenError" });
    expect(fn).toHaveBeenCalledTimes(2);
    await pod.close();
  });

  it("does not publish or cache a lease loser's result before its first renewal tick", async () => {
    const redis = createFakeRedis();
    const pod = new RedisDistributedCoalescer({ redis, resultReuseMs: 500, ttl: 1_000 });
    const stale = pod.dedupe("lost", async () => {
      redis.store.set("coalesce:lost:lock", { v: "new-owner", exp: Date.now() + 5_000 });
      return "old";
    });
    expect(await stale).toBe("old"); // the original caller may use its own result
    expect(pod.getLocalCoalescer().hasCached("lost")).toBe(false);
    await pod.close();
    expect(await redis.get("coalesce:lost:latest")).toBeNull();
    expect(await redis.get("coalesce:lost:lock")).toBe("new-owner");
    expect([...redis.store.keys()].some((k) => k.startsWith("coalesce:lost:result:"))).toBe(false);
  });

  it("processes a corrupt :latest and respects a joining caller's cache veto", async () => {
    const redis = createFakeRedis();
    const pod = new RedisDistributedCoalescer({ redis, resultReuseMs: 1_000 });
    await redis.set("coalesce:veto:latest", "invalid", "PX", 1_000, "NX");
    const fn = vi.fn(() => "fresh");
    expect(await Promise.all([
      pod.dedupe("veto", fn), pod.dedupe("veto", fn, { shouldCache: () => false }),
    ])).toEqual(["fresh", "fresh"]);
    expect(fn).toHaveBeenCalledTimes(1);
    expect(await redis.get("coalesce:veto:latest")).toBe("invalid");
    await pod.close();
  });

  it("shares safe error descriptions for unprintable errors and unsupported top-level JSON values", async () => {
    const redis = createFakeRedis();
    const pod = new RedisDistributedCoalescer({ redis, resultReuseMs: 500 });
    const thrown = Object.defineProperty(new Error(), "name", { get: () => { throw new Error("getter"); } });
    const values = [Symbol("x"), () => 1, { toJSON: () => undefined }];
    for (const [i, value] of values.entries()) {
      expect(await pod.dedupe("value-" + i, () => value)).toBe(value);
    }
    await expect(pod.dedupe("error", () => Promise.reject(thrown))).rejects.toBe(thrown);
    await pod.close();
    const payloads = [...redis.store].filter(([k]) => k.includes(":result:")).map(([, entry]) => JSON.parse(entry.v));
    expect(payloads).toHaveLength(4);
    expect(payloads.every((p) => p.type === "error")).toBe(true);
    expect([...redis.store.keys()].every((k) => !k.endsWith(":latest") && !k.endsWith(":lock"))).toBe(true);
  });
});

describe("Redis coordination during handoff", () => {
  it("joins an active successor after the original NX-only lock expires", async () => {
    const redis = createFakeRedis({ eval: false, xx: false });
    const opts = { redis, allowNonRenewableLocks: true, pollIntervalMs: 5, waitTimeoutMs: 1_000 };
    const pods = [1, 2, 3].map(() => new RedisDistributedCoalescer(opts));
    expect(await pods[0].dedupe("handoff", () => 1)).toBe(1);
    await pods[0].close();
    const gate = Promise.withResolvers<void>();
    const entered = Promise.withResolvers<void>();
    let calls = 0;
    const next = async () => {
      const result = ++calls;
      entered.resolve();
      await gate.promise;
      return result;
    };
    const second = pods[1].dedupe("handoff", next);
    await entered.promise;
    redis.store.delete("coalesce:handoff:lock"); // The original lease expires before its successor.
    const subscriptions = redis.calls.subscribe;
    const third = pods[2].dedupe("handoff", next);
    await vi.waitFor(() => expect(calls > 1 || redis.calls.subscribe > subscriptions).toBe(true), {
      interval: 5, timeout: 300,
    });
    gate.resolve();
    expect(await Promise.all([second, third])).toEqual([1, 1]);
    expect(calls).toBe(1);
    await Promise.all(pods.map((p) => p.close()));
  });

  it("does not run a stale fallback for a local caller joining a finished remote error", async () => {
    const redis = createFakeRedis();
    await redis.set("coalesce:late-error:lock", "remote", "PX", 2_000, "NX");
    const pod = new RedisDistributedCoalescer({ redis, pollIntervalMs: 10 });
    const fallback = vi.fn(async () => "stale");
    const fn = vi.fn(() => "fresh");
    const first = pod.dedupe("late-error", fn);
    const rejected = expect(first).rejects.toThrow("remote error");
    await vi.waitFor(() => expect(redis.calls.subscribe).toBe(1), { interval: 5 });
    const seq = Number(await redis.get("coalesce:late-error:seq"));
    const late = pod.dedupe("late-error", fn, { fallback });
    await vi.waitFor(() => expect(redis.calls.evalIncr).toBeGreaterThan(1), { interval: 5 });
    const raw = JSON.stringify({ id: "remote", type: "error", seq, at: Date.now(), message: "remote error" });
    await redis.set("coalesce:late-error:result:remote", raw, "PX", 2_000, "NX");
    redis.store.delete("coalesce:late-error:lock");
    await redis.publish("coalesce:pub:late-error", raw);
    await rejected;
    expect(await late).toBe("fresh");
    expect(fallback).not.toHaveBeenCalled();
    expect(fn).toHaveBeenCalledTimes(1);
    await pod.close();
  });
});

describe("Redis arrival resets", () => {
  it.each([1, 500])("refuses a stale completion at old sequence %i after a counter reset", async (oldSeq) => {
    const redis = createFakeRedis();
    const pod = new RedisDistributedCoalescer({ redis, pollIntervalMs: 10, waitTimeoutMs: 1_000 });
    await redis.set("coalesce:reset:lock", "previous", "PX", 1_000, "NX");
    const raw = JSON.stringify({
      type: "success", id: "previous", at: Date.now() + 10_000,
      startSeq: oldSeq, seq: oldSeq, data: "stale",
    });
    // The remote completed on a fast clock and its counter disappeared
    // before this pod took its own number (1).
    const fn = vi.fn(() => "fresh");
    const result = pod.dedupe("reset", fn);
    await vi.waitFor(() => expect(redis.calls.subscribe).toBe(1), { interval: 5 });
    await redis.set("coalesce:reset:result:previous", raw, "PX", 1_000, "NX");
    redis.store.delete("coalesce:reset:lock");
    await redis.publish("coalesce:pub:reset", raw);
    expect(await result).toBe("fresh");
    expect(fn).toHaveBeenCalledTimes(1);
    await pod.close();
  });
});

describe("distributed shutdown", () => {
  it("drains an acquisition in progress and gives back the lock before close resolves", async () => {
    const redis = createFakeRedis();
    const acquired = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const set = redis.set.bind(redis);
    redis.set = async (key, value, mode, ttl, flag) => {
      const result = flag === "NX" ? await set(key, value, mode, ttl, "NX") : await set(key, value, mode, ttl, "XX");
      if (key.endsWith(":lock")) {
        acquired.resolve();
        await release.promise;
      }
      return result;
    };
    const pod = new RedisDistributedCoalescer({ redis });
    const fn = vi.fn(() => "unexpected");
    const call = pod.dedupe("closing", fn);
    const rejected = expect(call).rejects.toThrow(/closed/);
    await acquired.promise;
    const closing = pod.close();
    await sleep(5);
    release.resolve();
    await closing;
    expect(redis.store.has("coalesce:closing:lock")).toBe(false);
    expect(fn).not.toHaveBeenCalled();
    await rejected;
  });

  it("honors the wait deadline during a stalled subscription and can then close", async () => {
    const redis = createFakeRedis();
    const blocked = Promise.withResolvers<unknown>();
    redis.subscribe = () => blocked.promise;
    await redis.set("coalesce:stalled:lock", "other", "PX", 5_000, "NX");
    const pod = new RedisDistributedCoalescer({ redis, waitTimeoutMs: 30 });
    const fn = vi.fn();
    await expect(pod.dedupe("stalled", fn)).rejects.toThrow(/timed out/);
    expect(fn).not.toHaveBeenCalled();
    expect(redis.listeners).toHaveLength(0);
    try {
      expect(await Promise.race([pod.close().then(() => "closed"), sleep(200)])).toBe("closed");
    } finally {
      blocked.resolve("OK");
    }
    await vi.waitFor(() => expect(redis.calls.unsubscribe).toBe(1), { interval: 5 });
  });
});

describe("Redis work across awaited commands", () => {
  it("recovers the holder's result when the owner releases during SUBSCRIBE", async () => {
    const redis = createFakeRedis();
    const a = new RedisDistributedCoalescer({ redis });
    const b = new RedisDistributedCoalescer({ redis });
    const start = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const first = a.dedupe("sub-race", async () => {
      start.resolve();
      await release.promise;
      return "elected";
    });
    await start.promise;
    const subscribe = redis.subscribe.bind(redis);
    redis.subscribe = async (channel) => {
      release.resolve();
      await first;
      await a.close();
      return subscribe(channel);
    };
    const duplicate = vi.fn(() => "duplicate");
    expect(await b.dedupe("sub-race", duplicate)).toBe("elected");
    expect(duplicate).not.toHaveBeenCalled();
    await b.close();
  });

  it.each(["late veto", "invalidation"])("checks %s after the last awaited :latest read", async (kind) => {
    const redis = createFakeRedis();
    const pod = new RedisDistributedCoalescer({ redis, resultReuseMs: 500 });
    const read = redis.get.bind(redis);
    const writing = Promise.withResolvers<void>();
    const proceed = Promise.withResolvers<void>();
    let reads = 0;
    redis.get = async (k) => {
      if (k.endsWith(":latest") && ++reads === 3) {
        writing.resolve();
        await proceed.promise;
      }
      return read(k);
    };
    const fn = vi.fn(() => "fresh");
    const leader = pod.dedupe("late-veto", fn);
    await writing.promise;
    const joiner = kind === "late veto"
      ? pod.dedupe("late-veto", fn, { shouldCache: () => false })
      : undefined;
    if (!joiner) pod.getLocalCoalescer().invalidate("late-veto");
    proceed.resolve();
    expect(await leader).toBe("fresh");
    if (joiner) expect(await joiner).toBe("fresh");
    expect(fn).toHaveBeenCalledTimes(1);
    await pod.close();
    expect(await redis.get("coalesce:late-veto:latest")).toBeNull();
  });

  it.each(["replacement", "timeout"])("does not retry after lease %s", async (mode) => {
    const redis = createFakeRedis();
    const pod = new RedisDistributedCoalescer({
      redis, maxLockHoldMs: mode === "timeout" ? 10 : 1_000,
      retry: {
        attempts: 3, backoffMs: 25, jitter: false,
        onRetry: () => {
          if (mode === "replacement") {
            redis.store.set("coalesce:lost-retry:lock", { v: "new", exp: Date.now() + 5_000 });
          }
        },
      },
    });
    const fn = vi.fn().mockRejectedValueOnce(new Error("transient")).mockResolvedValue("stale");
    await expect(pod.dedupe("lost-retry", fn)).rejects.toThrow(/lease/);
    expect(fn).toHaveBeenCalledTimes(1);
    await pod.close();
    expect([...redis.store.keys()].some((k) => k.includes(":result:"))).toBe(false);
  });
});

describe("Redis follower and announcement cleanup", () => {
  it.each(["timeout", "close"])("interrupts a pending GET on %s while subscribed", async (mode) => {
    const redis = createFakeRedis();
    await redis.set("coalesce:blocked:lock", "remote", "PX", 5_000, "NX");
    const read = redis.get.bind(redis);
    const pending = Promise.withResolvers<void>();
    const gate = Promise.withResolvers<string | null>();
    redis.get = async (key) => {
      if (key.includes(":done:")) {
        pending.resolve();
        return gate.promise;
      }
      return read(key);
    };
    const pod = new RedisDistributedCoalescer({ redis, waitTimeoutMs: mode === "timeout" ? 50 : 5_000 });
    const fn = vi.fn();
    const rejection = expect(pod.dedupe("blocked", fn)).rejects.toThrow(mode === "timeout" ? /timed out/ : /closed/);
    await pending.promise;
    if (mode === "close") await pod.close();
    await rejection;
    gate.resolve(null);
    expect(fn).not.toHaveBeenCalled();
    expect(redis.listeners.length).toBe(0);
    await pod.close();
  });

  it("releases the lease even if instanceof throws when formatting the error", async () => {
    const redis = createFakeRedis();
    const pod = new RedisDistributedCoalescer({ redis });
    const { revoke, proxy } = Proxy.revocable({}, {});
    revoke();
    const result = await pod.dedupe("proxy", () => { throw proxy; }).catch((err) => err === proxy);
    expect(result).toBe(true);
    await pod.close();
    expect(await redis.get("coalesce:proxy:lock")).toBeNull();
    const message = [...redis.store].find(([k]) => k.includes(":result:"))?.[1].v;
    expect(JSON.parse(message!)).toMatchObject({ type: "error", message: "Unknown error" });
  });

  it("shares a vetoed result with current remote followers without storing it in their local caches", async () => {
    const redis = createFakeRedis();
    const a = new RedisDistributedCoalescer({ redis });
    const b = new RedisDistributedCoalescer({ redis, ttl: 10_000 });
    const started = Promise.withResolvers<void>();
    const finish = Promise.withResolvers<string>();
    const first = a.dedupe("private", () => {
      started.resolve();
      return finish.promise;
    }, { shouldCache: () => false });
    await started.promise;
    const duplicate = vi.fn(() => "duplicate");
    const second = b.dedupe("private", duplicate);
    await vi.waitFor(() => expect(redis.calls.subscribe).toBe(1), { interval: 5 });
    finish.resolve("shared");
    expect(await Promise.all([first, second])).toEqual(["shared", "shared"]);
    expect(duplicate).not.toHaveBeenCalled();
    expect(b.getLocalCoalescer().hasCached("private")).toBe(false);
    await Promise.all([a.close(), b.close()]);
  });
});

describe("nonrenewable lock lifetime", () => {
  it("uses the still-held original lease when XX cannot extend it", async () => {
    const redis = createFakeRedis({ eval: false, xx: false });
    const opts = { redis, allowNonRenewableLocks: true, lockTimeoutMs: 300, pollIntervalMs: 5 };
    const a = new RedisDistributedCoalescer(opts);
    const b = new RedisDistributedCoalescer(opts);
    const entered = Promise.withResolvers<void>();
    const done = Promise.withResolvers<void>();
    const first = a.dedupe("slow-nx", async () => {
      entered.resolve();
      await done.promise;
      return "first";
    });
    await entered.promise;
    const duplicate = vi.fn(() => "duplicate");
    const second = b.dedupe("slow-nx", duplicate);
    await vi.waitFor(() => expect(redis.calls.setXX).toBeGreaterThan(0), { interval: 5 });
    done.resolve();
    expect(await Promise.all([first, second])).toEqual(["first", "first"]);
    expect(duplicate).not.toHaveBeenCalled();
    await Promise.all([a.close(), b.close()]);
  });
});

describe("distributed local admission and freshness", () => {
  it("releases the Redis lease on abort but keeps a local slot until ignored work settles", async () => {
    const redis = createFakeRedis();
    const pod = new RedisDistributedCoalescer({ redis, maxInflight: 1, overflow: "queue" });
    const controller = new AbortController();
    const start = Promise.withResolvers<void>();
    const finish = Promise.withResolvers<string>();
    const ignored = pod.dedupe("ignored", () => {
      start.resolve();
      return finish.promise;
    }, { signal: controller.signal });
    await start.promise;
    controller.abort();
    await expect(ignored).rejects.toMatchObject({ name: "AbortError" });
    const fn = vi.fn(() => "later");
    const queued = pod.dedupe("next", fn);
    await vi.waitFor(() => expect(redis.store.has("coalesce:ignored:lock")).toBe(false), { interval: 5 });
    await sleep(0); // Allow the lease release and queue drain microtasks to run.
    expect(fn).not.toHaveBeenCalled();
    expect(pod.getLocalCoalescer().queueSize).toBe(1);
    finish.resolve("discarded");
    expect(await queued).toBe("later");
    expect(fn).toHaveBeenCalledTimes(1);
    await pod.close();
  });

  it("keeps the freshness check for local joiners when a shared result vetoes reuse", async () => {
    const redis = createFakeRedis();
    const pod = new RedisDistributedCoalescer({ redis, resultReuseMs: 5_000 });
    await redis.set("coalesce:private:lock", "remote", "PX", 1_000, "NX");
    const fn = vi.fn(() => "new");
    const first = pod.dedupe("private", fn);
    await vi.waitFor(() => expect(redis.calls.subscribe).toBe(1), { interval: 5 });
    const seq = Number(await redis.get("coalesce:private:seq"));
    const raw = JSON.stringify({ type: "success", id: "remote", seq, at: Date.now(), data: "old", cacheable: false });
    const second = pod.dedupe("private", fn);
    await vi.waitFor(() => expect(redis.calls.evalIncr).toBeGreaterThan(1), { interval: 5 });
    await redis.set("coalesce:private:result:remote", raw, "PX", 1_000, "NX");
    redis.store.delete("coalesce:private:lock");
    await redis.publish("coalesce:pub:private", raw);
    expect(await Promise.all([first, second])).toEqual(["old", "new"]);
    expect(fn).toHaveBeenCalledTimes(1);
    await pod.close();
  });
});

describe("distributed caller boundaries", () => {
  it("recovers from a synchronous throw in the renewability probe", async () => {
    const redis = createFakeRedis({ eval: false });
    const set = redis.set.bind(redis);
    let failed = false;
    redis.set = (key, value, mode, ttl, flag) => {
      if (!failed) { failed = true; throw Error("transient"); }
      return flag === "NX" ? set(key, value, mode, ttl, flag) : set(key, value, mode, ttl, flag);
    };
    const pod = new RedisDistributedCoalescer({ redis });
    try {
      await expect(pod.dedupe("one", () => 1)).rejects.toThrow("transient");
      expect(await pod.dedupe("two", () => 2)).toBe(2);
    } finally { await pod.close(); }
  });

  it("drops a channel after a late subscribe rejection", async () => {
    const redis = createFakeRedis();
    await redis.set("coalesce:late-sub:lock", "other", "PX", 5000, "NX");
    const sub = Promise.withResolvers<string>();
    redis.subscribe = () => sub.promise;
    const pod = new RedisDistributedCoalescer({ redis, waitTimeoutMs: 50 });
    try {
      await expect(pod.dedupe("late-sub", () => 1)).rejects.toThrow(/timed out/);
      sub.reject(Error("late"));
      await sleep(0);
      expect((pod as any).channels.size).toBe(0);
    } finally { await pod.close(); }
  });

  it("uses the local completion tick before a delayed lease check when reuse is vetoed", async () => {
    const redis = createFakeRedis();
    const get = redis.get.bind(redis);
    const checking = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
    let runs = 0;
    redis.get = async key => {
      if (key.endsWith(":lock") && runs === 1) { checking.resolve(); await release.promise; }
      return get(key);
    };
    const pod = new RedisDistributedCoalescer({ redis, ttl: 1000, shouldCache: () => false });
    try {
      const read = () => pod.dedupe("late-check", () => ++runs);
      const a = read();
      await checking.promise;
      const b = read();
      release.resolve();
      expect(await Promise.all([a, b])).toEqual([1, 2]);
      expect(runs).toBe(2);
    } finally { release.resolve(); await pod.close(); }
  });

  it.each(["abort", "timeout", "close"])("settles a local joiner during a stalled arrival on %s", async mode => {
    const redis = createFakeRedis();
    const evalCommand = redis.eval!.bind(redis);
    const stalled = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
    redis.eval = async (script, n, ...args) => {
      if (script.includes('"incr"') && redis.calls.evalIncr === 1) {
        stalled.resolve();
        await release.promise;
      }
      return evalCommand(script, n, ...args);
    };
    const pod = new RedisDistributedCoalescer({ redis, pollIntervalMs: 5, waitTimeoutMs: 150 });
    await redis.set("coalesce:join:lock", "remote", "PX", 5000, "NX");
    try {
      const first = pod.dedupe("join", () => "unexpected");
      await vi.waitFor(() => expect(redis.calls.subscribe).toBe(1), { interval: 5 });
      const ctrl = new AbortController();
      const second = pod.dedupe("join", () => "unexpected", { signal: ctrl.signal });
      await stalled.promise;
      const seq = Number(await redis.get("coalesce:join:seq"));
      const raw = JSON.stringify({ type: "success", id: "remote", seq, at: Date.now(), data: "shared" });
      await redis.publish("coalesce:pub:join", raw);
      expect(await first).toBe("shared");
      if (mode === "abort") ctrl.abort();
      if (mode === "close") await pod.close();
      const result = await Promise.race([
        second.catch((e: Error) => e.message),
        sleep(350).then(() => "still waiting"),
      ]);
      expect(result).toMatch(mode === "abort" ? /abort/i : mode === "timeout" ? /timed out/i : /clos/i);
    } finally { release.resolve(); await pod.close(); }
  });

  it("runs a same-key nested operation under the existing lease", async () => {
    const redis = createFakeRedis();
    const pod = new RedisDistributedCoalescer({ redis, waitTimeoutMs: 80 });
    const nested = vi.fn(() => "inner");
    try {
      expect(await pod.dedupe("k", () => pod.dedupe("k", nested))).toBe("inner");
      expect(nested).toHaveBeenCalledOnce();
      expect(redis.calls.evalIncr).toBe(1);
    } finally { await pod.close(); }
  });

  it("allows fallback for an origin AbortError but aborts a caller awaiting its own fallback", async () => {
    const redis = createFakeRedis();
    const pod = new RedisDistributedCoalescer({ redis });
    const ctrl = new AbortController();
    try {
      expect(await pod.dedupe("abort", () => { throw new DOMException("origin", "AbortError"); },
        { fallback: () => "recovered" })).toBe("recovered");
      const entered = Promise.withResolvers<void>(), release = Promise.withResolvers<string>();
      const result = pod.dedupe<string>("fallback", () => { throw Error("failed"); }, {
        signal: ctrl.signal, fallback: () => { entered.resolve(); return release.promise; },
      });
      await entered.promise;
      ctrl.abort();
      release.resolve("late");
      await expect(result).rejects.toMatchObject({ name: "AbortError" });
    } finally { await pod.close(); }
  });
});

describe("Redis election deadlines and first-attempt ownership", () => {
  for (const reply of ["denied", "granted", "replaced", "rejected"]) {
    it(`times out a subscribed waiter before a late ${reply} SET reply`, async () => {
      vi.useFakeTimers();
      const redis = createFakeRedis();
      const key = "coalesce:slow-election:lock";
      const release = Promise.withResolvers<void>();
      const original = redis.set.bind(redis);
      const run = vi.fn(() => "unexpected");
      let requests = 0;
      const pod = new RedisDistributedCoalescer({ redis, waitTimeoutMs: 40, pollIntervalMs: 4 });
      try {
        await original(key, "peer", "PX", 5000, "NX");
        redis.set = async (k, v, mode, ttl, flag) => {
          if (flag === "XX") return original(k, v, mode, ttl, flag);
          if (k !== key || ++requests !== 2) return original(k, v, mode, ttl, flag);
          if (reply !== "denied") redis.store.delete(key);
          const response = await original(k, v, mode, ttl, flag);
          await release.promise;
          if (reply === "rejected") throw new Error("connection lost");
          return response;
        };
        const settled = vi.fn();
        const call = pod.dedupe("slow-election", run).then(settled, settled);
        await vi.advanceTimersByTimeAsync(5);
        expect(requests).toBe(2);
        expect(redis.subscribed.size).toBe(1);
        await vi.advanceTimersByTimeAsync(35);
        expect(settled).toHaveBeenCalledWith(expect.objectContaining({ message: expect.stringMatching(/timed out/) }));
        expect(redis.subscribed.size).toBe(0);
        expect(pod.getLocalCoalescer().size).toBe(0);
        if (reply === "replaced") redis.store.set(key, { v: "new", exp: Date.now() + 5000 });
        release.resolve();
        await vi.advanceTimersByTimeAsync(1);
        await call;
        expect(run).not.toHaveBeenCalled();
        expect(settled).toHaveBeenCalledTimes(1);
        if (reply === "granted") expect(await redis.get(key)).toBeNull();
        if (reply === "denied") expect(await redis.get(key)).toBe("peer");
        if (reply === "replaced") expect(await redis.get(key)).toBe("new");
        // An unacknowledged write has unknown ownership and expires by TTL.
        if (reply === "rejected") {
          await vi.advanceTimersByTimeAsync(10_001);
          expect(await redis.get(key)).toBeNull();
        }
      } finally {
        release.resolve();
        await pod.close();
        vi.useRealTimers();
      }
    });
  }

  it("applies the same deadline to slot discovery on SET-only adapters", async () => {
    vi.useFakeTimers();
    const redis = createFakeRedis({ eval: false, xx: false });
    const release = Promise.withResolvers<string | null>();
    const get = redis.get.bind(redis);
    redis.get = key => key.endsWith(":next:2") ? release.promise : get(key);
    const pod = new RedisDistributedCoalescer({ redis, waitTimeoutMs: 30, allowNonRenewableLocks: true });
    const origin = vi.fn(() => 1);
    try {
      const settled = vi.fn();
      const read = pod.dedupe("slots", origin).then(settled, settled);
      await vi.advanceTimersByTimeAsync(30);
      expect(settled).toHaveBeenCalledWith(expect.objectContaining({ message: expect.stringMatching(/timed out/) }));
      release.resolve(null);
      await read;
      expect(redis.calls.setNX).toBe(0);
      expect(origin).not.toHaveBeenCalled();
    } finally {
      release.resolve(null);
      await pod.close();
      vi.useRealTimers();
    }
  });

  it("keeps an admitted origin running beyond the Redis wait budget", async () => {
    vi.useFakeTimers();
    const redis = createFakeRedis();
    const client = new RedisDistributedCoalescer({ redis, waitTimeoutMs: 30, lockTimeoutMs: 500 });
    const finish = Promise.withResolvers<string>();
    const origin = vi.fn(() => finish.promise);
    try {
      const call = client.dedupe("admitted", origin);
      await vi.advanceTimersByTimeAsync(60);
      expect(origin).toHaveBeenCalledOnce();
      expect(await redis.get("coalesce:admitted:lock")).not.toBeNull();
      finish.resolve("finished");
      expect(await call).toBe("finished");
    } finally {
      finish.resolve("finished");
      await client.close();
      vi.useRealTimers();
    }
  });

  for (const point of ["grant", "reuse lookup", "verification", "replacement"]) {
    it(`joins the successor when ownership changes before first dispatch during ${point}`, async () => {
      vi.useFakeTimers();
      const redis = createFakeRedis();
      const key = "coalesce:delayed:lock";
      const release = Promise.withResolvers<void>();
      const original = redis.set.bind(redis), get = redis.get.bind(redis);
      const origin = vi.fn(() => "obsolete");
      const options = { redis, ttl: 500, waitTimeoutMs: 300, pollIntervalMs: 5,
        resultReuseMs: point === "reuse lookup" ? 500 : 0, lockTimeoutMs: 30 };
      const first = new RedisDistributedCoalescer(options);
      const second = new RedisDistributedCoalescer(options);
      const finish = Promise.withResolvers<string>();
      const winner = vi.fn(() => finish.promise);
      let sets = 0, reads = 0;
      try {
        redis.set = async (k, v, mode, ttl, flag) => {
          if (flag === "XX") return original(k, v, mode, ttl, flag);
          const response = await original(k, v, mode, ttl, flag);
          if (k === key && ++sets === 1 && (point === "grant" || point === "replacement")) await release.promise;
          return response;
        };
        redis.get = async k => {
          const response = await get(k);
          if (point === "reuse lookup" && k.endsWith(":latest") && ++reads === 2) await release.promise;
          if (point === "verification" && k === key && ++reads === 1) await release.promise;
          return response;
        };
        const a = first.dedupe("delayed", origin);
        await vi.advanceTimersByTimeAsync(0);
        expect(await get(key)).not.toBeNull();
        if (point === "replacement") redis.store.delete(key);
        else await vi.advanceTimersByTimeAsync(31);
        expect(await get(key)).toBeNull();
        const b = second.dedupe("delayed", winner);
        await vi.advanceTimersByTimeAsync(0);
        const successor = await get(key);
        expect(successor).not.toBeNull();
        expect(winner).toHaveBeenCalledTimes(1);
        release.resolve();
        await vi.advanceTimersByTimeAsync(1);
        expect(await get(key)).toBe(successor);
        expect(origin).not.toHaveBeenCalled();
        finish.resolve("current");
        await vi.advanceTimersByTimeAsync(6);
        expect(await Promise.all([a, b])).toEqual(["current", "current"]);
        expect(await first.dedupe("delayed", origin)).toBe("current");
        expect(origin).not.toHaveBeenCalled();
        expect(winner).toHaveBeenCalledTimes(1);
        expect(await get(key)).toBeNull();
      } finally {
        release.resolve();
        finish.resolve("current");
        await vi.advanceTimersByTimeAsync(310);
        await Promise.all([first.close(), second.close()]);
        vi.useRealTimers();
      }
    });
  }
});

describe("lease time consumed by Redis replies", () => {
  for (const lua of [true, false]) {
    it(`refreshes or reacquires a late verified grant before the first callback (eval=${lua})`, async () => {
      vi.useFakeTimers();
      const redis = createFakeRedis({ eval: lua, del: true, pexpire: true });
      const opts = { redis, lockTimeoutMs: 1200, waitTimeoutMs: 2700, pollIntervalMs: 35, resultReuseMs: 6000 };
      const a = new RedisDistributedCoalescer(opts), b = new RedisDistributedCoalescer(opts);
      const key = "coalesce:margin:lock";
      const get = redis.get.bind(redis);
      const release = Promise.withResolvers<void>(), finish = Promise.withResolvers<string>();
      let held = false;
      redis.get = async k => {
        const reply = await get(k);
        if (k === key && !held) {
          held = true;
          await release.promise;
        }
        return reply;
      };
      const margins: number[] = [];
      const run = vi.fn(() => {
        margins.push(redis.store.get(key)!.exp - Date.now());
        return finish.promise;
      });
      const duplicate = vi.fn(() => "second");
      try {
        const first = a.dedupe("margin", run);
        await vi.advanceTimersByTimeAsync(1023);
        const initial = await get(key);
        expect(held).toBe(true);
        expect(run).not.toHaveBeenCalled();
        expect(redis.store.get(key)!.exp - Date.now()).toBe(177);
        release.resolve();
        await vi.advanceTimersByTimeAsync(300);
        const token = await get(key);
        const other = b.dedupe("margin", duplicate);
        await vi.advanceTimersByTimeAsync(200);
        finish.resolve("first");
        await vi.advanceTimersByTimeAsync(40);
        expect(await Promise.all([first, other])).toEqual(["first", "first"]);
        expect(run).toHaveBeenCalledOnce();
        expect(duplicate).not.toHaveBeenCalled();
        expect(margins[0]).toBeGreaterThan(400);
        expect(token).toBeTruthy();
        if (lua) expect(token).toBe(initial);
        else expect(token).not.toBe(initial);
        expect(JSON.parse((await get("coalesce:margin:latest"))!)).toMatchObject({ id: token, data: "first" });
      } finally {
        release.resolve();
        finish.resolve("first");
        await vi.advanceTimersByTimeAsync(2800);
        await Promise.all([a.close(), b.close()]);
        vi.useRealTimers();
      }
    });
  }

  for (const action of ["timeout", "successor", "delayed reply"]) {
    it(`does not dispatch under a late grant when atomic admission encounters ${action}`, async () => {
      vi.useFakeTimers();
      const redis = createFakeRedis();
      const key = "coalesce:admission:lock";
      const client = new RedisDistributedCoalescer({ redis, lockTimeoutMs: 300, waitTimeoutMs: 500 });
      const get = redis.get.bind(redis), evaluate = redis.eval!;
      const release = Promise.withResolvers<void>(), ack = Promise.withResolvers<void>();
      const run = vi.fn(() => redis.store.get(key)?.v);
      let first = true, renewal = false;
      redis.get = async k => {
        const reply = await get(k);
        if (first && k === key) {
          first = false;
          await release.promise;
        }
        return reply;
      };
      redis.eval = async (script, n, ...args) => {
        if (args[0] !== key || !script.includes("pexpire")) return evaluate(script, n, ...args);
        renewal = true;
        const reply = await evaluate(script, n, ...args);
        await ack.promise;
        return reply;
      };
      try {
        const result = client.dedupe("admission", run).catch(error => error);
        await vi.advanceTimersByTimeAsync(240);
        const initial = await get(key);
        expect(initial).toBeTruthy();
        if (action === "successor") redis.store.set(key, { v: "other", exp: Date.now() + 2000 });
        release.resolve();
        await vi.advanceTimersByTimeAsync(action === "timeout" ? 265 : 115);
        expect(renewal).toBe(true);
        expect(run).not.toHaveBeenCalled();
        if (action === "timeout") expect(await result).toMatchObject({ message: expect.stringMatching(/timed out/) });
        ack.resolve();
        await vi.advanceTimersByTimeAsync(200);
        if (action === "delayed reply") {
          const dispatched = await result;
          expect(dispatched).toBeTruthy();
          expect(dispatched).not.toBe(initial);
          expect(run).toHaveBeenCalledOnce();
        } else {
          expect(await result).toMatchObject({ message: expect.stringMatching(/timed out/) });
          expect(await get(key)).toBe(action === "successor" ? "other" : null);
          expect(run).not.toHaveBeenCalled();
        }
      } finally {
        release.resolve();
        ack.resolve();
        await vi.advanceTimersByTimeAsync(501);
        await client.close();
        vi.useRealTimers();
      }
    });
  }

  for (const pexpire of [true, false]) {
    it(`leaves a successor alone when the fallback renewal GET crosses expiry (pexpire=${pexpire})`, async () => {
      vi.useFakeTimers();
      const redis = createFakeRedis({ eval: false, pexpire, del: true });
      const pod = new RedisDistributedCoalescer({ redis, lockTimeoutMs: 300 });
      const key = "coalesce:renew:lock", get = redis.get.bind(redis);
      const release = Promise.withResolvers<void>(), finish = Promise.withResolvers<string>();
      let started = false, held = false;
      redis.get = async k => {
        const reply = await get(k);
        if (k === key && started && !held) {
          held = true;
          await release.promise;
        }
        return reply;
      };
      try {
        const first = pod.dedupe("renew", () => {
          started = true;
          return finish.promise;
        });
        await vi.advanceTimersByTimeAsync(301);
        expect(held).toBe(true);
        expect(await redis.set(key, "peer", "PX", 2000, "NX")).toBe("OK");
        const expires = redis.store.get(key)!.exp;
        release.resolve();
        await vi.advanceTimersByTimeAsync(1);
        finish.resolve("local");
        expect(await first).toBe("local");
        await pod.close();
        expect(redis.store.get(key)).toEqual({ v: "peer", exp: expires });
      } finally {
        release.resolve();
        finish.resolve("local");
        await pod.close();
        vi.useRealTimers();
      }
    });
  }

  for (const method of ["del", "xx", "pexpire"]) {
    it(`drops an expired cleanup observation before fallback ${method}`, async () => {
      vi.useFakeTimers();
      const redis = createFakeRedis({ eval: false, del: method === "del", xx: method !== "pexpire", pexpire: true });
      const pod = new RedisDistributedCoalescer({ redis, lockTimeoutMs: 700, waitTimeoutMs: 150 });
      const key = "coalesce:late-cleanup:lock";
      const set = redis.set.bind(redis), get = redis.get.bind(redis);
      const grant = Promise.withResolvers<void>(), read = Promise.withResolvers<void>();
      const run = vi.fn(() => "stale");
      let observed: string | null = null, reads = 0;
      redis.set = async (k, v, mode, ttl, flag) => {
        if (flag === "XX") return set(k, v, mode, ttl, flag);
        const reply = await set(k, v, mode, ttl, flag);
        if (k === key) await grant.promise;
        return reply;
      };
      redis.get = async k => {
        const reply = await get(k);
        if (k === key && ++reads === (method === "pexpire" ? 2 : 1)) {
          observed = reply;
          await read.promise;
        }
        return reply;
      };
      try {
        const outcome = pod.dedupe("late-cleanup", run).catch(e => e);
        await vi.advanceTimersByTimeAsync(151);
        expect(await outcome).toMatchObject({ message: expect.stringMatching(/timed out/) });
        grant.resolve();
        await vi.advanceTimersByTimeAsync(1);
        expect(observed).toBeTruthy();
        await vi.advanceTimersByTimeAsync(550);
        expect(await set(key, "successor", "PX", 2200, "NX")).toBe("OK");
        const expires = redis.store.get(key)!.exp;
        read.resolve();
        await vi.advanceTimersByTimeAsync(8);
        expect(await get(key)).toBe("successor");
        expect(redis.store.get(key)!.exp).toBe(expires);
        expect(run).not.toHaveBeenCalled();
      } finally {
        grant.resolve();
        read.resolve();
        await pod.close();
        vi.useRealTimers();
      }
    });
  }
});
