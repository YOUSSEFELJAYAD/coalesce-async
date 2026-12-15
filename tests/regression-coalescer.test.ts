/**
 * Regression tests for src/coalescer.ts fixes:
 * - #1 (Decision 1A): CoalescerContext.background on SWR revalidation vs foreground
 * - #3a: scopeOwner resolution to enclosing "mutate" frame in mutateFrom() & dedupeFrom()
 * - #3b: runAhead serialization across aheadOf(key), invalidation before mine.done,
 *        and dispatchAfterMutations() / dedupeStream() waiting on non-dependent runAhead
 * - #3c: detached CALL frames in nestedCall(), enclosing(), and dependsOn()
 * - #7 & #8: QueueWaiter.aborted blocking fallback(), leader promotion in enqueue() leave(),
 *            and leak-free settledOrRecheck(target, signal) across wait sites
 * - #9: invalidatePattern() /s dotAll + streamInflight, direct() & re-entrant dedupeFrom()
 *       signal racing + inFrame() tracking, and Decision 3A maxEntries semantics
 */
import { describe, it, expect, vi } from "vitest";
import { Coalescer, LruCache } from "../src/index.js";

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));
const within = <T>(p: Promise<T>, ms = 1500): Promise<T> =>
  Promise.race([p, sleep(ms).then(() => Promise.reject(new Error(`did not settle within ${ms}ms`)))]);

/** Load Coalescer with AsyncLocalStorage disabled to test syncFrame + handle paths. */
async function loadWithoutAsyncContext(): Promise<typeof Coalescer> {
  const proc = process as unknown as { getBuiltinModule?: (id: string) => unknown };
  const original = proc.getBuiltinModule;
  proc.getBuiltinModule = (id: string) => (id === "node:async_hooks" ? undefined : original?.call(process, id));
  try {
    vi.resetModules();
    return (await import("../src/coalescer.js")).Coalescer;
  } finally {
    proc.getBuiltinModule = original;
    vi.resetModules();
  }
}

/** Instrument an AbortController's signal to count live active "abort" listeners. */
function trackedAbortController() {
  const ctrl = new AbortController();
  const signal = ctrl.signal;
  const live = new Set<EventListenerOrEventListenerObject>();
  let totalAdded = 0;

  const origAdd = signal.addEventListener.bind(signal);
  const origRemove = signal.removeEventListener.bind(signal);

  signal.addEventListener = ((
    type: string,
    listener: EventListenerOrEventListenerObject | null,
    options?: boolean | AddEventListenerOptions
  ) => {
    if (type === "abort" && listener) {
      totalAdded++;
      live.add(listener);
      const once = typeof options === "object" && options !== null && options.once === true;
      if (once) {
        const wrapped: EventListener = (ev) => {
          live.delete(listener);
          if (typeof listener === "function") listener(ev);
          else listener.handleEvent(ev);
        };
        (listener as any).__trackedWrapper = wrapped;
        return origAdd(type, wrapped, options);
      }
    }
    return origAdd(type, listener as any, options);
  }) as typeof signal.addEventListener;

  signal.removeEventListener = ((
    type: string,
    listener: EventListenerOrEventListenerObject | null,
    options?: boolean | EventListenerOptions
  ) => {
    if (type === "abort" && listener) {
      live.delete(listener);
      const wrapped = (listener as any).__trackedWrapper;
      if (wrapped) {
        return origRemove(type, wrapped, options);
      }
    }
    return origRemove(type, listener as any, options);
  }) as typeof signal.removeEventListener;

  return {
    ctrl,
    signal,
    activeListeners: () => live.size,
    totalAdded: () => totalAdded,
  };
}

// ═══════════════════════════════════════════════════════════════════════
// #1 (Decision 1A): CoalescerContext.background
// ═══════════════════════════════════════════════════════════════════════

describe("#1 (Decision 1A) — CoalescerContext.background", () => {
  it("is false on foreground dedupe/mutate/direct, and true only on SWR background revalidation", async () => {
    const c = new Coalescer({ ttl: 30, swr: 200 });
    const flags: Array<{ label: string; bg: boolean }> = [];
    let version = 0;

    // 1. Initial foreground fetch
    const v1 = await c.dedupe("k", async (_sig, ctx) => {
      flags.push({ label: "initial", bg: ctx.background });
      return `v${++version}`;
    });
    expect(v1).toBe("v1");

    // 2. Wait into SWR window (ttlExpiresAt, swrExpiresAt]
    await sleep(45);
    let bgDone!: () => void;
    const bgSettled = new Promise<void>((r) => (bgDone = r));

    const stale = await c.dedupe("k", async (_sig, ctx) => {
      flags.push({ label: "swr-bg", bg: ctx.background });
      await sleep(15);
      const out = `v${++version}`;
      bgDone();
      return out;
    });
    expect(stale).toBe("v1");
    await bgSettled;
    await sleep(10); // let cache update settle

    // Fresh cache hit does not invoke fn
    expect(await c.dedupe("k", async (_sig, ctx) => {
      flags.push({ label: "cache-hit-unexpected", bg: ctx.background });
      return "unexpected";
    })).toBe("v2");

    // 3. Wait past ttl + swr (full cache miss -> foreground again)
    await sleep(250);
    const v3 = await c.dedupe("k", async (_sig, ctx) => {
      flags.push({ label: "post-expiry", bg: ctx.background });
      return `v${++version}`;
    });
    expect(v3).toBe("v3");

    // 4. Foreground mutate + nested re-entrant dedupe & mutate
    await c.mutate("m", async (tx) => {
      flags.push({ label: "mutate", bg: tx.background });
      await tx.dedupe("m", async (_s, innerCtx) => {
        flags.push({ label: "mutate->dedupe", bg: innerCtx.background });
      });
      await tx.mutate("m", async (innerTx) => {
        flags.push({ label: "mutate->mutate", bg: innerTx.background });
      });
    });

    // 5. Foreground cycle-break direct()
    let openGate!: () => void;
    const gate = new Promise<void>((r) => (openGate = r));
    const b = c.dedupe("B", async (_s, ctx) => {
      await gate;
      return ctx.dedupe("A", async (_s2, directCtx) => {
        flags.push({ label: "direct-cycle", bg: directCtx.background });
        return "a-direct";
      });
    });
    await sleep(5);
    const a = c.dedupe("A", async (_s, ctx) => {
      openGate();
      return ctx.dedupe("B", async () => "never");
    });
    await within(Promise.all([a, b]));

    expect(flags).toEqual([
      { label: "initial", bg: false },
      { label: "swr-bg", bg: true },
      { label: "post-expiry", bg: false },
      { label: "mutate", bg: false },
      { label: "mutate->dedupe", bg: false },
      { label: "mutate->mutate", bg: false },
      { label: "direct-cycle", bg: false },
    ]);
  });

  it("preserves background: true across retries and child ctx.dedupe/ctx.mutate while direct foreground callers see false", async () => {
    const c = new Coalescer({ ttl: 25, swr: 200 });
    await c.dedupe("root", async () => "v1");
    await sleep(40);

    const seen: Array<{ where: string; bg: boolean }> = [];
    let attempts = 0;
    let finishBg!: () => void;
    const bgDone = new Promise<void>((r) => (finishBg = r));

    const stale = await c.dedupe(
      "root",
      async (_sig, ctx) => {
        attempts++;
        seen.push({ where: `attempt-${attempts}`, bg: ctx.background });
        if (attempts === 1) throw new Error("transient");
        await ctx.dedupe("child-key", async (_s, childCtx) => {
          seen.push({ where: "child-dedupe", bg: childCtx.background });
          return "child";
        });
        await ctx.mutate("child-mut", async (childTx) => {
          seen.push({ where: "child-mutate", bg: childTx.background });
          return "mut";
        });
        finishBg();
        return "v2";
      },
      { retry: { attempts: 2, backoffMs: 5 } }
    );

    expect(stale).toBe("v1");

    // Concurrent direct foreground call on another key must still have background: false
    await c.dedupe("fg-other", async (_s, fgCtx) => {
      seen.push({ where: "fg-other", bg: fgCtx.background });
      return "fg";
    });

    await within(bgDone);

    expect(seen.find((x) => x.where === "fg-other")?.bg).toBe(false);
    expect(seen.find((x) => x.where === "attempt-1")?.bg).toBe(true);
    expect(seen.find((x) => x.where === "attempt-2")?.bg).toBe(true);
    expect(seen.find((x) => x.where === "child-dedupe")?.bg).toBe(true);
    expect(seen.find((x) => x.where === "child-mutate")?.bg).toBe(true);
  });
});

// ═══════════════════════════════════════════════════════════════════════
// #3a: scopeOwner resolution in mutateFrom() and dedupeFrom()
// ═══════════════════════════════════════════════════════════════════════

describe("#3a — scopeOwner resolves to enclosing mutate frame", () => {
  it("serializes mutations nested inside inner dedupe() branches under the same outer mutate()", async () => {
    const c = new Coalescer();
    let activeWrites = 0;
    let maxConcurrentWrites = 0;
    const order: string[] = [];

    const write = (tag: string) => async () => {
      activeWrites++;
      maxConcurrentWrites = Math.max(maxConcurrentWrites, activeWrites);
      order.push(`${tag}:start`);
      await sleep(20);
      order.push(`${tag}:end`);
      activeWrites--;
      return tag;
    };

    const result = await within(
      c.mutate("k", async (tx) => {
        const branch1 = tx.dedupe("k", async (_s, c1) => c1.mutate("k", write("w1")));
        const branch2 = tx.dedupe("k", async (_s, c2) => c2.mutate("k", write("w2")));
        return Promise.all([branch1, branch2]);
      })
    );

    expect(result).toEqual(["w1", "w2"]);
    expect(maxConcurrentWrites).toBe(1);
    // Strict non-overlapping start/end pairs
    expect(order[0].endsWith(":start")).toBe(true);
    expect(order[1]).toBe(order[0].replace(":start", ":end"));
    expect(order[2].endsWith(":start")).toBe(true);
    expect(order[3]).toBe(order[2].replace(":start", ":end"));
  });

  it("coordinates unawaited mutate(k) inside dedupe(k) with a subsequent dedupe(k) under outer mutate(k)", async () => {
    const c = new Coalescer();
    let value = 0;
    let writing = false;
    let secondReadSawWriting: boolean | undefined;

    await within(
      c.mutate("k", async (tx) => {
        // First inner read fires a nested mutate(k) and returns before it completes
        await tx.dedupe("k", async (_s, innerCtx) => {
          void innerCtx.mutate("k", async () => {
            writing = true;
            await sleep(30);
            value = 42;
            writing = false;
          });
          return "read1-returned";
        });

        // Second inner read under the same outer mutate(k) must wait for the scoped write
        const seen = await tx.dedupe("k", async () => {
          secondReadSawWriting = writing;
          return value;
        });
        expect(seen).toBe(42);
      })
    );

    expect(secondReadSawWriting).toBe(false);
  });

  it("handles mutate(k) -> dedupe(k) -> dedupe(k) alongside a sibling mutate(k) without deadlock", async () => {
    const c = new Coalescer();
    const events: string[] = [];

    const out = await within(
      c.mutate("k", async (tx) => {
        const nestedRead = tx.dedupe("k", async (_s1, r1) => {
          events.push("r1:start");
          await sleep(10);
          const deep = await r1.dedupe("k", async () => {
            events.push("r2");
            return "deep-read";
          });
          events.push("r1:end");
          return deep;
        });
        const siblingWrite = tx.mutate("k", async () => {
          events.push("w1");
          return "sibling-write";
        });
        return Promise.all([nestedRead, siblingWrite]);
      })
    );

    expect(out).toEqual(["deep-read", "sibling-write"]);
    expect(events).toEqual(["r1:start", "r2", "r1:end", "w1"]);
  });

  it("resolves scopeOwner for mutate(k) -> dedupe(k) -> mutate(k) without AsyncLocalStorage", async () => {
    const Bare = await loadWithoutAsyncContext();
    const c = new Bare();
    let maxActive = 0;
    let active = 0;

    const out = await within(
      c.mutate("k", async (tx) => {
        const p1 = tx.dedupe("k", (_s, c1) =>
          c1.mutate("k", async () => {
            maxActive = Math.max(maxActive, ++active);
            await sleep(15);
            active--;
            return 1;
          })
        );
        const p2 = tx.dedupe("k", (_s, c2) =>
          c2.mutate("k", async () => {
            maxActive = Math.max(maxActive, ++active);
            await sleep(15);
            active--;
            return 2;
          })
        );
        return Promise.all([p1, p2]);
      })
    );

    expect(out).toEqual([1, 2]);
    expect(maxActive).toBe(1);
  });
});

// ═══════════════════════════════════════════════════════════════════════
// #3b: runAhead serialization, invalidation before mine.done, barriers
// ═══════════════════════════════════════════════════════════════════════

describe("#3b — runAhead serialization, invalidation ordering, and barriers", () => {
  it("serializes multiple concurrent run-ahead mutations across all aheadOf(key) entries", async () => {
    const c = new Coalescer();
    let active = 0;
    let maxActive = 0;
    const completed: string[] = [];

    let startAheadMutations!: () => void;
    const bReady = new Promise<void>((r) => (startAheadMutations = r));

    const b = c.dedupe("B", async (_s, ctxB) => {
      await bReady;
      const runMut = (name: string) =>
        ctxB.mutate("A", async () => {
          maxActive = Math.max(maxActive, ++active);
          await sleep(15);
          completed.push(name);
          active--;
          return name;
        });

      return Promise.all([runMut("m1"), runMut("m2"), runMut("m3")]);
    });

    await sleep(5);

    // Outer mutate("A") holds barrier on "A" and immediately awaits "B",
    // so `dependsOn(outerMut, B)` is true when B triggers concurrent run-ahead mutations on "A".
    const outerMut = c.mutate("A", async (tx) => {
      const joined = tx.dedupe("B", async () => ["never"]);
      queueMicrotask(() => startAheadMutations());
      return await joined;
    });

    const [bRes, mRes] = await within(Promise.all([b, outerMut]));
    expect(bRes).toEqual(["m1", "m2", "m3"]);
    expect(mRes).toEqual(["m1", "m2", "m3"]);
    expect(maxActive).toBe(1);
    expect(completed).toEqual(["m1", "m2", "m3"]);
  });

  it("does not skip earlier non-dependent aheadOf(key) entry when the last ahead entry depends on caller", async () => {
    const c = new Coalescer();
    let m1Writing = false;
    let m3SawM1Writing: boolean | undefined;

    let releaseM1!: () => void;
    const m1Hold = new Promise<void>((r) => (releaseM1 = r));
    let m2WaitingOnY!: () => void;
    const onM2WaitingOnY = new Promise<void>((r) => (m2WaitingOnY = r));
    let m1WritingNow!: () => void;
    const onM1Writing = new Promise<void>((r) => (m1WritingNow = r));
    let startB!: () => void;
    const bGate = new Promise<void>((r) => (startB = r));

    // Helper Y runs m3 once m1 has aborted its wait on X and is actively writing,
    // while m2 (the LAST entry in aheadOf("A") = [m1, m2]) still depends on Y.
    // Old `.pop()` skipped m2 and ran m3 concurrently with m1; fixed code waits for m1!
    const y = c.dedupe("Y", async (_sY, ctxY) => {
      await onM1Writing;
      const m3Promise = ctxY.mutate("A", async () => {
        m3SawM1Writing = m1Writing;
        return "m3";
      });
      await sleep(25);
      // m3 must still be waiting on m1 while m1Writing is true
      expect(m3SawM1Writing).toBeUndefined();
      releaseM1();
      return await m3Promise;
    });

    let startX!: () => void;
    const xGate = new Promise<void>((r) => (startX = r));
    const x = c.dedupe("X", async (_sX, ctxX) => {
      await xGate;
      // m1 is currently waiting on X, so m2 steps ahead of m1 into aheadOf("A") = [m1, m2]
      return await ctxX.mutate("A", async (tx2) => {
        const joinedY = tx2.dedupe("Y", async () => "never");
        queueMicrotask(() => m2WaitingOnY());
        return await joinedY;
      });
    });

    const b = c.dedupe("B", async (_sB, ctxB) => {
      await bGate;
      const m1 = ctxB.mutate("A", async (tx1) => {
        // Wait on X with an AbortSignal so m2 enters aheadOf("A") while m1 waits on X,
        // then abort our wait on X so m1 genuinely no longer depends on X/Y before writing.
        const acX = new AbortController();
        const joinedX = tx1.dedupe("X", async () => "never", { signal: acX.signal });
        queueMicrotask(() => startX());
        await onM2WaitingOnY;
        acX.abort();
        await joinedX.catch(() => {});
        // Now aheadOf("A") = [m1, m2], m1 has no dependency on Y, and m1 is actively writing!
        m1Writing = true;
        m1WritingNow();
        await m1Hold;
        m1Writing = false;
        return "m1";
      });
      return await m1;
    });

    await sleep(5);
    const outer = c.mutate("A", async (tx) => {
      // Wait on both B and Y so `dependsOn(outer, Y)` remains true even after m1 aborts X,
      // guaranteeing m3 enters the run-ahead branch while aheadOf("A") = [m1, m2].
      const joinedB = tx.dedupe("B", async () => "never");
      const joinedY = tx.dedupe("Y", async () => "never");
      queueMicrotask(() => startB());
      return await Promise.all([joinedB, joinedY]);
    });

    const [yRes, xRes, bRes, outerRes] = await within(Promise.all([y, x, b, outer]), 2500);
    expect(yRes).toBe("m3");
    expect(xRes).toBe("m3");
    expect(bRes).toBe("m1");
    expect(outerRes).toEqual(["m1", "m3"]);
    expect(m3SawM1Writing).toBe(false);
  });

  it("invalidates cache BEFORE resolving mine.done so woken waiters never observe stale cache", async () => {
    const c = new Coalescer({ ttl: 5000 });
    let db = "v1";
    await c.dedupe("K", async () => db);
    expect(c.hasCached("K")).toBe(true);

    let startAhead!: () => void;
    const aheadGate = new Promise<void>((r) => (startAhead = r));
    let aheadStarted!: () => void;
    const onAheadStarted = new Promise<void>((r) => (aheadStarted = r));

    const b = c.dedupe("B", async (_s, ctxB) => {
      await aheadGate;
      // Fire-and-forget run-ahead mutation on K that updates db to v2
      const ahead = ctxB.mutate("K", async () => {
        aheadStarted();
        await sleep(35);
        db = "v2";
        return "written";
      });
      await onAheadStarted;
      // Return from B while `ahead` is still running so outer mutate("K") releases its barrier!
      void ahead;
      return "b-done";
    });

    await sleep(5);
    const outerMut = c.mutate("K", async (tx) => {
      const p = tx.dedupe("B", async () => "never");
      queueMicrotask(() => startAhead());
      return await p;
    });

    await within(Promise.all([b, outerMut]));

    // Right here, `outerMut` finished & released mutationBarriers, while `ahead` is STILL running in runAhead.
    // Re-prime cache as if something had stale cached state before `ahead` finishes!
    c.prime("K", "stale-v1");
    expect(c.hasCached("K")).toBe(true);

    // An outside reader arrives now -> waits on `ahead.done` in dispatchAfterMutations()!
    // When `ahead` finishes, `invalidate("K")` MUST happen BEFORE `mine.done` resolves,
    // so this reader must NOT hit "stale-v1" and MUST read fresh "v2"!
    const readVal = await within(c.dedupe("K", async () => db));
    expect(readVal).toBe("v2");
  });

  it("makes both dispatchAfterMutations() and dedupeStream() wait on active non-dependent runAhead entries", async () => {
    const c = new Coalescer({ ttl: 5000 });
    let db = "old";
    let writing = false;
    let dedupeSawWriting: boolean | undefined;
    let streamSawWriting: boolean | undefined;

    let startAhead!: () => void;
    const aheadGate = new Promise<void>((r) => (startAhead = r));
    let aheadStarted!: () => void;
    const onAheadStarted = new Promise<void>((r) => (aheadStarted = r));
    let finishAhead!: () => void;
    const aheadHold = new Promise<void>((r) => (finishAhead = r));

    const b = c.dedupe("B", async (_s, ctxB) => {
      await aheadGate;
      void ctxB.mutate("K", async () => {
        writing = true;
        aheadStarted();
        await aheadHold;
        db = "new";
        writing = false;
      });
      await onAheadStarted;
      return "b-finished";
    });

    await sleep(5);
    const outerMut = c.mutate("K", async (tx) => {
      const p = tx.dedupe("B", async () => "never");
      queueMicrotask(() => startAhead());
      return await p;
    });

    // Outer mutate("K") completes and removes mutationBarriers.get("K"),
    // while the runAhead mutation is still holding `writing = true`!
    await within(Promise.all([b, outerMut]));
    expect(writing).toBe(true);

    const readPromise = c.dedupe("K", async () => {
      dedupeSawWriting = writing;
      return db;
    });

    const streamPromise = (async () => {
      const chunks: string[] = [];
      for await (const ch of c.dedupeStream("K", async function* () {
        streamSawWriting = writing;
        yield db;
      })) {
        chunks.push(ch);
      }
      return chunks;
    })();

    // Give both a moment: neither may start while `writing === true`
    await sleep(20);
    expect(dedupeSawWriting).toBeUndefined();
    expect(streamSawWriting).toBeUndefined();

    // Release runAhead mutation
    finishAhead();

    const [readRes, streamRes] = await within(Promise.all([readPromise, streamPromise]));
    expect(dedupeSawWriting).toBe(false);
    expect(streamSawWriting).toBe(false);
    expect(readRes).toBe("new");
    expect(streamRes).toEqual(["new"]);
  });

  it("holds queued callers until an active runAhead mutation finishes, then drains them", async () => {
    const c = new Coalescer({ maxInflight: 1, overflow: "queue" });
    let writing = false;
    let queuedSawWriting: boolean | undefined;

    let startAhead!: () => void;
    const aheadGate = new Promise<void>((r) => (startAhead = r));
    let aheadStarted!: () => void;
    const onAheadStarted = new Promise<void>((r) => (aheadStarted = r));
    let finishAhead!: () => void;
    const aheadHold = new Promise<void>((r) => (finishAhead = r));

    const b = c.dedupe("B", async (_s, ctxB) => {
      await aheadGate;
      void ctxB.mutate("K", async () => {
        writing = true;
        aheadStarted();
        await aheadHold;
        writing = false;
      });
      await onAheadStarted;
      return "b-done";
    });

    await sleep(5);
    const outerMut = c.mutate("K", async (tx) => {
      const p = tx.dedupe("B", async () => "never");
      queueMicrotask(() => startAhead());
      return await p;
    });

    await within(Promise.all([b, outerMut]));
    expect(writing).toBe(true);

    // Fill the single slot with X so K enters the queue
    let releaseX!: () => void;
    const xHold = new Promise<string>((r) => (releaseX = () => r("x")));
    const x = c.dedupe("X", () => xHold);
    const queuedK = c.dedupe("K", async () => {
      queuedSawWriting = writing;
      return "k-after-ahead";
    });

    // Free X while runAhead on K is still active -> K must remain held until runAhead completes
    releaseX();
    await x;
    await sleep(20);
    expect(queuedSawWriting).toBeUndefined();

    finishAhead();
    expect(await within(queuedK)).toBe("k-after-ahead");
    expect(queuedSawWriting).toBe(false);
  });
});

// ═══════════════════════════════════════════════════════════════════════
// #3c: detached CALL frames in nestedCall, enclosing(), dependsOn()
// ═══════════════════════════════════════════════════════════════════════

describe("#3c — detached CALL frames do not inherit ancestor scope or dependency edges", () => {
  it("fire-and-forget call from inside mutate(A) cannot bypass mutate(A)'s barrier after detaching", async () => {
    const c = new Coalescer();
    let writing = false;
    let readSawWriting: boolean | undefined;
    let writeSawWriting: boolean | undefined;
    let detachedRead!: Promise<string>;
    let detachedWrite!: Promise<string>;

    const m = c.mutate("A", async (tx) => {
      writing = true;
      // Fire-and-forget call to key B (unobserved -> detaches after OBSERVE_TURNS microtasks)
      void tx.dedupe("B", async (_s, ctxB) => {
        await sleep(15); // well past OBSERVE_TURNS -> CALL frame is now detached
        detachedRead = ctxB.dedupe("A", async () => {
          readSawWriting = writing;
          return "read-after";
        });
        detachedWrite = ctxB.mutate("A", async () => {
          writeSawWriting = writing;
          return "write-after";
        });
        return Promise.all([detachedRead, detachedWrite]);
      });
      await sleep(60);
      writing = false;
      return "outer-done";
    });

    expect(await within(m)).toBe("outer-done");
    expect(await within(detachedRead)).toBe("read-after");
    expect(await within(detachedWrite)).toBe("write-after");
    expect(readSawWriting).toBe(false);
    expect(writeSawWriting).toBe(false);
  });

  it("fire-and-forget call from inside dedupe(A) does not create false dependsOn() edges against outside mutate(A)", async () => {
    const c = new Coalescer();
    let mutWriting = false;
    let detachedReadSawMutWriting: boolean | undefined;
    let detachedDone!: Promise<string>;

    let releaseOuterRead!: () => void;
    const outerReadGate = new Promise<void>((r) => (releaseOuterRead = r));

    // Read A spawns fire-and-forget B (not awaited!)
    const readA = c.dedupe("A", async (_s, ctxA) => {
      void ctxA.dedupe("B", async (_sB, ctxB) => {
        // Wait until detached AND outer mutate("A") has started writing
        await sleep(25);
        detachedDone = ctxB.dedupe("A", async () => {
          detachedReadSawMutWriting = mutWriting;
          return "after-mut";
        });
        return detachedDone;
      });
      await outerReadGate;
      return "readA-done";
    });

    await sleep(5);
    const mutA = c.mutate("A", async () => {
      mutWriting = true;
      await sleep(50);
      mutWriting = false;
      return "mutA-done";
    });

    // Finish readA quickly so mutA starts executing its body while detached B is still waiting
    await sleep(10);
    releaseOuterRead();

    await within(Promise.all([readA, mutA]));
    expect(await within(detachedDone)).toBe("after-mut");
    expect(detachedReadSawMutWriting).toBe(false);
  });

  it("late-awaited call resets detached = false in onObserve and still resolves cycles", async () => {
    const c = new Coalescer();
    let releaseB!: () => void;
    const bGate = new Promise<void>((r) => (releaseB = r));

    const m = c.mutate("A", async (tx) => {
      // Not awaited immediately -> detaches after OBSERVE_TURNS
      const later = tx.dedupe("B", async (_s, ctxB) => {
        await bGate;
        // Called while detached initially, then tx awaits `later` -> onObserve resets detached = false & wakes waiters!
        return ctxB.dedupe("A", async () => "a-from-late-observed");
      });
      await sleep(10); // past OBSERVE_TURNS -> call is detached
      releaseB();
      await sleep(10); // B is now waiting on mutate("A")'s barrier
      return `m:${await later}`; // onObserve fires, clears detached, wakes B!
    });

    expect(await within(m)).toBe("m:a-from-late-observed");
  });
});

// ═══════════════════════════════════════════════════════════════════════
// #7 & #8: Queue fallback/abort, leader promotion, settledOrRecheck leaks
// ═══════════════════════════════════════════════════════════════════════

describe("#7 & #8 — Queue safety & listener leak prevention", () => {
  it("never invokes fallback() when a queued waiter aborts after dispatch (sole waiter)", async () => {
    const c = new Coalescer({ maxInflight: 1, overflow: "queue" });
    let releaseSlot!: () => void;
    const slotHold = new Promise<string>((r) => (releaseSlot = () => r("slot")));
    const slot = c.dedupe("slot", () => slotHold);

    const ctrl = new AbortController();
    const fallback = vi.fn(() => "degraded");
    let fnStarted!: () => void;
    const onFnStart = new Promise<void>((r) => (fnStarted = r));

    const queued = c.dedupe(
      "k",
      (sig) =>
        new Promise<string>((_, reject) => {
          fnStarted();
          sig.addEventListener("abort", () => reject(new Error("aborted-origin")), { once: true });
        }),
      { signal: ctrl.signal, fallback }
    );

    releaseSlot();
    await slot;
    await onFnStart;

    ctrl.abort();
    await expect(queued).rejects.toThrow(/abort/i);
    await sleep(15);
    expect(fallback).not.toHaveBeenCalled();
  });

  it("never invokes fallback() for an aborted queued waiter while still invoking fallback() for live siblings", async () => {
    const c = new Coalescer({ maxInflight: 1, overflow: "queue" });
    let releaseSlot!: () => void;
    const slotHold = new Promise<string>((r) => (releaseSlot = () => r("slot")));
    const slot = c.dedupe("slot", () => slotHold);

    const ctrl1 = new AbortController();
    const fallback1 = vi.fn(() => "fb1");
    const fallback2 = vi.fn(() => "fb2");

    let rejectOrigin!: (e: Error) => void;
    let fnStarted!: () => void;
    const onFnStart = new Promise<void>((r) => (fnStarted = r));

    const fn = () =>
      new Promise<string>((_, reject) => {
        fnStarted();
        rejectOrigin = reject;
      });

    const p1 = c.dedupe("k", fn, { signal: ctrl1.signal, fallback: fallback1 });
    const p2 = c.dedupe("k", fn, { fallback: fallback2 });

    releaseSlot();
    await slot;
    await onFnStart;

    // Waiter 1 aborts while dispatched flight is running; Waiter 2 stays live
    ctrl1.abort();
    await expect(p1).rejects.toThrow(/abort/i);

    // Now the flight fails with a real origin error
    rejectOrigin(new Error("downstream-500"));
    expect(await p2).toBe("fb2");

    await sleep(15);
    expect(fallback1).not.toHaveBeenCalled();
    expect(fallback2).toHaveBeenCalledTimes(1);
  });

  it("promotes the next live waiter (fn, options, tags, parent) when the queue group creator departs", async () => {
    const c = new Coalescer({ maxInflight: 1, overflow: "queue", ttl: 5000 });
    let releaseSlot!: () => void;
    const slotHold = new Promise<string>((r) => (releaseSlot = () => r("slot")));
    const slot = c.dedupe("slot", () => slotHold);

    const ctrl1 = new AbortController();
    const ctrl2 = new AbortController();
    const fn1 = vi.fn(async () => "from-w1");
    const fn2 = vi.fn(async () => "from-w2");
    const fn3 = vi.fn(async () => "from-w3");

    const p1 = c.dedupe("k", fn1, { signal: ctrl1.signal, tags: ["t1"] });
    const p2 = c.dedupe("k", fn2, { signal: ctrl2.signal, tags: ["t2"] });
    const p3 = c.dedupe("k", fn3, { tags: ["t3"] });

    // Creator w1 aborts -> w2 becomes leader; then w2 ALSO aborts -> w3 becomes leader!
    ctrl1.abort();
    await expect(p1).rejects.toThrow(/abort/i);
    ctrl2.abort();
    await expect(p2).rejects.toThrow(/abort/i);

    releaseSlot();
    await slot;

    expect(await p3).toBe("from-w3");
    expect(fn1).not.toHaveBeenCalled();
    expect(fn2).not.toHaveBeenCalled();
    expect(fn3).toHaveBeenCalledTimes(1);

    // Only w3's tag ("t3") should be indexed (not aborted w1/w2 tags)
    c.invalidateTag("t1");
    expect(c.hasCached("k")).toBe(true);
    c.invalidateTag("t3");
    expect(c.hasCached("k")).toBe(false);
  });

  it("promotes next waiter's parent frame in leave() so cycle detection works after creator departs", async () => {
    const c = new Coalescer({ maxInflight: 2, overflow: "queue" });
    let releaseFiller!: () => void;
    const filler = c.dedupe("F", () => new Promise<void>((r) => (releaseFiller = r)));

    const ctrl1 = new AbortController();
    let releaseOuterA!: () => void;
    const gateA = new Promise<void>((r) => (releaseOuterA = r));

    // A occupies slot 2, waits for C (which queues behind creator w1)
    let w1Queued!: () => void;
    const onW1Queued = new Promise<void>((r) => (w1Queued = r));

    const a = c.dedupe("A", async (_s, ctxA) => {
      await onW1Queued;
      // w2 joins queued group "C" with parent = frame(A), and its fn calls A!
      const p = ctxA.dedupe("C", async (_s2, ctxC) => `C<${await ctxC.dedupe("A", async () => "a-direct")}>`);
      // Creator w1 now aborts -> w2 is promoted (parent = frame(A) and fn = w2's fn)
      ctrl1.abort();
      releaseFiller();
      await gateA;
      return `A<${await p}>`;
    });

    await sleep(5);
    // Creator w1 has NO parent (undefined) and a dummy fn
    const w1 = c.dedupe("C", async () => "never-w1", { signal: ctrl1.signal });
    w1Queued();
    releaseOuterA();

    await expect(w1).rejects.toThrow(/abort/i);
    expect(await within(a)).toBe("A<C<a-direct>>");
    await filler;
  });

  it("does not leak abort listeners in dispatchAfterMutations / dedupeStream / joinFlight across rechecks", async () => {
    const c = new Coalescer();

    // 1. dispatchAfterMutations waiting on a mutation barrier across multiple wakeWaiters() rechecks
    let releaseMut!: () => void;
    const mut = c.mutate("K", () => new Promise<void>((r) => (releaseMut = r)));

    const tracked1 = trackedAbortController();
    const waitRead = c.dedupe("K", async () => "fresh", { signal: tracked1.signal });

    // Trigger several wakeWaiters() cycles via late-observed nested calls on unrelated keys
    for (let i = 0; i < 5; i++) {
      await c.dedupe(`trigger-${i}`, async (_s, ctx) => {
        const late = ctx.dedupe(`sub-${i}`, async () => "ok");
        await sleep(5); // past OBSERVE_TURNS, then observed -> calls wakeWaiters()
        return await late;
      });
    }

    // Even after 5 rechecks, at most 1 live abort listener may be attached
    expect(tracked1.activeListeners()).toBeLessThanOrEqual(1);

    releaseMut();
    expect(await waitRead).toBe("fresh");
    await mut;
    expect(tracked1.activeListeners()).toBe(0);

    // 2. dedupeStream waiting on a mutation barrier, then aborted mid-wait
    let releaseMut2!: () => void;
    const mut2 = c.mutate("S", () => new Promise<void>((r) => (releaseMut2 = r)));
    const tracked2 = trackedAbortController();
    const stream = c.dedupeStream(
      "S",
      async function* () {
        yield "x";
      },
      { signal: tracked2.signal }
    );
    const iterPromise = (async () => {
      for await (const _ of stream) {
        // never reached
      }
    })();

    await sleep(10);
    expect(tracked2.activeListeners()).toBe(1);
    tracked2.ctrl.abort();
    await expect(iterPromise).rejects.toThrow(/abort/i);
    expect(tracked2.activeListeners()).toBe(0);
    releaseMut2();
    await mut2;

    // 3. joinFlight with parent frame stepping out to direct() cleans up joinFlight's abort listener
    let openB!: () => void;
    const gateB = new Promise<void>((r) => (openB = r));
    const tracked3 = trackedAbortController();

    const bFlight = c.dedupe("FB", async (_s, ctxB) => {
      await gateB;
      return ctxB.dedupe("FA", async () => "direct-a");
    });
    await sleep(5);
    const aFlight = c.dedupe("FA", async (_s, ctxA) => {
      const joined = ctxA.dedupe("FB", async () => "from-direct-fb", { signal: tracked3.signal });
      openB();
      return joined;
    });

    await within(Promise.all([aFlight, bFlight]));
    expect(tracked3.activeListeners()).toBe(0);
  });
});

// ═══════════════════════════════════════════════════════════════════════
// #9: invalidatePattern (/s + streamInflight), direct()/re-entrant, Decision 3A maxEntries
// ═══════════════════════════════════════════════════════════════════════

describe("#9 — invalidatePattern, direct()/re-entrant signal + inFrame, and Decision 3A maxEntries", () => {
  it("invalidatePattern matches keys containing newlines with * (dotAll /s) and clears streamInflight", async () => {
    const c = new Coalescer({ ttl: 5000 });
    await c.dedupe("user:line1\nline2", async () => "nl-val");
    await c.dedupe("user:simple", async () => "simple-val");
    await c.dedupe("other:line1\nline2", async () => "other-val");

    let streamRuns = 0;
    let releaseStream1!: () => void;
    const gate1 = new Promise<void>((r) => (releaseStream1 = r));

    const source = async function* () {
      const id = ++streamRuns;
      yield `s${id}:start`;
      if (id === 1) await gate1;
      yield `s${id}:end`;
    };

    const s1 = c.dedupeStream("stream:a\nb", source);
    const iter1 = s1[Symbol.asyncIterator]();
    expect((await iter1.next()).value).toBe("s1:start");
    expect(c.hasStream("stream:a\nb")).toBe(true);

    // Wildcard `*` must match across `\n` for both cache and streamInflight
    c.invalidatePattern("user:*");
    expect(c.hasCached("user:line1\nline2")).toBe(false);
    expect(c.hasCached("user:simple")).toBe(false);
    expect(c.hasCached("other:line1\nline2")).toBe(true);

    c.invalidatePattern("stream:*");
    expect(c.hasStream("stream:a\nb")).toBe(false);

    // A new caller gets a fresh upstream stream (s2), while existing subscriber s1 finishes cleanly
    const s2Chunks: string[] = [];
    for await (const ch of c.dedupeStream("stream:a\nb", source)) {
      s2Chunks.push(ch);
    }
    expect(s2Chunks).toEqual(["s2:start", "s2:end"]);

    releaseStream1();
    expect((await iter1.next()).value).toBe("s1:end");
    expect((await iter1.next()).done).toBe(true);
    expect(streamRuns).toBe(2);
  });

  it("races options.signal, cleans up listeners, and respects fallback rules in re-entrant dedupeFrom()", async () => {
    const c = new Coalescer();

    await within(
      c.mutate("k", async (tx) => {
        // 1. Pre-aborted signal -> rejects immediately, fn & fallback never called
        const pre = new AbortController();
        pre.abort();
        const preFn = vi.fn(async () => "never");
        const preFb = vi.fn(() => "fb");
        await expect(tx.dedupe("k", preFn, { signal: pre.signal, fallback: preFb })).rejects.toThrow(/abort/i);
        expect(preFn).not.toHaveBeenCalled();
        expect(preFb).not.toHaveBeenCalled();

        // 2. Mid-flight abort when fn ignores signal -> rejects promptly, no fallback, 0 leaked listeners
        const mid = trackedAbortController();
        const midFb = vi.fn(() => "fb");
        let receivedSig: AbortSignal | undefined;
        let finishHanging!: () => void;
        const p = tx.dedupe(
          "k",
          (sig) => {
            receivedSig = sig;
            return new Promise<string>((r) => (finishHanging = () => r("late")));
          },
          { signal: mid.signal, fallback: midFb }
        );
        await sleep(5);
        expect(receivedSig).toBe(mid.signal);
        mid.ctrl.abort();
        await expect(within(p)).rejects.toThrow(/abort/i);
        expect(midFb).not.toHaveBeenCalled();
        expect(mid.activeListeners()).toBe(0);
        finishHanging();

        // 3. Non-abort origin error -> fallback IS invoked, listener cleaned up
        const okSig = trackedAbortController();
        const errFb = vi.fn((err: Error) => `recovered:${err.message}`);
        const res = await tx.dedupe(
          "k",
          async () => {
            throw new Error("boom");
          },
          { signal: okSig.signal, fallback: errFb }
        );
        expect(res).toBe("recovered:boom");
        expect(errFb).toHaveBeenCalledTimes(1);
        expect(okSig.activeListeners()).toBe(0);
      })
    );
  });

  it("races options.signal, cleans up listeners, and wraps execution in inFrame() in direct()", async () => {
    const c = new Coalescer();

    // Trigger direct() via cycle-break in dispatchAfterMutations: mutate("A") awaits dedupe("B"),
    // and dedupe("B") calls dedupe("A") -> dependsOn(mutateA, B) is true -> runDirect("A", ...)
    let openB!: () => void;
    const gateB = new Promise<void>((r) => (openB = r));

    const b = c.dedupe("B", async (_s, ctxB) => {
      await gateB;

      // 1. Mid-flight abort in direct() rejects promptly without invoking fallback
      const mid = trackedAbortController();
      const midFb = vi.fn(() => "fb");
      const hanging = ctxB.dedupe("A", () => new Promise<string>(() => {}), {
        signal: mid.signal,
        fallback: midFb,
      });
      await sleep(5);
      mid.ctrl.abort();
      await expect(within(hanging)).rejects.toThrow(/abort/i);
      expect(midFb).not.toHaveBeenCalled();
      expect(mid.activeListeners()).toBe(0);

      // 2. Non-abort error in direct() invokes fallback and cleans up listener
      const errSig = trackedAbortController();
      const errFb = vi.fn((err: Error) => `fb:${err.message}`);
      const fbVal = await ctxB.dedupe(
        "A",
        async () => {
          throw new Error("direct-fail");
        },
        { signal: errSig.signal, fallback: errFb }
      );
      expect(fbVal).toBe("fb:direct-fail");
      expect(errFb).toHaveBeenCalledTimes(1);
      expect(errSig.activeListeners()).toBe(0);

      // 3. Nested re-entrant call inside direct() sees direct()'s frame via inFrame()
      const nested = await ctxB.dedupe("A", async () => c.dedupe("A", async () => "nested-in-direct"));
      return nested;
    });

    await sleep(5);
    const m = c.mutate("A", async (tx) => {
      const p = tx.dedupe("B", async () => "never");
      queueMicrotask(() => openB());
      return await p;
    });

    const [bRes, mRes] = await within(Promise.all([b, m]));
    expect(bRes).toBe("nested-in-direct");
    expect(mRes).toBe("nested-in-direct");
  });

  it("tracks syncFrame via inFrame() inside re-entrant dedupeFrom() and direct() without AsyncLocalStorage", async () => {
    const Bare = await loadWithoutAsyncContext();
    const c = new Bare();

    // Re-entrant dedupeFrom without ALS: synchronous c.dedupe("k") inside inner fn must see syncFrame
    const reentrantOut = await within(
      c.dedupe("k", (_s, ctx) => ctx.dedupe("k", () => c.dedupe("k", async () => "sync-frame-ok")))
    );
    expect(reentrantOut).toBe("sync-frame-ok");

    // direct() without ALS: cycle-break direct("A") invokes synchronous c.dedupe("A") before first await
    let openB!: () => void;
    const gateB = new Promise<void>((r) => (openB = r));
    const b = c.dedupe("B", async (_s, ctxB) => {
      await gateB;
      return ctxB.dedupe("A", () => c.dedupe("A", async () => "direct-sync-frame-ok"));
    });
    await sleep(5);
    const m = c.mutate("A", async (tx) => {
      const p = tx.dedupe("B", async () => "never");
      queueMicrotask(() => openB());
      return await p;
    });
    expect(await within(Promise.all([b, m]))).toEqual(["direct-sync-frame-ok", "direct-sync-frame-ok"]);
  });

  it("Decision 3A: disables caching completely when maxEntries <= 0, fractional < 1, or NaN, and uses Map for undefined/Infinity", async () => {
    for (const maxEntries of [0, -0, -1, -Infinity, NaN, 0.5, 0.99]) {
      const setTimeoutSpy = vi.spyOn(globalThis, "setTimeout");
      try {
        const c = new Coalescer({ ttl: 5000, swr: 5000, maxEntries });
        let calls = 0;

        expect(await c.dedupe("k", async () => ++calls, { tags: ["t1"] })).toBe(1);
        expect(await c.dedupe("k", async () => ++calls, { tags: ["t1"] })).toBe(2);
        expect(calls).toBe(2);
        expect(c.cacheSize).toBe(0);
        expect(c.hasCached("k")).toBe(false);
        expect(c.hasStale("k")).toBe(false);

        // prime() must return false and store nothing
        expect(c.prime("k2", 99, { tags: ["t2"] })).toBe(false);
        expect(c.cacheSize).toBe(0);
        expect(c.hasCached("k2")).toBe(false);

        // Must not leak tag index entries or schedule orphaned expiry timers
        expect((c as any).tagToKeys.size).toBe(0);
        expect((c as any).keyToTags.size).toBe(0);
        expect(setTimeoutSpy).not.toHaveBeenCalled();
      } finally {
        setTimeoutSpy.mockRestore();
      }
    }

    // maxEntries: Infinity and undefined use a plain Map (not LruCache) and cache normally
    for (const maxEntries of [undefined, Infinity]) {
      const c = new Coalescer({ ttl: 5000, maxEntries });
      expect((c as any).cache).toBeInstanceOf(Map);
      expect((c as any).cache).not.toBeInstanceOf(LruCache);
      let calls = 0;
      expect(await c.dedupe("k", async () => ++calls)).toBe(1);
      expect(await c.dedupe("k", async () => ++calls)).toBe(1);
      expect(c.cacheSize).toBe(1);
      expect(c.prime("p", 42)).toBe(true);
      expect(c.hasCached("p")).toBe(true);
    }

    // Finite maxEntries >= 1 uses LruCache and bounds entries
    const bounded = new Coalescer({ ttl: 5000, maxEntries: 2 });
    expect((bounded as any).cache).toBeInstanceOf(LruCache);
    await bounded.dedupe("a", async () => 1);
    await bounded.dedupe("b", async () => 2);
    await bounded.dedupe("c", async () => 3);
    expect(bounded.cacheSize).toBe(2);
    expect(bounded.hasCached("a")).toBe(false);
    expect(bounded.hasCached("b")).toBe(true);
    expect(bounded.hasCached("c")).toBe(true);
  });
});

// ═══════════════════════════════════════════════════════════════════════
// Adversarial review follow-up regressions
// ═══════════════════════════════════════════════════════════════════════

describe("Adversarial review follow-ups", () => {
  it("nestedCall onObserve keeps CALL detached when its caller frame is already dead", async () => {
    for (const waitBeforeObserveMs of [10, 0]) {
      const c = new Coalescer();
      let writing = false;
      let sawWriting: boolean | undefined;
      let leaked!: Promise<string>;
      let xDone!: () => void;
      const onXDone = new Promise<void>((r) => (xDone = r));

      const mut = c.mutate("A", async (tx) => {
        writing = true;
        await tx.dedupe("X", (_sX, ctxX) => {
          leaked = ctxX.dedupe("B", async (_sB, ctxB) => {
            await sleep(30);
            return ctxB.dedupe("A", async () => {
              sawWriting = writing;
              return "read-after-mut";
            });
          });
          return "x";
        });
        // X is now dead (!isLive(X)), while mutate("A") is still actively writing
        xDone();
        await sleep(70);
        writing = false;
        return "mut-done";
      });

      await onXDone;
      if (waitBeforeObserveMs > 0) await sleep(waitBeforeObserveMs);
      // Outside caller observes `leaked` after X died while mutate("A") is still writing:
      // onObserve must NOT clear detached, so `ctxB.dedupe("A")` waits for mutate("A")!
      const leakedResult = leaked;

      const [mutRes, readRes] = await within(Promise.all([mut, leakedResult]));
      expect(mutRes).toBe("mut-done");
      expect(readRes).toBe("read-after-mut");
      expect(sawWriting).toBe(false);
    }
  });

  it("re-entrant dedupeFrom() inside direct() re-checks mutationBarriers after runAhead finishes", async () => {
    const c = new Coalescer();
    let db = "v0";
    let m2Writing = false;
    let readSawM2Writing: boolean | undefined;

    let openB!: () => void;
    const bGate = new Promise<void>((r) => (openB = r));
    let aheadStarted!: () => void;
    const onAheadStarted = new Promise<void>((r) => (aheadStarted = r));
    let releaseAhead!: () => void;
    const aheadHold = new Promise<void>((r) => (releaseAhead = r));
    let m1Finished!: () => void;
    const onM1Finished = new Promise<void>((r) => (m1Finished = r));
    let reentrantWaiting!: () => void;
    const onReentrantWaiting = new Promise<void>((r) => (reentrantWaiting = r));

    const acM1 = new AbortController();

    const b = c.dedupe("B", async (_sB, ctxB) => {
      await bGate;
      // Enters direct("K") via dependsOn(M1, B) -> inFrame() puts direct("K") in enclosing("K") (not in this.running!)
      return ctxB.dedupe("K", async (_sK, ctxK) => {
        // Start a run-ahead mutation on K while M1 still holds K's barrier and awaits B
        void ctxK.mutate("K", async () => {
          aheadStarted();
          await aheadHold;
          db = "ahead";
        });
        await onAheadStarted;

        // Abort M1's wait on B so M1 completes and releases mutationBarriers("K") while runAhead stays active
        acM1.abort();
        await onM1Finished;

        // Now call re-entrant dedupe("K") inside direct("K") -> waits on runAhead
        const p = ctxK.dedupe("K", async () => {
          readSawM2Writing = m2Writing;
          return db;
        });
        queueMicrotask(() => reentrantWaiting());
        return await p;
      });
    });

    await sleep(5);
    const m1 = c.mutate("K", async (tx) => {
      const joined = tx.dedupe("B", async () => "never", { signal: acM1.signal });
      queueMicrotask(() => openB());
      await joined.catch(() => {});
      return "m1-done";
    });
    void m1.then(() => m1Finished());

    await onReentrantWaiting;
    await sleep(5);

    // External M2 arrives, installs mutationBarriers("K"), and waits on runAhead.
    // Once runAhead completes, M2 enters its write section before re-entrant dedupe("K") may proceed!
    const m2 = c.mutate("K", async () => {
      m2Writing = true;
      await sleep(35);
      db = "m2";
      m2Writing = false;
      return "m2-done";
    });
    await sleep(5);

    releaseAhead();

    const [bRes, m1Res, m2Res] = await within(Promise.all([b, m1, m2]));
    expect(m1Res).toBe("m1-done");
    expect(m2Res).toBe("m2-done");
    expect(readSawM2Writing).toBe(false);
    expect(bRes).toBe("m2");
  });

  it("dispatchAfterMutations() re-checks mutationBarriers after awaiting a runAhead mutation", async () => {
    const c = new Coalescer();
    let db = "v0";
    let m2Writing = false;
    let readSawM2Writing: boolean | undefined;

    let openB!: () => void;
    const bGate = new Promise<void>((r) => (openB = r));
    let aheadStarted!: () => void;
    const onAheadStarted = new Promise<void>((r) => (aheadStarted = r));
    let releaseAhead!: () => void;
    const aheadHold = new Promise<void>((r) => (releaseAhead = r));
    let m1Finished!: () => void;
    const onM1Finished = new Promise<void>((r) => (m1Finished = r));
    let readQueuedOnAhead!: () => void;
    const onReadQueuedOnAhead = new Promise<void>((r) => (readQueuedOnAhead = r));

    const acM1 = new AbortController();

    const b = c.dedupe("B", async (_sB, ctxB) => {
      await bGate;
      // Start a run-ahead mutation on K while M1 awaits B
      void ctxB.mutate("K", async () => {
        aheadStarted();
        await aheadHold;
        db = "ahead";
      });
      await onAheadStarted;

      // Call ctxB.dedupe("K") while M1 STILL awaits B -> dispatchAfterMutations sees dependsOn(M1, B) === true
      // and awaits runAhead!
      const readPromise = ctxB.dedupe("K", async () => {
        readSawM2Writing = m2Writing;
        return db;
      });
      queueMicrotask(() => readQueuedOnAhead());
      return await readPromise;
    });

    await sleep(5);
    const m1 = c.mutate("K", async (tx) => {
      const joined = tx.dedupe("B", async () => "never", { signal: acM1.signal });
      queueMicrotask(() => openB());
      await joined.catch(() => {});
      return "m1-done";
    });
    void m1.then(() => m1Finished());

    await onReadQueuedOnAhead;
    await sleep(5);

    // Now M1 aborts its wait on B and finishes, then external M2 installs mutationBarriers("K") and waits on runAhead.
    acM1.abort();
    await onM1Finished;

    const m2 = c.mutate("K", async () => {
      m2Writing = true;
      await sleep(35);
      db = "m2";
      m2Writing = false;
      return "m2-done";
    });
    await sleep(5);

    releaseAhead();

    const [bRes, m1Res, m2Res] = await within(Promise.all([b, m1, m2]));
    expect(m1Res).toBe("m1-done");
    expect(m2Res).toBe("m2-done");
    expect(readSawM2Writing).toBe(false);
    expect(bRes).toBe("m2");
  });
});
