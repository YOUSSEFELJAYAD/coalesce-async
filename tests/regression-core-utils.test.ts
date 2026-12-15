import { describe, it, expect, vi } from "vitest";
import vm from "node:vm";
import {
  Coalescer,
  LruCache,
  MetricsCollector,
  TracedCoalescer,
  CircuitBreakerOpenError,
  stableStringify,
  type SpanLike,
  type TracerLike,
} from "../src/index.js";

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

class RecordingSpan implements SpanLike {
  public attributes: Record<string, string | number | boolean> = {};
  public status: { code: number; message?: string } = { code: 0 };
  public ended = false;
  public exceptions: unknown[] = [];

  constructor(
    public name: string,
    initialAttributes?: Record<string, string | number | boolean>
  ) {
    if (initialAttributes) {
      this.attributes = { ...initialAttributes };
    }
  }

  setAttribute(key: string, value: string | number | boolean): this {
    this.attributes[key] = value;
    return this;
  }

  recordException(exception: unknown): void {
    this.exceptions.push(exception);
  }

  setStatus(status: { code: number; message?: string }): this {
    this.status = status;
    return this;
  }

  end(): void {
    this.ended = true;
  }

  spanContext(): { traceId: string; spanId: string } {
    return { traceId: "trace-1", spanId: "span-1" };
  }
}

class RecordingTracer implements TracerLike {
  public spans: RecordingSpan[] = [];

  startSpan(
    name: string,
    options?: { attributes?: Record<string, string | number | boolean> }
  ): SpanLike {
    const span = new RecordingSpan(name, options?.attributes);
    this.spans.push(span);
    return span;
  }
}

// ═══════════════════════════════════════════════════════════════════════
// 1. src/key.ts — stableStringify() iterative extras & WeakMap symbolIds
// ═══════════════════════════════════════════════════════════════════════

describe("src/key.ts regressions", () => {
  describe("iterative TypedArray / DataView extra properties & cycle handling", () => {
    it("handles self-referential extra properties on TypedArrays without stack overflow", () => {
      const u1: any = new Uint8Array([1, 2]);
      u1.self = u1;
      const u2: any = new Uint8Array([1, 3]);
      u2.self = u2;

      const s1 = stableStringify(u1);
      const s2 = stableStringify(u2);

      expect(s1).toBe('Uint8Array(0102)+{"self":Circular(1)}');
      expect(stableStringify(u1)).toBe(s1);
      expect(s1).not.toBe(s2);
    });

    it("handles self-referential extra properties on DataView without stack overflow", () => {
      const dv: any = new DataView(new Uint8Array([0xde, 0xad]).buffer);
      dv.self = dv;

      const out = stableStringify(dv);
      expect(out).toBe('DataView(dead)+{"self":Circular(1)}');
      expect(stableStringify(dv)).toBe(out);
    });

    it("does not mistake a DataView's own `length` property for element count", () => {
      const dv1: any = new DataView(new ArrayBuffer(2));
      dv1.length = 100_000;
      dv1.tenant = "a";
      dv1.self = dv1;

      const dv2: any = new DataView(new ArrayBuffer(2));
      dv2.length = 100_000;
      dv2.tenant = "b";
      dv2.self = dv2;

      const out1 = stableStringify(dv1);
      const out2 = stableStringify(dv2);
      expect(out1).toContain('"length":100000');
      expect(out1).toContain('"tenant":"a"');
      expect(out1).toContain('"self":Circular(1)');
      expect(out1).not.toBe(out2);
    });

    it("handles symbol-keyed self-cycles on TypedArrays and DataViews", () => {
      const sym = Symbol("meta");
      const u: any = new Int16Array([7]);
      u[sym] = u;
      const dv: any = new DataView(new ArrayBuffer(1));
      dv[sym] = dv;

      expect(stableStringify(u)).toContain("Circular(1)");
      expect(stableStringify(dv)).toContain("Circular(1)");
    });

    it("handles cross-realm DataView and TypedArray including own length and cyclic extras", () => {
      const plainDv = vm.runInNewContext("new DataView(new ArrayBuffer(2))");
      expect(stableStringify(plainDv)).toBe("DataView(0000)");

      const cyclicDv = vm.runInNewContext(`
        const dv = new DataView(new Uint8Array([0xca, 0xfe]).buffer);
        dv.length = 100_000;
        dv.tag = "xr";
        dv.self = dv;
        dv;
      `);
      const out = stableStringify(cyclicDv);
      expect(out).toBe('DataView(cafe)+{"length":100000,"self":Circular(1),"tag":"xr"}');

      const cyclicTa = vm.runInNewContext(`
        const u = new Uint8Array([1, 2]);
        u.self = u;
        u;
      `);
      expect(stableStringify(cyclicTa)).toBe('Uint8Array(0102)+{"self":Circular(1)}');
    });
  });

  describe("iterative boxed-primitive extra properties & cycle handling", () => {
    it("handles self-referential cycles on all boxed primitive types", () => {
      const num: any = new Number(42);
      num.self = num;
      expect(stableStringify(num)).toBe('Box(42)+{"self":Circular(1)}');

      const str: any = new String("abc");
      str.self = str;
      expect(stableStringify(str)).toBe('Box("abc")+{"self":Circular(1)}');

      const bool: any = new Boolean(true);
      bool.self = bool;
      expect(stableStringify(bool)).toBe('Box(true)+{"self":Circular(1)}');

      const big: any = Object(123n);
      big.self = big;
      expect(stableStringify(big)).toBe('Box(123n)+{"self":Circular(1)}');

      const regSymBox: any = Object(Symbol.for("global-sym"));
      regSymBox.self = regSymBox;
      expect(stableStringify(regSymBox)).toBe(
        'Box(Symbol.for("global-sym"))+{"self":Circular(1)}'
      );

      const localSym = Symbol("local-sym");
      const localSymBox: any = Object(localSym);
      localSymBox.self = localSymBox;
      const symOut = stableStringify(localSymBox);
      expect(symOut).toMatch(/^Box\(Symbol#\d+\)\+\{"self":Circular\(1\)\}$/);
    });

    it("preserves extra numeric keys on boxed String while skipping character indices", () => {
      const s1: any = new String("hi");
      s1[5] = "x";
      const s2: any = new String("hi");
      s2[5] = "y";

      expect(stableStringify(s1)).toBe('Box("hi")+{"5":"x"}');
      expect(stableStringify(s1)).not.toBe(stableStringify(s2));
      expect(stableStringify(new String("hi"))).toBe('Box("hi")');
    });

    it("distinguishes boxed symbols with identical extra properties", () => {
      const a = Object.assign(Object(Symbol("a")), { extra: 1 });
      const b = Object.assign(Object(Symbol("b")), { extra: 1 });
      expect(stableStringify(a)).not.toBe(stableStringify(b));

      const g1 = Object(Symbol.for("shared"));
      const g2 = Object(Symbol.for("shared"));
      expect(stableStringify(g1)).toBe(stableStringify(g2));
      expect(stableStringify(g1)).not.toBe(stableStringify(Symbol.for("shared")));
    });
  });

  describe("mutual cycles, deep chains, and maxNodes through extra properties", () => {
    it("handles mutual cycles between plain objects, views, and boxed primitives", () => {
      const root: any = { tag: "r" };
      const u: any = new Uint8Array([9]);
      const dv: any = new DataView(new Uint8Array([8]).buffer);
      const boxed: any = new Number(7);

      root.u = u;
      u.dv = dv;
      dv.boxed = boxed;
      boxed.back = root;

      const out = stableStringify(root);
      expect(out).toContain("Circular(4)");
      expect(stableStringify(root)).toBe(out);

      // Distinguish pointing back to root vs pointing to self
      const altRoot: any = { tag: "r" };
      const altU: any = new Uint8Array([9]);
      const altDv: any = new DataView(new Uint8Array([8]).buffer);
      const altBoxed: any = new Number(7);
      altRoot.u = altU;
      altU.dv = altDv;
      altDv.boxed = altBoxed;
      altBoxed.back = altBoxed;

      expect(stableStringify(altRoot)).toContain("Circular(1)");
      expect(stableStringify(altRoot)).not.toBe(out);
    });

    it("handles deep nesting through TypedArray / DataView / boxed extra properties iteratively", () => {
      let cur: any = new Uint8Array([0]);
      const head = cur;
      for (let i = 1; i <= 5_000; i++) {
        const next: any =
          i % 3 === 0
            ? new Uint8Array([i & 0xff])
            : i % 3 === 1
              ? new DataView(new Uint8Array([i & 0xff]).buffer)
              : new Number(i);
        cur.next = next;
        cur = next;
      }
      expect(typeof stableStringify(head)).toBe("string");
    });

    it("enforces maxNodes inside extra properties of TypedArrays, DataViews, and boxed primitives", () => {
      const u = Object.assign(new Uint8Array([1]), { a: 1, b: 2, c: 3, d: 4 });
      expect(() => stableStringify(u, 3)).toThrow(RangeError);

      const dv = Object.assign(new DataView(new ArrayBuffer(2)), {
        nested: { x: 1, y: 2, z: 3 },
      });
      expect(() => stableStringify(dv, 3)).toThrow(RangeError);

      const boxedTypes: object[] = [
        Object.assign(new Number(1), { a: 1, b: 2, c: 3 }),
        Object.assign(new String("ab"), { a: 1, b: 2, c: 3 }),
        Object.assign(new Boolean(false), { a: 1, b: 2, c: 3 }),
        Object.assign(Object(1n), { a: 1, b: 2, c: 3 }),
        Object.assign(Object(Symbol("s")), { a: 1, b: 2, c: 3 }),
      ];
      for (const b of boxedTypes) {
        expect(() => stableStringify(b, 2)).toThrow(RangeError);
      }
    });
  });

  describe("symbolIds WeakMap usage and Map fallback", () => {
    it("uses WeakMap for non-registered symbols when runtime supports ES2023 WeakMap symbol keys", () => {
      const supportsWeakSymbols = (() => {
        try {
          new WeakMap().set(Symbol() as unknown as object, 1);
          return true;
        } catch {
          return false;
        }
      })();
      expect(supportsWeakSymbols).toBe(true);

      const setSpy = vi.spyOn(WeakMap.prototype, "set");
      const getSpy = vi.spyOn(WeakMap.prototype, "get");
      try {
        const s1 = Symbol("weak-a");
        const s2 = Symbol("weak-a");
        const id1 = stableStringify(s1);
        const id1Again = stableStringify(s1);
        const id2 = stableStringify(s2);

        expect(id1).toBe(id1Again);
        expect(id1).not.toBe(id2);
        expect(setSpy).toHaveBeenCalledWith(s1, expect.any(Number));
        expect(getSpy).toHaveBeenCalledWith(s1);

        // Registered symbols never touch WeakMap (would throw in ES2023 WeakMap)
        setSpy.mockClear();
        expect(stableStringify(Symbol.for("reg-test"))).toBe('Symbol.for("reg-test")');
        expect(stableStringify(Symbol.for(""))).toBe('Symbol.for("")');
        expect(setSpy).not.toHaveBeenCalled();

        // Well-known symbols work cleanly too
        expect(stableStringify(Symbol.iterator)).toBe(stableStringify(Symbol.iterator));
      } finally {
        setSpy.mockRestore();
        getSpy.mockRestore();
      }
    });

    it("falls back to Map cleanly when WeakMap rejects symbol keys", async () => {
      const OriginalWeakMap = globalThis.WeakMap;
      class ObjectOnlyWeakMap<K extends object, V> extends OriginalWeakMap<K, V> {
        override set(key: K, value: V): this {
          if (typeof key === "symbol") {
            throw new TypeError("Invalid value used as weak map key");
          }
          return super.set(key, value);
        }
      }

      vi.resetModules();
      (globalThis as unknown as { WeakMap: typeof WeakMap }).WeakMap =
        ObjectOnlyWeakMap as unknown as typeof WeakMap;
      try {
        const keyMod = await import("../src/key.js");
        const s1 = Symbol("fallback-1");
        const s2 = Symbol("fallback-1");
        expect(keyMod.stableStringify(s1)).toBe(keyMod.stableStringify(s1));
        expect(keyMod.stableStringify(s1)).not.toBe(keyMod.stableStringify(s2));
        expect(keyMod.stableStringify(Symbol.for("global"))).toBe('Symbol.for("global")');
      } finally {
        (globalThis as unknown as { WeakMap: typeof WeakMap }).WeakMap = OriginalWeakMap;
        vi.resetModules();
      }
    });
  });
});

// ═══════════════════════════════════════════════════════════════════════
// 2. src/lru.ts — LruCache edge cases
// ═══════════════════════════════════════════════════════════════════════

describe("src/lru.ts regressions", () => {
  it("treats NaN, 0, negative, and sub-1 capacities as 0 (never stores or grows)", () => {
    for (const cap of [NaN, 0, -1, -100, 0.5]) {
      const evicted: Array<[string, number]> = [];
      const cache = new LruCache<string, number>(cap, (k, v) => evicted.push([k, v]));

      for (let i = 0; i < 20; i++) {
        cache.set(`k${i}`, i);
      }

      expect(cache.size).toBe(0);
      expect(cache.has("k0")).toBe(false);
      expect(cache.get("k0")).toBeUndefined();
      expect(cache.peek("k0")).toBeUndefined();
      expect(evicted).toEqual([]);
    }
  });

  it("supports Infinity capacity without evicting", () => {
    const evicted: string[] = [];
    const cache = new LruCache<string, number>(Infinity, (k) => evicted.push(k));
    cache.set("a", 1);
    cache.set("b", 2);
    cache.set("c", 3);
    expect(cache.size).toBe(3);
    expect(evicted).toEqual([]);
  });

  it("refreshes recency in get() when stored value is undefined", () => {
    const evicted: Array<[string, number | undefined]> = [];
    const cache = new LruCache<string, number | undefined>(2, (k, v) =>
      evicted.push([k, v])
    );

    cache.set("a", undefined);
    cache.set("b", 2);

    // Reading "a" whose value is undefined must still refresh its recency
    expect(cache.get("a")).toBeUndefined();
    expect(cache.has("a")).toBe(true);

    // Missing key lookup must not insert anything
    expect(cache.get("missing")).toBeUndefined();
    expect(cache.has("missing")).toBe(false);

    // Inserting "c" must now evict "b", NOT "a"
    cache.set("c", 3);
    expect(cache.size).toBe(2);
    expect(cache.has("a")).toBe(true);
    expect(cache.has("b")).toBe(false);
    expect(cache.has("c")).toBe(true);
    expect(evicted).toEqual([["b", 2]]);
  });

  it("properly evicts undefined keys and fires onEvict", () => {
    const evicted: Array<[string | undefined, number | undefined]> = [];
    const cache = new LruCache<string | undefined, number | undefined>(2, (k, v) =>
      evicted.push([k, v])
    );

    cache.set(undefined, 10);
    cache.set("b", 20);
    cache.set("c", 30);

    expect(cache.size).toBe(2);
    expect(cache.has(undefined)).toBe(false);
    expect(cache.has("b")).toBe(true);
    expect(cache.has("c")).toBe(true);
    expect(evicted).toEqual([[undefined, 10]]);
  });

  it("handles undefined key paired with undefined value for both recency refresh and eviction", () => {
    const evicted: Array<[string | undefined, unknown]> = [];
    const cache = new LruCache<string | undefined, unknown>(2, (k, v) =>
      evicted.push([k, v])
    );

    cache.set(undefined, undefined);
    cache.set("b", "val-b");

    // Touch undefined key (with undefined value) so "b" becomes LRU
    expect(cache.get(undefined)).toBeUndefined();
    cache.set("c", "val-c");
    expect(cache.has(undefined)).toBe(true);
    expect(cache.has("b")).toBe(false);
    expect(evicted).toEqual([["b", "val-b"]]);

    // Now touch "c", then insert "d" to evict undefined
    expect(cache.get("c")).toBe("val-c");
    cache.set("d", "val-d");
    expect(cache.size).toBe(2);
    expect(cache.has(undefined)).toBe(false);
    expect(evicted).toEqual([
      ["b", "val-b"],
      [undefined, undefined],
    ]);
  });
});

// ═══════════════════════════════════════════════════════════════════════
// 3. src/metrics.ts — toPrometheus() completeness
// ═══════════════════════════════════════════════════════════════════════

describe("src/metrics.ts regressions", () => {
  it("emits SWR revalidations, queued requests, queue rejections, and active cache entries in toPrometheus()", () => {
    const collector = new MetricsCollector();
    collector.incRequest();
    collector.incSwrRevalidation();
    collector.incSwrRevalidation();
    collector.incQueued();
    collector.incQueued();
    collector.incQueued();
    collector.incQueueRejection();

    const prom = collector.toPrometheus(4, 2, 7);

    expect(prom).toContain("# HELP coalesce_swr_revalidations_total ");
    expect(prom).toContain("# TYPE coalesce_swr_revalidations_total counter");
    expect(prom).toContain("coalesce_swr_revalidations_total 2");

    expect(prom).toContain("# HELP coalesce_queued_requests_total ");
    expect(prom).toContain("# TYPE coalesce_queued_requests_total counter");
    expect(prom).toContain("coalesce_queued_requests_total 3");

    expect(prom).toContain("# HELP coalesce_queue_rejections_total ");
    expect(prom).toContain("# TYPE coalesce_queue_rejections_total counter");
    expect(prom).toContain("coalesce_queue_rejections_total 1");

    expect(prom).toContain("# HELP coalesce_active_cache_entries ");
    expect(prom).toContain("# TYPE coalesce_active_cache_entries gauge");
    expect(prom).toContain("coalesce_active_cache_entries 7");

    // Validate trailing newline (Prometheus 0.0.4) and every 3-line HELP / TYPE / sample block
    expect(prom.endsWith("\n")).toBe(true);
    const lines = prom.trimEnd().split("\n");
    expect(lines.length % 3).toBe(0);
    for (let i = 0; i < lines.length; i += 3) {
      expect(lines[i]).toMatch(/^# HELP ([a-z_]+) .+$/);
      const name = lines[i].split(" ")[2];
      expect(lines[i + 1]).toMatch(new RegExp(`^# TYPE ${name} (counter|gauge)$`));
      expect(lines[i + 2]).toMatch(new RegExp(`^${name} \\d+$`));
    }
  });

  it("integrates all 4 Prometheus metrics end-to-end with Coalescer", async () => {
    const coal = new Coalescer({
      ttl: 25,
      swr: 200,
      maxInflight: 1,
      overflow: "queue",
      maxQueueSize: 1,
      queueTimeoutMs: 500,
    });

    // Populate cache entry and trigger SWR stale revalidation
    await coal.dedupe("swr-key", async () => "v1");
    await sleep(40);
    expect(coal.hasStale("swr-key")).toBe(true);
    const staleVal = await coal.dedupe("swr-key", async () => {
      await sleep(15);
      return "v2";
    });
    expect(staleVal).toBe("v1");
    await sleep(30); // allow background revalidation to settle

    // Trigger 1 queued request and 1 queue-full rejection
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    const p1 = coal.dedupe("slot-1", async () => {
      await gate;
      return "1";
    });
    const p2 = coal.dedupe("slot-2", async () => "2"); // queued
    await expect(coal.dedupe("slot-3", async () => "3")).rejects.toThrow("queue is full");

    release();
    await Promise.all([p1, p2]);

    const prom = coal.toPrometheusMetrics();
    expect(prom).toContain("coalesce_swr_revalidations_total 1");
    expect(prom).toContain("coalesce_queued_requests_total 1");
    expect(prom).toContain("coalesce_queue_rejections_total 1");
    expect(prom).toContain(`coalesce_active_cache_entries ${coal.cacheSize}`);
    expect(coal.cacheSize).toBeGreaterThanOrEqual(1);
  });
});

// ═══════════════════════════════════════════════════════════════════════
// 4. src/otel.ts — TracedCoalescer attributes
// ═══════════════════════════════════════════════════════════════════════

describe("src/otel.ts regressions", () => {
  it("reports coalesce.is_cache_hit = true and coalesce.is_shared_result = true on stale SWR hits", async () => {
    const coal = new Coalescer({ ttl: 25, swr: 250 });
    const tracer = new RecordingTracer();
    const traced = new TracedCoalescer(coal, { tracer });

    // Initial cold miss
    expect(await traced.dedupe("k", async () => "v1")).toBe("v1");
    expect(tracer.spans[0].attributes["coalesce.is_cache_hit"]).toBe(false);
    expect(tracer.spans[0].attributes["coalesce.is_shared_result"]).toBe(false);

    // Fresh TTL cache hit
    expect(await traced.dedupe("k", async () => "v2")).toBe("v1");
    expect(tracer.spans[1].attributes["coalesce.is_cache_hit"]).toBe(true);
    expect(tracer.spans[1].attributes["coalesce.is_shared_result"]).toBe(true);

    // Wait into SWR stale window
    await sleep(40);
    expect(coal.hasCached("k")).toBe(false);
    expect(coal.hasStale("k")).toBe(true);

    const stale = await traced.dedupe("k", async () => {
      await sleep(30);
      return "v3";
    });
    expect(stale).toBe("v1");
    expect(tracer.spans[2].attributes["coalesce.is_cache_hit"]).toBe(true);
    expect(tracer.spans[2].attributes["coalesce.is_shared_result"]).toBe(true);
    expect(tracer.spans[2].attributes["coalesce.is_origin_executor"]).toBeUndefined();
    expect(tracer.spans[2].status.code).toBe(1);
    expect(tracer.spans[2].ended).toBe(true);

    await sleep(50); // let background revalidation finish cleanly
  });

  it("handles fast/sync SWR revalidation and nested cold-miss / re-entrant calls inside SWR background", async () => {
    const coal = new Coalescer({ ttl: 20, swr: 500 });
    const tracer = new RecordingTracer();
    const traced = new TracedCoalescer(coal, { tracer });

    // 1. Fast/sync SWR revalidation function still reports stale hit as shared without origin executor
    expect(await traced.dedupe("sync-swr", () => "v1")).toBe("v1");
    await sleep(35);
    expect(coal.hasStale("sync-swr")).toBe(true);
    expect(await traced.dedupe("sync-swr", () => "v2")).toBe("v1");
    const syncStaleSpan = tracer.spans[1];
    expect(syncStaleSpan.attributes["coalesce.is_cache_hit"]).toBe(true);
    expect(syncStaleSpan.attributes["coalesce.is_shared_result"]).toBe(true);
    expect(syncStaleSpan.attributes["coalesce.is_origin_executor"]).toBeUndefined();

    // 2. Nested cold-miss child and re-entrant parent calls inside an SWR background revalidation
    expect(await traced.dedupe("parent", async () => "p1")).toBe("p1");
    await sleep(35);
    expect(coal.hasStale("parent")).toBe(true);

    let bgDone!: () => void;
    const bgFinished = new Promise<void>((r) => (bgDone = r));
    let nestedChildVal: string | undefined;
    let reentrantParentVal: string | undefined;

    const parentStale = await traced.dedupe("parent", async () => {
      nestedChildVal = await traced.dedupe("child", async () => "fresh-child");
      reentrantParentVal = await traced.dedupe("parent", async () => "reentrant-parent");
      bgDone();
      return "p2";
    });
    expect(parentStale).toBe("p1");
    await bgFinished;

    expect(nestedChildVal).toBe("fresh-child");
    expect(reentrantParentVal).toBe("reentrant-parent");

    const parentStaleSpan = tracer.spans[3];
    const childSpan = tracer.spans.find((s) => s.attributes["coalesce.key"] === "child")!;
    const reentrantSpan = tracer.spans.filter((s) => s.attributes["coalesce.key"] === "parent")[2];

    expect(parentStaleSpan.attributes["coalesce.is_cache_hit"]).toBe(true);
    expect(parentStaleSpan.attributes["coalesce.is_shared_result"]).toBe(true);
    expect(parentStaleSpan.attributes["coalesce.is_origin_executor"]).toBeUndefined();

    expect(childSpan.attributes["coalesce.is_cache_hit"]).toBe(false);
    expect(childSpan.attributes["coalesce.is_origin_executor"]).toBe(true);
    expect(childSpan.attributes["coalesce.is_shared_result"]).toBe(false);

    expect(reentrantSpan.attributes["coalesce.is_origin_executor"]).toBe(true);
    expect(reentrantSpan.attributes["coalesce.is_shared_result"]).toBe(false);
  });

  it("keeps coalesce.is_shared_result = true on shared-flight success and shared-flight origin error", async () => {
    const coal = new Coalescer();
    const tracer = new RecordingTracer();
    const traced = new TracedCoalescer(coal, { tracer });

    // Shared success
    await Promise.all([
      traced.dedupe("ok", async () => {
        await sleep(15);
        return "val";
      }),
      traced.dedupe("ok", async () => "val"),
    ]);
    expect(tracer.spans[0].attributes["coalesce.is_shared_result"]).toBe(false);
    expect(tracer.spans[1].attributes["coalesce.is_shared_result"]).toBe(true);

    // Shared origin error (no fallback, no local abort)
    const results = await Promise.allSettled([
      traced.dedupe("fail", async () => {
        await sleep(15);
        throw new Error("origin boom");
      }),
      traced.dedupe("fail", async () => "never-runs"),
    ]);
    expect(results[0].status).toBe("rejected");
    expect(results[1].status).toBe("rejected");
    expect(tracer.spans[2].attributes["coalesce.is_shared_result"]).toBe(false);
    expect(tracer.spans[3].attributes["coalesce.is_shared_result"]).toBe(true);
  });

  it("sets coalesce.is_shared_result = false on pre-aborted and mid-flight caller-aborted signals", async () => {
    const coal = new Coalescer();
    const tracer = new RecordingTracer();
    const traced = new TracedCoalescer(coal, { tracer });

    // 1. Pre-aborted signal
    const preAc = new AbortController();
    preAc.abort();
    await expect(
      traced.dedupe("pre", async () => "v", { signal: preAc.signal })
    ).rejects.toThrow();
    expect(tracer.spans[0].attributes["coalesce.is_shared_result"]).toBe(false);
    expect(tracer.spans[0].status.code).toBe(2);
    expect(tracer.spans[0].ended).toBe(true);

    // 2. Caller-aborted signal while piggybacking on another caller's flight
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    const midAc = new AbortController();

    const leader = traced.dedupe("mid", async () => {
      await gate;
      return "done";
    });
    const abortedWaiter = traced.dedupe("mid", async () => "never", {
      signal: midAc.signal,
    });
    const survivingWaiter = traced.dedupe("mid", async () => "never");

    midAc.abort();
    await expect(abortedWaiter).rejects.toThrow();

    release();
    expect(await leader).toBe("done");
    expect(await survivingWaiter).toBe("done");

    expect(tracer.spans[1].attributes["coalesce.is_shared_result"]).toBe(false); // leader
    expect(tracer.spans[2].attributes["coalesce.is_shared_result"]).toBe(false); // aborted waiter
    expect(tracer.spans[3].attributes["coalesce.is_shared_result"]).toBe(true); // surviving waiter
  });

  it("sets coalesce.is_shared_result = false on CircuitBreakerOpenError", async () => {
    const coal = new Coalescer({
      circuitBreaker: { failureThreshold: 1, resetTimeoutMs: 5_000 },
    });
    const tracer = new RecordingTracer();
    const traced = new TracedCoalescer(coal, { tracer });

    // Trip the circuit breaker
    await expect(
      traced.dedupe("trip", async () => {
        throw new Error("downstream down");
      })
    ).rejects.toThrow("downstream down");
    expect(tracer.spans[0].attributes["coalesce.is_shared_result"]).toBe(false);

    // Rejected locally by open circuit breaker
    await expect(traced.dedupe("blocked", async () => "ok")).rejects.toBeInstanceOf(
      CircuitBreakerOpenError
    );
    expect(tracer.spans[1].attributes["coalesce.is_shared_result"]).toBe(false);
    expect(tracer.spans[1].status.code).toBe(2);
    expect(tracer.spans[1].ended).toBe(true);
  });

  it("sets coalesce.is_shared_result = false on maxInflight overflow rejection", async () => {
    const coal = new Coalescer({ maxInflight: 1, overflow: "reject" });
    const tracer = new RecordingTracer();
    const traced = new TracedCoalescer(coal, { tracer });

    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    const p1 = traced.dedupe("k1", async () => {
      await gate;
      return "1";
    });

    await expect(traced.dedupe("k2", async () => "2")).rejects.toThrow("maxInflight");
    expect(tracer.spans[1].attributes["coalesce.is_shared_result"]).toBe(false);

    release();
    await p1;
    expect(tracer.spans[0].attributes["coalesce.is_shared_result"]).toBe(false);
  });

  it("sets coalesce.is_shared_result = false on queue-full, queue-timeout, and queued-abort rejections", async () => {
    const coal = new Coalescer({
      maxInflight: 1,
      overflow: "queue",
      maxQueueSize: 2,
      queueTimeoutMs: 35,
    });
    const tracer = new RecordingTracer();
    const traced = new TracedCoalescer(coal, { tracer });

    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    const p1 = traced.dedupe("slot", async () => {
      await gate;
      return "ok";
    });

    const qAc = new AbortController();
    const qTimeout = traced.dedupe("q-timeout", async () => "t");
    const qAborted = traced.dedupe("q-abort", async () => "a", { signal: qAc.signal });
    const qFull = traced.dedupe("q-full", async () => "f");

    await expect(qFull).rejects.toThrow("queue is full");
    qAc.abort();
    await expect(qAborted).rejects.toThrow();
    await expect(qTimeout).rejects.toThrow("queue timeout");

    release();
    await p1;

    // Span order: 0=slot, 1=q-timeout, 2=q-abort, 3=q-full
    expect(tracer.spans[1].attributes["coalesce.is_shared_result"]).toBe(false);
    expect(tracer.spans[2].attributes["coalesce.is_shared_result"]).toBe(false);
    expect(tracer.spans[3].attributes["coalesce.is_shared_result"]).toBe(false);
  });

  it("sets coalesce.is_shared_result = false when caller's own options.fallback handles an error locally", async () => {
    // Case A: Waiter shares a failing flight, but its own fallback handles the error locally
    const coal = new Coalescer();
    const tracer = new RecordingTracer();
    const traced = new TracedCoalescer(coal, { tracer });

    const [leaderRes, fallbackWaiterRes, plainWaiterRes] = await Promise.allSettled([
      traced.dedupe("shared-fail", async () => {
        await sleep(15);
        throw new Error("origin failure");
      }),
      traced.dedupe("shared-fail", async () => "never", {
        fallback: (err) => `degraded:${err.message}`,
      }),
      traced.dedupe("shared-fail", async () => "never"),
    ]);

    expect(leaderRes.status).toBe("rejected");
    expect(fallbackWaiterRes).toEqual({
      status: "fulfilled",
      value: "degraded:origin failure",
    });
    expect(plainWaiterRes.status).toBe("rejected");

    expect(tracer.spans[0].attributes["coalesce.is_shared_result"]).toBe(false); // leader
    expect(tracer.spans[1].attributes["coalesce.is_shared_result"]).toBe(false); // local fallback
    expect(tracer.spans[2].attributes["coalesce.is_shared_result"]).toBe(true); // shared flight error

    // Case B: Circuit breaker OPEN handled by caller's own fallback
    const cbCoal = new Coalescer({
      circuitBreaker: { failureThreshold: 1, resetTimeoutMs: 5_000 },
    });
    const cbTracer = new RecordingTracer();
    const cbTraced = new TracedCoalescer(cbCoal, { tracer: cbTracer });

    await expect(
      cbTraced.dedupe("trip", async () => {
        throw new Error("boom");
      })
    ).rejects.toThrow("boom");

    const degraded = await cbTraced.dedupe("open-key", async () => "never", {
      fallback: () => "cb-fallback",
    });
    expect(degraded).toBe("cb-fallback");
    expect(cbTracer.spans[1].attributes["coalesce.is_shared_result"]).toBe(false);
    expect(cbTracer.spans[1].status.code).toBe(1);

    // Case C: Waiter's own fallback throws its own error
    const [r1, r2] = await Promise.allSettled([
      traced.dedupe("fallback-throws", async () => {
        await sleep(10);
        throw new Error("origin err");
      }),
      traced.dedupe("fallback-throws", async () => "never", {
        fallback: () => {
          throw new Error("local fallback err");
        },
      }),
    ]);
    expect(r1.status).toBe("rejected");
    expect(r2.status).toBe("rejected");
    expect(tracer.spans[4].attributes["coalesce.is_shared_result"]).toBe(false);
  });
});
