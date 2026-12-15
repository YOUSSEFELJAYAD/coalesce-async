import { describe, it, expect, vi } from "vitest";
import {
  Coalescer,
  CircuitBreakerOpenError,
  coalescedGraphQL,
  RedisDistributedCoalescer,
  type RedisClientLike,
  TracedCoalescer,
  type TracerLike,
  type SpanLike,
} from "../src/index.js";
import { EventEmitter } from "node:events";

function delay(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

// In-memory mock Redis cluster
class MockClusterRedis extends EventEmitter implements RedisClientLike {
  public store = new Map<string, { value: string; expiresAt: number }>();

  async get(key: string): Promise<string | null> {
    const item = this.store.get(key);
    if (!item) return null;
    if (Date.now() > item.expiresAt) {
      this.store.delete(key);
      return null;
    }
    return item.value;
  }

  async set(key: string, value: string, mode: "PX" | "EX", duration: number, flag: "NX" | "XX"): Promise<string | null> {
    const item = this.store.get(key);
    const exists = !!item && Date.now() <= item.expiresAt;
    // NX: only if absent. XX: only if present (as Redis does).
    if (flag === "XX" ? !exists : exists) {
      return null; // Key already locked
    }
    const ttlMs = mode === "PX" ? duration : duration * 1000;
    this.store.set(key, { value, expiresAt: Date.now() + ttlMs });
    return "OK";
  }

  async publish(channel: string, message: string): Promise<number> {
    queueMicrotask(() => this.emit("message", channel, message));
    return 1;
  }

  async subscribe(): Promise<unknown> {
    return "OK";
  }

  async unsubscribe(): Promise<unknown> {
    return "OK";
  }
}

// Mock Tracer for OTel
class ConcurrencyMockTracer implements TracerLike {
  public spans: Array<{ name: string; attrs: Record<string, unknown>; ended: boolean; code: number }> = [];

  startSpan(name: string, options?: { attributes?: Record<string, unknown> }): SpanLike {
    const spanRecord = {
      name,
      attrs: { ...options?.attributes },
      ended: false,
      code: 0,
    };
    this.spans.push(spanRecord);

    return {
      setAttribute(k: string, v: string | number | boolean) {
        spanRecord.attrs[k] = v;
        return this;
      },
      recordException() {},
      setStatus(s: { code: number }) {
        spanRecord.code = s.code;
        return this;
      },
      end() {
        spanRecord.ended = true;
      },
      spanContext() {
        return { traceId: "t-1", spanId: "s-1" };
      },
    };
  }
}

describe("100 Concurrent Callers: Advanced Features Stress Suite", () => {
  // ─── 1. SWR under 100 Concurrency ──────────────────────────────────
  it("serves 100 concurrent callers instantly with stale data and triggers only 1 background revalidation", async () => {
    let backgroundRevalidations = 0;
    let originFetches = 0;

    const coal = new Coalescer({
      ttl: 30,  // Fresh for 30ms
      swr: 100, // Stale window for next 100ms
      onRevalidate() {
        backgroundRevalidations++;
      },
    });

    async function fetchPricing() {
      originFetches++;
      await delay(40);
      return { price: 100 + originFetches };
    }

    // Initial fetch to populate cache with { price: 101 }
    await coal.dedupe("stock:NVDA", fetchPricing);
    expect(originFetches).toBe(1);

    // Wait until past TTL (45ms), entering the SWR window
    await delay(45);

    // 100 concurrent callers arrive in the SWR window
    const t0 = Date.now();
    const callers = Array.from({ length: 100 }, () =>
      coal.dedupe("stock:NVDA", fetchPricing)
    );

    const results = await Promise.all(callers);
    const elapsed = Date.now() - t0;

    // All 100 callers got the stale response instantly (0-15ms, not waiting 40ms)
    expect(elapsed).toBeLessThan(30);
    expect(results).toHaveLength(100);
    expect(results.every((r) => r.price === 101)).toBe(true);

    // Only 1 background revalidation was triggered (not 100!)
    expect(backgroundRevalidations).toBe(1);

    // Wait for the single background revalidation to complete
    await delay(60);
    expect(originFetches).toBe(2);

    // Subsequent call now receives freshly updated value { price: 102 }
    const fresh = await coal.dedupe("stock:NVDA", fetchPricing);
    expect(fresh.price === 102).toBe(true);
  });

  // ─── 2. Automatic Retry under 100 Concurrency ─────────────────────
  it("retries a failing call for 100 concurrent callers, executing only 1 sequence of retries", async () => {
    let rawExecutionAttempts = 0;
    const coal = new Coalescer({
      retry: {
        attempts: 3,
        backoffMs: 15,
        jitter: false,
      },
    });

    async function flakyDownstream() {
      rawExecutionAttempts++;
      if (rawExecutionAttempts < 3) {
        throw new Error("Temporary network timeout");
      }
      return "SUCCESS_DATA";
    }

    // 100 callers hit the flaky downstream simultaneously
    const callers = Array.from({ length: 100 }, () =>
      coal.dedupe("flaky:service", flakyDownstream)
    );

    const results = await Promise.all(callers);

    expect(results).toHaveLength(100);
    expect(results.every((r) => r === "SUCCESS_DATA")).toBe(true);

    // Underlying operation ran 3 attempts (1 initial + 2 retries), NOT 300 attempts!
    expect(rawExecutionAttempts).toBe(3);
    expect(coal.getMetrics().retriedAttempts).toBe(2);
  });

  // ─── 3. Circuit Breaker under 100 Concurrency ─────────────────────
  it("fast-fails 100 concurrent callers immediately when circuit is OPEN without touching backend", async () => {
    let backendHits = 0;
    const coal = new Coalescer({
      circuitBreaker: {
        failureThreshold: 2,
        resetTimeoutMs: 500,
      },
    });

    async function deadService() {
      backendHits++;
      throw new Error("Downstream connection refused");
    }

    // Trip circuit with 2 failures
    await coal.dedupe("broken:service", deadService).catch(() => {});
    await coal.dedupe("broken:service", deadService).catch(() => {});
    expect(backendHits).toBe(2);

    // Now circuit is OPEN: launch 100 simultaneous requests
    const callers = Array.from({ length: 100 }, () =>
      coal.dedupe("broken:service", deadService)
    );

    const settled = await Promise.allSettled(callers);

    expect(settled).toHaveLength(100);
    // All 100 callers were fast-failed by Circuit Breaker
    expect(
      settled.every(
        (r) =>
          r.status === "rejected" &&
          (r as PromiseRejectedResult).reason instanceof CircuitBreakerOpenError
      )
    ).toBe(true);

    // Backend hits remained 2! Backend was completely protected from all 100 requests.
    expect(backendHits).toBe(2);
  });

  // ─── 4. DataLoader Batcher under 100 Concurrency ──────────────────
  it("batches 100 concurrent loads across 10 IDs into exactly 1 bulk query", async () => {
    let bulkQueriesDispatched = 0;
    let queriedKeyBatches: number[][] = [];

    const coal = new Coalescer();
    const batcher = coal.createBatcher<number, { id: number; name: string }>({
      maxBatchSize: 100,
      async batchFn(keys) {
        bulkQueriesDispatched++;
        queriedKeyBatches.push(keys);
        await delay(20);
        return keys.map((id) => ({ id, name: `User #${id}` }));
      },
    });

    // 100 callers request IDs 0-9 (10 callers per ID)
    const callers = Array.from({ length: 100 }, (_, i) => {
      const id = i % 10;
      return batcher.load(id);
    });

    const results = await Promise.all(callers);

    expect(results).toHaveLength(100);
    // Dispatched in exactly 1 bulk query
    expect(bulkQueriesDispatched).toBe(1);
    // Deduplicated inside the batch: exactly 10 distinct IDs queried
    expect(queriedKeyBatches[0]).toHaveLength(10);
    // All 100 callers got their correct ID
    results.forEach((res, i) => {
      expect(res.id).toBe(i % 10);
    });
  });

  // ─── 5. Queueing Mode on maxInflight with 100 Callers ──────────────
  it("smoothly buffers and processes 100 requests with maxInflight=10 queue without error", async () => {
    const coal = new Coalescer({
      maxInflight: 10,
      overflow: "queue",
      maxQueueSize: 100,
      queueTimeoutMs: 10000,
    });

    let currentConcurrency = 0;
    let peakConcurrency = 0;

    async function worker(id: number) {
      currentConcurrency++;
      peakConcurrency = Math.max(peakConcurrency, currentConcurrency);
      await delay(25);
      currentConcurrency--;
      return `result-${id}`;
    }

    // 100 distinct keys launched at once
    const callers = Array.from({ length: 100 }, (_, i) =>
      coal.dedupe(`task:${i}`, () => worker(i))
    );

    const results = await Promise.all(callers);

    expect(results).toHaveLength(100);
    // Concurrency was strictly throttled to 10
    expect(peakConcurrency).toBeLessThanOrEqual(10);
    expect(coal.size).toBe(0);
    expect(coal.queueSize).toBe(0);
  });

  // ─── 6. Multi-Pod Redis Coalescer with 100 Callers Across 10 Pods ──
  it("coalesces 100 concurrent callers across 10 pods into exactly 1 database execution", async () => {
    const sharedRedis = new MockClusterRedis();

    // 10 simulated Kubernetes pods sharing the same Redis cluster
    const pods = Array.from({ length: 10 }, () =>
      new RedisDistributedCoalescer({ redis: sharedRedis, prefix: "prod:" })
    );

    let clusterDatabaseQueries = 0;
    async function executeClusterQuery() {
      clusterDatabaseQueries++;
      await delay(50);
      return { sku: "IPHONE-16", price: 1199, currency: "USD" };
    }

    // Each pod receives 10 concurrent requests = 100 total concurrent cluster requests
    const clusterCallers: Promise<{ sku: string; price: number }>[] = [];
    for (const pod of pods) {
      for (let i = 0; i < 10; i++) {
        clusterCallers.push(
          pod.dedupe("product:IPHONE-16", executeClusterQuery)
        );
      }
    }

    const results = await Promise.all(clusterCallers);

    expect(results).toHaveLength(100);
    // Crucial check: Only ONE database query executed across the ENTIRE 10-pod cluster!
    expect(clusterDatabaseQueries).toBe(1);
    expect(results.every((r) => r.sku === "IPHONE-16" && r.price === 1199)).toBe(true);
  });

  // ─── 7. GraphQL Deduplication with 100 Concurrent Queries ─────────
  it("coalesces 100 concurrent GraphQL queries into exactly 1 network execution", async () => {
    let networkQueriesDispatched = 0;

    const rawClient = {
      async query(req: { query: string; variables?: Record<string, unknown> }) {
        networkQueriesDispatched++;
        await delay(35);
        return { data: { order: { id: req.variables?.orderId, total: 350.0 } } };
      },
    };

    const client = coalescedGraphQL(rawClient);

    const queryStr = `
      query GetOrder($orderId: ID!) {
        order(id: $orderId) {
          total
        }
      }
    `;

    const callers = Array.from({ length: 100 }, () =>
      client.query({ query: queryStr, variables: { orderId: "ORD-999" } })
    );

    const responses = (await Promise.all(callers)) as Array<{
      data: { order: { id: string; total: number } };
    }>;

    expect(responses).toHaveLength(100);
    expect(networkQueriesDispatched).toBe(1);
    expect(responses.every((res) => res.data.order.id === "ORD-999")).toBe(true);
  });

  // ─── 8. OpenTelemetry Traced Coalescer with 100 Concurrent Callers ─
  it("records 1 flight span and 99 shared waiter results for 100 concurrent callers", async () => {
    const coal = new Coalescer();
    const tracer = new ConcurrencyMockTracer();
    const traced = new TracedCoalescer(coal, { tracer });

    async function loadItem() {
      await delay(30);
      return { id: "item-500", active: true };
    }

    const callers = Array.from({ length: 100 }, () =>
      traced.dedupe("item:500", loadItem)
    );

    const results = await Promise.all(callers);

    expect(results).toHaveLength(100);
    expect(tracer.spans).toHaveLength(100);

    // Exactly 1 root flight span
    const flightSpans = tracer.spans.filter((s) => s.name === "coalesce.flight");
    // 99 piggybacking waiter spans
    const waiterSpans = tracer.spans.filter((s) => s.name === "coalesce.waiter");

    expect(flightSpans).toHaveLength(1);
    expect(waiterSpans).toHaveLength(99);
    expect(waiterSpans.every(s => s.attrs["coalesce.is_shared_result"] === true)).toBe(true);

    expect(flightSpans[0].attrs["coalesce.is_origin_executor"]).toBe(true);
    expect(tracer.spans.every((s) => s.ended)).toBe(true);
  });
});
