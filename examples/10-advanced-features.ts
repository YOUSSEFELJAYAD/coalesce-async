/**
 * Example 10: Advanced Features Showcase
 *
 * Demonstrates:
 * 1. Stale-While-Revalidate (SWR): 0ms instant response + background refresh
 * 2. Automatic Retry with Exponential Backoff
 * 3. Circuit Breaker: fast-failing downstream during outages
 * 4. DataLoader-style Batching: combining individual loads into 1 bulk query
 * 5. Queueing on maxInflight: smooth buffering without errors
 * 6. GraphQL Query Deduplication
 * 7. Fallback / Graceful Degradation
 * 8. Real-time Prometheus Metrics Exporter
 */

import {
  Coalescer,
  coalescedGraphQL,
  CircuitBreakerOpenError,
} from "../src/index.js";

function delay(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function main() {
  console.log("===============================================================");
  console.log("        COALESCE-ASYNC: ADVANCED FEATURES SHOWCASE             ");
  console.log("===============================================================\n");

  // ─── 1. Stale-While-Revalidate (SWR) ──────────────────────────────
  console.log("--- 1. Stale-While-Revalidate (SWR) ---");
  let originFetches = 0;
  const swrCoal = new Coalescer({
    ttl: 100, // fresh for 100ms
    swr: 200, // serve stale for next 200ms while refreshing in background
    onRevalidate: (k) => console.log(`  [SWR] Triggered background revalidation for "${k}"`),
  });

  async function fetchUserProfile() {
    originFetches++;
    await delay(50); // slow origin
    return { name: "Alice", version: originFetches };
  }

  // Initial call (populates cache)
  const user1 = await swrCoal.dedupe("profile:alice", fetchUserProfile);
  console.log("  Initial call (fresh):", user1);

  // Wait until past TTL (120ms), entering SWR window
  await delay(120);

  // Second call: Returns STALE data in ~0ms, does not block on 50ms origin delay!
  const t0 = Date.now();
  const userStale = await swrCoal.dedupe("profile:alice", fetchUserProfile);
  const elapsed = Date.now() - t0;
  console.log(`  SWR Call result: ${JSON.stringify(userStale)} (Served in ${elapsed}ms!)`);

  // Wait for background revalidation to complete
  await delay(80);

  // Third call: Returns newly refreshed data
  const userFresh = await swrCoal.dedupe("profile:alice", fetchUserProfile);
  console.log("  Call after background revalidation:", userFresh);
  console.log(`  Total origin fetches: ${originFetches}\n`);

  // ─── 2. Automatic Retry with Exponential Backoff ──────────────────
  console.log("--- 2. Automatic Retry with Backoff ---");
  let attempts = 0;
  const retryCoal = new Coalescer({
    retry: {
      attempts: 3,
      backoffMs: 20,
      jitter: false,
      onRetry: (att, err, delayMs) => {
        console.log(`  [Retry] Attempt ${att} failed (${(err as Error).message}). Retrying in ${delayMs}ms...`);
      },
    },
  });

  const recoveredData = await retryCoal.dedupe("flaky-api", async () => {
    attempts++;
    if (attempts < 3) throw new Error("Connection reset by peer");
    return { status: "SUCCESS_AFTER_RETRY", attempts };
  });

  console.log("  Final result:", recoveredData, "\n");

  // ─── 3. Circuit Breaker Protection ────────────────────────────────
  console.log("--- 3. Circuit Breaker ---");
  let downcalls = 0;
  const cbCoal = new Coalescer({
    circuitBreaker: {
      failureThreshold: 2,
      resetTimeoutMs: 150,
      onStateChange: (state, prev) => console.log(`  [Circuit Breaker] Transitioned from ${prev} -> ${state}`),
    },
  });

  async function failingBackend() {
    downcalls++;
    throw new Error("Downstream outage 500");
  }

  // Trip circuit with 2 failures
  await cbCoal.dedupe("bad-endpoint", failingBackend).catch(() => {});
  await cbCoal.dedupe("bad-endpoint", failingBackend).catch(() => {});

  // 3rd call: Circuit is OPEN -> Fast-fails immediately without hitting backend!
  try {
    await cbCoal.dedupe("bad-endpoint", failingBackend);
  } catch (err) {
    if (err instanceof CircuitBreakerOpenError) {
      console.log(`  [Fast-Fail] Request blocked by circuit breaker: "${err.message}"`);
      console.log(`  Downstream calls made: ${downcalls} (downstream was protected from 3rd call)`);
    }
  }
  console.log();

  // ─── 4. DataLoader-style Micro-Batching ───────────────────────────
  console.log("--- 4. DataLoader-style Micro-Batching ---");
  const batcherCoal = new Coalescer();

  let sqlQueries = 0;
  const userBatcher = batcherCoal.createBatcher<number, { id: number; name: string }>({
    maxBatchSize: 50,
    async batchFn(ids) {
      sqlQueries++;
      console.log(`  [SQL] SELECT * FROM users WHERE id IN (${ids.join(", ")})`);
      await delay(25);
      return ids.map((id) => ({ id, name: `User #${id}` }));
    },
  });

  // Multiple components request users 10, 20, 10, 30 in the same tick:
  const [u1, u2, u1Dupe, u3] = await Promise.all([
    userBatcher.load(10),
    userBatcher.load(20),
    userBatcher.load(10), // deduplicated inside batch!
    userBatcher.load(30),
  ]);

  console.log("  Results:", u1.name, u2.name, u1Dupe.name, u3.name);
  console.log(`  SQL Queries dispatched: ${sqlQueries} (expected: 1)\n`);

  // ─── 5. Queueing Mode on maxInflight ──────────────────────────────
  console.log("--- 5. Queueing Mode on maxInflight ---");
  const queueCoal = new Coalescer({
    maxInflight: 2, // Only allow 2 concurrent flights
    overflow: "queue",
    maxQueueSize: 20,
  });

  let activeSimultaneous = 0;
  let maxObserved = 0;

  async function worker(id: number) {
    activeSimultaneous++;
    maxObserved = Math.max(maxObserved, activeSimultaneous);
    await delay(40);
    activeSimultaneous--;
    return `done-${id}`;
  }

  // 4 items launched: 2 run immediately, 2 buffer in queue
  console.log("  Launching 4 tasks with maxInflight=2 (overflow: queue)...");
  const qTasks = await Promise.all([
    queueCoal.dedupe("q1", () => worker(1)),
    queueCoal.dedupe("q2", () => worker(2)),
    queueCoal.dedupe("q3", () => worker(3)),
    queueCoal.dedupe("q4", () => worker(4)),
  ]);

  console.log("  All 4 tasks completed smoothly:", qTasks);
  console.log(`  Max simultaneous executions: ${maxObserved} (never exceeded limit of 2)\n`);

  // ─── 6. GraphQL Query Deduplication ───────────────────────────────
  console.log("--- 6. GraphQL Query Deduplication ---");
  let gqlCalls = 0;
  const mockGqlClient = {
    async query(req: { query: string; variables?: Record<string, unknown> }) {
      gqlCalls++;
      await delay(30);
      return { data: { product: { id: req.variables?.id, price: 49.99 } } };
    },
  };

  const gql = coalescedGraphQL(mockGqlClient);

  const [gqlRes1, gqlRes2] = await Promise.all([
    gql.query({ query: "query GetProduct($id: ID!) { product(id: $id) { price } }", variables: { id: "P-100" } }),
    gql.query({ query: "query GetProduct($id: ID!) { product(id: $id) { price } }", variables: { id: "P-100" } }),
  ]);

  console.log("  GraphQL responses received:", gqlRes1);
  console.log(`  Actual network queries sent: ${gqlCalls} (expected: 1)\n`);

  // ─── 7. Fallback / Graceful Degradation ───────────────────────────
  console.log("--- 7. Fallback / Graceful Degradation ---");
  const fallbackCoal = new Coalescer();

  const safeResult = await fallbackCoal.dedupe(
    "analytics-feed",
    async () => {
      throw new Error("Analytics cluster 503 unavailable");
    },
    {
      fallback: (err) => ({
        warning: "Degraded snapshot served",
        error: err.message,
        metrics: { visitors: 0, live: false },
      }),
    }
  );

  console.log("  Degraded response delivered without throwing:", safeResult, "\n");

  // ─── 8. Prometheus Metrics Export ─────────────────────────────────
  console.log("--- 8. Real-time Prometheus Metrics ---");
  console.log(swrCoal.toPrometheusMetrics());
}

main().catch(console.error);
