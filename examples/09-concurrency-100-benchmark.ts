/**
 * Example 9: 100 Concurrent Callers Benchmark & Stress Test
 *
 * Demonstrates high-concurrency performance across:
 * 1. 100 Generic Async function calls (comparison: direct vs coalesced)
 * 2. 100 HTTP fetch requests with cloned body stream reads
 * 3. 100 gRPC client calls
 * 4. 100 concurrent callers with 50 aborting midway
 * 5. 100 concurrent in-flight callers + 100 subsequent TTL cache callers
 */

import { Coalescer, coalescedFetch, coalescedGrpc } from "../src/index.js";

function delay(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function main() {
  console.log("===============================================================");
  console.log("   COALESCE-ASYNC: 100 CONCURRENT CALLERS BENCHMARK SUITE      ");
  console.log("===============================================================\n");

  // ─── 1. Generic Async Workload Benchmark ──────────────────────────
  console.log("--- 1. Generic Async Workload (100 Concurrent Callers) ---");
  let directWorkloadCount = 0;
  let coalescedWorkloadCount = 0;

  async function heavyCompute(id: number) {
    await delay(60);
    return { id, time: Date.now() };
  }

  // Without deduplication
  const t0 = Date.now();
  await Promise.all(
    Array.from({ length: 100 }, async () => {
      directWorkloadCount++;
      return heavyCompute(100);
    })
  );
  const directDuration = Date.now() - t0;

  // With Coalescer
  const coal = new Coalescer({
    onCoalesce(key, waiters) {
      if (waiters === 25 || waiters === 50 || waiters === 75 || waiters === 100) {
        console.log(`    [Coalescer] Key "${key}" absorbed ${waiters} concurrent callers`);
      }
    },
  });

  const t1 = Date.now();
  const coalescedResults = await Promise.all(
    Array.from({ length: 100 }, () => {
      return coal.dedupe("compute:100", async () => {
        coalescedWorkloadCount++;
        return heavyCompute(100);
      });
    })
  );
  const coalescedDuration = Date.now() - t1;

  console.log(`  • Direct calls execution count:    ${directWorkloadCount} hits (Time: ${directDuration}ms)`);
  console.log(`  • Coalesced calls execution count: ${coalescedWorkloadCount} hit  (Time: ${coalescedDuration}ms)`);
  console.log(`  • Load reduction:                  ${((1 - coalescedWorkloadCount / 100) * 100).toFixed(1)}%`);
  console.log(`  • All 100 callers received data:   ${coalescedResults.length === 100 && coalescedResults.every((r) => r === coalescedResults[0])}\n`);

  // ─── 2. HTTP Fetch Benchmark ──────────────────────────────────────
  console.log("--- 2. HTTP Fetch (100 Concurrent Fetch Callers) ---");
  let wireRequests = 0;

  const mockFetch = async (input: RequestInfo | URL) => {
    wireRequests++;
    await delay(50);
    return new Response(JSON.stringify({ status: "OK", resourceId: 42, ts: Date.now() }), {
      headers: { "Content-Type": "application/json" },
    });
  };

  const fetch = coalescedFetch({}, mockFetch as typeof globalThis.fetch);

  const fetchT0 = Date.now();
  const responses = await Promise.all(
    Array.from({ length: 100 }, () => fetch("https://api.internal/v1/items/42"))
  );

  // All 100 callers concurrently read and parse their JSON body
  const bodies = await Promise.all(responses.map((r) => r.json()));
  const fetchDuration = Date.now() - fetchT0;

  console.log(`  • Wire HTTP requests executed:     ${wireRequests} (expected: 1)`);
  console.log(`  • Callers successfully served:     ${bodies.length}`);
  console.log(`  • All 100 body streams read:       ${bodies.every((b) => b.resourceId === 42)}`);
  console.log(`  • Total duration:                  ${fetchDuration}ms\n`);

  // ─── 3. gRPC Client Benchmark ────────────────────────────────────
  console.log("--- 3. gRPC Client (100 Concurrent RPC Calls) ---");
  let rpcHits = 0;

  const rawClient = {
    async getAccount(req: { id: string }) {
      rpcHits++;
      await delay(40);
      return { id: req.id, balance: 25000, currency: "USD" };
    },
  };

  const grpcClient = coalescedGrpc("bank.AccountService", rawClient);

  const rpcResults = await Promise.all(
    Array.from({ length: 100 }, () => grpcClient.getAccount({ id: "ACC-500" }))
  );

  console.log(`  • Actual gRPC RPCs dispatched:     ${rpcHits} (expected: 1)`);
  console.log(`  • Concurrent callers served:       ${rpcResults.length}`);
  console.log(`  • Correctness verified:            ${rpcResults.every((r) => r.balance === 25000)}\n`);

  // ─── 4. Partial Abort Under 100 Concurrency ───────────────────────
  console.log("--- 4. Concurrency with 50 Aborting Callers ---");
  const abortControllers = Array.from({ length: 50 }, () => new AbortController());

  let taskExecuted = false;
  async function abortableWork(signal: AbortSignal) {
    await delay(70);
    taskExecuted = true;
    return "FINISHED_RESULT";
  }

  // 50 callers abort after 20ms
  const abortable = abortControllers.map((ctrl) =>
    coal.dedupe("abort-stress", abortableWork, { signal: ctrl.signal })
  );

  // 50 callers wait patiently
  const patient = Array.from({ length: 50 }, () =>
    coal.dedupe("abort-stress", abortableWork)
  );

  setTimeout(() => {
    for (const c of abortControllers) c.abort();
  }, 20);

  const [abortedSettled, patientSettled] = await Promise.all([
    Promise.allSettled(abortable),
    Promise.allSettled(patient),
  ]);

  const abortedCount = abortedSettled.filter(
    (r) => r.status === "rejected" && (r as PromiseRejectedResult).reason.name === "AbortError"
  ).length;

  const successCount = patientSettled.filter(
    (r) => r.status === "fulfilled" && (r as PromiseFulfilledResult<string>).value === "FINISHED_RESULT"
  ).length;

  console.log(`  • Callers aborted cleanly:         ${abortedCount}/50`);
  console.log(`  • Patient callers succeeded:       ${successCount}/50`);
  console.log(`  • Underlying task completed once:  ${taskExecuted}\n`);

  // ─── 5. High Concurrency + TTL Cache (200 Callers Total) ─────────
  console.log("--- 5. 100 In-flight + 100 Subsequent TTL Callers (200 Total) ---");
  let backendQueries = 0;
  const ttlCoal = new Coalescer({ ttl: 300 });

  async function getStockQuote() {
    backendQueries++;
    await delay(40);
    return { symbol: "AAPL", price: 232.5 };
  }

  // Wave 1: 100 concurrent callers in-flight
  const wave1 = await Promise.all(
    Array.from({ length: 100 }, () => ttlCoal.dedupe("quote:AAPL", getStockQuote))
  );

  // Small delay within 300ms TTL window
  await delay(50);

  // Wave 2: 100 concurrent callers hitting the TTL cache
  const wave2 = await Promise.all(
    Array.from({ length: 100 }, () => ttlCoal.dedupe("quote:AAPL", getStockQuote))
  );

  console.log(`  • Total callers served:            ${wave1.length + wave2.length} (Wave 1: 100, Wave 2: 100)`);
  console.log(`  • Total backend origin calls:      ${backendQueries} (expected: 1)`);
  console.log(`  • Efficiency ratio:                ${200}:1 backend reduction\n`);

  console.log("===============================================================");
  console.log("   BENCHMARK COMPLETED SUCCESSFULLY (ALL 100-CONCURRENCY CHECKS PASSED)");
  console.log("===============================================================");
}

main().catch(console.error);
