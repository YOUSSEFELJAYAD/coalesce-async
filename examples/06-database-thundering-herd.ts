/**
 * Example 6: Database Thundering Herd Simulation
 *
 * Simulates a high-traffic scenario where 100 concurrent requests
 * ask for the same database record simultaneously (e.g. flash sale product).
 */

import { Coalescer } from "../src/index.js";

const coal = new Coalescer({
  maxInflight: 50,
  onCoalesce(key, waiters) {
    if (waiters % 25 === 0) {
      console.log(`[Metric] "${key}" coalesced ${waiters} waiters in-flight`);
    }
  },
  onSettle(key, durationMs) {
    console.log(`[Metric] "${key}" settled in ${durationMs}ms`);
  },
});

let dbQueriesExecuted = 0;

async function queryProductFromDb(sku: string) {
  dbQueriesExecuted++;
  // Simulate slow DB query during traffic spike
  await new Promise((resolve) => setTimeout(resolve, 150));
  return {
    sku,
    title: "Limited Edition Smartphone",
    stock: 7,
    price: 999.0,
  };
}

async function main() {
  console.log("Simulating 100 simultaneous web requests hitting the product page...");

  const startTime = Date.now();
  const callerCount = 100;

  const requests = Array.from({ length: callerCount }, (_, i) => {
    return coal.dedupe("product:SKU-990", () => queryProductFromDb("SKU-990"));
  });

  const results = await Promise.all(requests);
  const totalTime = Date.now() - startTime;

  console.log(`\n=== Results ===`);
  console.log(`Total concurrent callers served: ${results.length}`);
  console.log(`Actual DB queries executed:     ${dbQueriesExecuted} (instead of 100!)`);
  console.log(`Total wall-clock time:           ${totalTime}ms`);
  console.log(`Backend load reduction:          ${((1 - dbQueriesExecuted / callerCount) * 100).toFixed(1)}%`);
}

main().catch(console.error);
