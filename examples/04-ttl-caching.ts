/**
 * Example 4: TTL Caching and Invalidation
 *
 * Demonstrates setting a TTL window so that callers arriving *after*
 * the initial request has completed still receive the cached result.
 */

import { Coalescer } from "../src/index.js";

let originFetches = 0;

async function fetchExchangeRate(pair: string) {
  originFetches++;
  console.log(`  --> [Origin] Fetching live exchange rate for ${pair}...`);
  await new Promise((resolve) => setTimeout(resolve, 100));
  return { pair, rate: 1.085 + Math.random() * 0.01, timestamp: Date.now() };
}

async function main() {
  const coal = new Coalescer({
    ttl: 1500, // Cache results for 1.5 seconds after resolution
    onExpire(key) {
      console.log(`[Event] TTL expired for key: ${key}`);
    },
  });

  console.log("=== 1. First call (populates cache) ===");
  const r1 = await coal.dedupe("rate:EURUSD", () => fetchExchangeRate("EURUSD"));
  console.log("Call 1 result:", r1.rate);
  console.log(`Cache size: ${coal.cacheSize}, hasCached: ${coal.hasCached("rate:EURUSD")}`);

  console.log("\n=== 2. Subsequent call after 500ms (within TTL window) ===");
  await new Promise((resolve) => setTimeout(resolve, 500));
  const r2 = await coal.dedupe("rate:EURUSD", () => fetchExchangeRate("EURUSD"));
  console.log("Call 2 result (cached):", r2.rate);
  console.log(`Origin fetches made so far: ${originFetches} (expected: 1)`);

  console.log("\n=== 3. Manual invalidation ===");
  console.log("Invalidating 'rate:EURUSD' manually...");
  coal.invalidate("rate:EURUSD");
  console.log(`hasCached after invalidate: ${coal.hasCached("rate:EURUSD")}`);

  const r3 = await coal.dedupe("rate:EURUSD", () => fetchExchangeRate("EURUSD"));
  console.log("Call 3 result (fresh after invalidate):", r3.rate);
  console.log(`Origin fetches made so far: ${originFetches} (expected: 2)`);

  console.log("\n=== 4. Waiting for natural TTL expiration (1.6s) ===");
  await new Promise((resolve) => setTimeout(resolve, 1600));
  console.log(`hasCached after TTL expiration: ${coal.hasCached("rate:EURUSD")}`);

  await coal.dedupe("rate:EURUSD", () => fetchExchangeRate("EURUSD"));
  console.log(`Origin fetches after expiration: ${originFetches} (expected: 3)`);
}

main().catch(console.error);
