/**
 * Example 1: Basic Async Function Deduplication
 *
 * Demonstrates how multiple concurrent callers to an expensive async function
 * share a single execution when using Coalescer.
 */

import { Coalescer } from "../src/index.js";

const coal = new Coalescer({
  onCoalesce(key, waiters) {
    console.log(`[Event] Caller joined in-flight request for "${key}" (Total waiters: ${waiters})`);
  },
  onSettle(key, durationMs, error) {
    console.log(`[Event] Request "${key}" completed in ${durationMs}ms with ${error ? error.message : "success"}`);
  },
});

let actualDbExecutions = 0;

async function fetchUserFromDatabase(userId: number) {
  actualDbExecutions++;
  console.log(`  --> [Database] Executing SELECT * FROM users WHERE id = ${userId} ...`);
  // Simulate network/DB latency
  await new Promise((resolve) => setTimeout(resolve, 300));
  return { id: userId, name: `User ${userId}`, loadedAt: new Date().toISOString() };
}

async function main() {
  console.log("=== Scenario 1: Without Deduplication ===");
  actualDbExecutions = 0;
  console.log("Firing 5 concurrent calls directly to DB...");
  const rawResults = await Promise.all([
    fetchUserFromDatabase(42),
    fetchUserFromDatabase(42),
    fetchUserFromDatabase(42),
    fetchUserFromDatabase(42),
    fetchUserFromDatabase(42),
  ]);
  console.log(`Raw calls finished. Total database hits: ${actualDbExecutions}\n`);

  console.log("=== Scenario 2: With Coalescer.dedupe ===");
  actualDbExecutions = 0;
  console.log("Firing 5 concurrent calls through Coalescer for 'user:42'...");
  const coalResults = await Promise.all([
    coal.dedupe("user:42", () => fetchUserFromDatabase(42)),
    coal.dedupe("user:42", () => fetchUserFromDatabase(42)),
    coal.dedupe("user:42", () => fetchUserFromDatabase(42)),
    coal.dedupe("user:42", () => fetchUserFromDatabase(42)),
    coal.dedupe("user:42", () => fetchUserFromDatabase(42)),
  ]);

  console.log(`Coalesced calls finished. Total database hits: ${actualDbExecutions}`);
  console.log("Result received by caller 1:", coalResults[0]);
  console.log("Are all results identical references?", coalResults.every((r) => r === coalResults[0]));

  console.log("\n=== Scenario 3: Sequential calls (after settled) ===");
  console.log("Calling again after the previous call finished...");
  await coal.dedupe("user:42", () => fetchUserFromDatabase(42));
  console.log(`Total database hits now: ${actualDbExecutions} (a new call starts because previous was settled)`);
}

main().catch(console.error);
