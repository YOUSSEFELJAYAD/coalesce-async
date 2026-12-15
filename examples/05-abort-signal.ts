/**
 * Example 5: AbortSignal Handling
 *
 * Demonstrates:
 * 1. Independent cancellation: one caller aborts without disrupting other callers.
 * 2. Group cancellation: when ALL waiters abort, the underlying task is aborted.
 * 3. Timeout cancellation with AbortSignal.timeout().
 */

import { Coalescer } from "../src/index.js";

const coal = new Coalescer();

async function slowTask(label: string, signal: AbortSignal): Promise<string> {
  console.log(`  --> [Worker] Started task "${label}"`);

  return new Promise<string>((resolve, reject) => {
    const timer = setTimeout(() => {
      console.log(`  --> [Worker] Completed task "${label}" successfully`);
      resolve(`Result for ${label}`);
    }, 500);

    signal.addEventListener("abort", () => {
      clearTimeout(timer);
      console.log(`  --> [Worker] Underlying task "${label}" ABORTED via signal`);
      reject(new DOMException("Aborted", "AbortError"));
    });
  });
}

async function main() {
  console.log("=== Scenario 1: One caller aborts, other caller succeeds ===");
  const ctrlA = new AbortController();

  const promiseA = coal.dedupe("task-1", (signal) => slowTask("task-1", signal), {
    signal: ctrlA.signal,
  });

  const promiseB = coal.dedupe("task-1", (signal) => slowTask("task-1", signal));

  // Caller A gives up after 100ms
  setTimeout(() => {
    console.log("Caller A aborting request...");
    ctrlA.abort();
  }, 100);

  try {
    await promiseA;
  } catch (err: unknown) {
    console.log("Caller A received expected error:", (err as Error).name);
  }

  // Caller B still gets the result!
  const resultB = await promiseB;
  console.log("Caller B successfully received:", resultB);

  console.log("\n=== Scenario 2: ALL callers abort -> worker cancels ===");
  const ctrl1 = new AbortController();
  const ctrl2 = new AbortController();

  const p1 = coal.dedupe("task-2", (signal) => slowTask("task-2", signal), {
    signal: ctrl1.signal,
  });
  const p2 = coal.dedupe("task-2", (signal) => slowTask("task-2", signal), {
    signal: ctrl2.signal,
  });

  setTimeout(() => {
    console.log("Aborting caller 1...");
    ctrl1.abort();
  }, 100);

  setTimeout(() => {
    console.log("Aborting caller 2 (last remaining waiter)...");
    ctrl2.abort();
  }, 200);

  await Promise.allSettled([p1, p2]);
  await new Promise((r) => setTimeout(r, 400)); // wait to confirm worker did not complete
  console.log("Active in-flight tasks:", coal.size);

  console.log("\n=== Scenario 3: AbortSignal.timeout() ===");
  try {
    await coal.dedupe("task-3", (signal) => slowTask("task-3", signal), {
      signal: AbortSignal.timeout(150), // Auto timeout after 150ms
    });
  } catch (err: unknown) {
    console.log("Timed out as expected:", (err as Error).name);
  }
}

main().catch(console.error);
