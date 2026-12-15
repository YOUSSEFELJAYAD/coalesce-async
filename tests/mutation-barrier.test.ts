import { describe, it, expect } from "vitest";
import { Coalescer } from "../src/index.js";

function delay(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

describe("Write Barrier / Mutation Lock (mutate)", () => {
  it("drains in-flight reads, holds barrier during mutation, invalidates cache, and resumes reads", async () => {
    const coal = new Coalescer({ ttl: 5000 });
    let currentStock = 10;
    let readHits = 0;

    async function getStock() {
      readHits++;
      await delay(30);
      return currentStock;
    }

    // Step 1: Initial read gets cached (10)
    const initial = await coal.dedupe("inventory:item-1", getStock);
    expect(initial).toBe(10);
    expect(coal.hasCached("inventory:item-1")).toBe(true);

    // Step 2: Mutate stock to 9 using write barrier
    const mutationPromise = coal.mutate("inventory:item-1", async () => {
      await delay(40);
      currentStock = 9;
      return "UPDATED";
    });

    // Step 3: Concurrent read issued while mutation is running
    // It should wait for the mutation barrier to clear, rather than serving stale 10!
    const readDuringMutation = coal.dedupe("inventory:item-1", getStock);

    const [mutResult, readResult] = await Promise.all([mutationPromise, readDuringMutation]);

    expect(mutResult).toBe("UPDATED");
    // The read observed the fresh updated stock value (9), not the old cached 10!
    expect(readResult).toBe(9);
    expect(coal.hasCached("inventory:item-1")).toBe(true);
  });
});
