import { describe, it, expect, vi } from "vitest";
import { Coalescer } from "../src/index.js";

function delay(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

describe("Stale-While-Revalidate (SWR)", () => {
  it("serves stale data instantly and revalidates in the background", async () => {
    let callCount = 0;
    const revalidateKeys: string[] = [];

    const coal = new Coalescer({
      ttl: 50,  // Fresh for 50ms
      swr: 100, // Stale-while-revalidate for next 100ms (50ms - 150ms)
      onRevalidate(key) {
        revalidateKeys.push(key);
      },
    });

    async function fetchFreshData() {
      callCount++;
      await delay(30);
      return `v${callCount}`;
    }

    // Call 1: initial fetch
    const first = await coal.dedupe("user:1", fetchFreshData);
    expect(first).toBe("v1");
    expect(callCount).toBe(1);

    // Wait until past TTL (60ms), but within SWR window (< 150ms)
    await delay(60);

    // Call 2: should receive stale 'v1' INSTANTLY (< 10ms), not waiting 30ms for fetchFreshData!
    const t0 = Date.now();
    const staleResult = await coal.dedupe("user:1", fetchFreshData);
    const elapsed = Date.now() - t0;

    expect(elapsed).toBeLessThan(20);
    expect(staleResult).toBe("v1"); // Stale value returned immediately
    expect(revalidateKeys).toContain("user:1");

    // Wait for the background revalidation to finish (30ms delay)
    await delay(50);
    expect(callCount).toBe(2);

    // Call 3: should now receive the freshly revalidated 'v2' from cache
    const freshResult = await coal.dedupe("user:1", fetchFreshData);
    expect(freshResult).toBe("v2");
    // Did not invoke origin again because v2 was cached by revalidation
    expect(callCount).toBe(2);
  });

  it("evicts naturally after ttl + swr has elapsed", async () => {
    let callCount = 0;
    const expiredKeys: string[] = [];

    const coal = new Coalescer({
      ttl: 30,
      swr: 30, // Total lifetime: 60ms
      onExpire(key) {
        expiredKeys.push(key);
      },
    });

    await coal.dedupe("k", async () => {
      callCount++;
      return "data";
    });

    expect(callCount).toBe(1);

    // Wait past total lifetime (80ms)
    await delay(80);

    expect(expiredKeys).toContain("k");
    expect(coal.hasCached("k")).toBe(false);
    expect(coal.hasStale("k")).toBe(false);

    // Next call must be a fresh fetch
    await coal.dedupe("k", async () => {
      callCount++;
      return "data2";
    });
    expect(callCount).toBe(2);
  });
});
