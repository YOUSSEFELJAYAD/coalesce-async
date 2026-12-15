import { describe, it, expect } from "vitest";
import { Coalescer, LruCache } from "../src/index.js";

describe("Bounded LRU Cache Eviction (maxEntries)", () => {
  it("standalone LruCache evicts oldest entries when capacity is exceeded", () => {
    const evicted: string[] = [];
    const cache = new LruCache<string, number>(2, (k) => evicted.push(k));

    cache.set("a", 1);
    cache.set("b", 2);
    expect(cache.size).toBe(2);

    // Access "a" to make it most recently used
    expect(cache.get("a")).toBe(1);

    // Adding "c" should evict "b" (least recently used)
    cache.set("c", 3);

    expect(cache.size).toBe(2);
    expect(cache.has("a")).toBe(true);
    expect(cache.has("b")).toBe(false);
    expect(cache.has("c")).toBe(true);
    expect(evicted).toEqual(["b"]);
  });

  it("integrates maxEntries with Coalescer", async () => {
    const coal = new Coalescer({
      ttl: 10_000,
      maxEntries: 2, // Maximum 2 cached entries
    });

    await coal.dedupe("k1", async () => "v1");
    await coal.dedupe("k2", async () => "v2");
    expect(coal.cacheSize).toBe(2);

    // Access k1 to make it recency-refreshed
    await coal.dedupe("k1", async () => "v1");

    // Adding k3 evicts k2
    await coal.dedupe("k3", async () => "v3");

    expect(coal.cacheSize).toBe(2);
    expect(coal.hasCached("k1")).toBe(true);
    expect(coal.hasCached("k2")).toBe(false);
    expect(coal.hasCached("k3")).toBe(true);
  });
});
