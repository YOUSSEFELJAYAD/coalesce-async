import { describe, it, expect } from "vitest";
import { Coalescer } from "../src/index.js";

describe("Cache Tagging and Wildcard Invalidation", () => {
  it("invalidates all entries associated with a specific tag", async () => {
    const coal = new Coalescer({ ttl: 5000 });

    let pCalls = 0;
    let oCalls = 0;
    let bCalls = 0;

    await coal.dedupe("user:42:profile", async () => {
      pCalls++;
      return { name: "Alice" };
    }, { tags: ["user:42", "entity:user"] });

    await coal.dedupe("user:42:orders", async () => {
      oCalls++;
      return [{ id: 1 }];
    }, { tags: ["user:42", "entity:order"] });

    await coal.dedupe("user:99:profile", async () => {
      bCalls++;
      return { name: "Bob" };
    }, { tags: ["user:99", "entity:user"] });

    expect(coal.cacheSize).toBe(3);

    // Invalidate all keys tagged with "user:42"
    coal.invalidateTag("user:42");

    // "user:42:profile" and "user:42:orders" should be evicted
    expect(coal.hasCached("user:42:profile")).toBe(false);
    expect(coal.hasCached("user:42:orders")).toBe(false);

    // "user:99:profile" must remain intact
    expect(coal.hasCached("user:99:profile")).toBe(true);

    // Calling user 42 again hits origin; user 99 hits cache
    await coal.dedupe("user:42:profile", async () => {
      pCalls++;
      return { name: "Alice" };
    });
    await coal.dedupe("user:99:profile", async () => {
      bCalls++;
      return { name: "Bob" };
    });

    expect(pCalls).toBe(2);
    expect(bCalls).toBe(1); // Cached!
  });

  it("invalidates entries matching wildcard pattern", async () => {
    const coal = new Coalescer({ ttl: 5000 });

    await coal.dedupe("stock:AAPL:quote", async () => 230);
    await coal.dedupe("stock:AAPL:info", async () => ({ name: "Apple" }));
    await coal.dedupe("stock:GOOG:quote", async () => 180);

    expect(coal.cacheSize).toBe(3);

    // Invalidate everything under "stock:AAPL:*"
    coal.invalidatePattern("stock:AAPL:*");

    expect(coal.hasCached("stock:AAPL:quote")).toBe(false);
    expect(coal.hasCached("stock:AAPL:info")).toBe(false);
    expect(coal.hasCached("stock:GOOG:quote")).toBe(true);
  });
});
