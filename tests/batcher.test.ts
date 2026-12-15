import { describe, it, expect } from "vitest";
import { Coalescer, Batcher } from "../src/index.js";

describe("DataLoader-style Batcher", () => {
  it("batches multiple load() calls into a single bulk execution", async () => {
    let batchExecutions = 0;
    const batchesSent: number[][] = [];

    const batcher = new Batcher<number, { id: number; name: string }>({
      async batchFn(keys) {
        batchExecutions++;
        batchesSent.push(keys);
        return keys.map((id) => ({ id, name: `User ${id}` }));
      },
    });

    // 5 callers request IDs in the same tick: 1, 2, 1, 3, 2
    const [u1, u2, u1b, u3, u2b] = await Promise.all([
      batcher.load(1),
      batcher.load(2),
      batcher.load(1),
      batcher.load(3),
      batcher.load(2),
    ]);

    expect(batchExecutions).toBe(1);
    // Keys were deduplicated for the database query: only [1, 2, 3] queried
    expect(batchesSent[0]).toEqual([1, 2, 3]);

    expect(u1).toEqual({ id: 1, name: "User 1" });
    expect(u2).toEqual({ id: 2, name: "User 2" });
    expect(u1b).toEqual({ id: 1, name: "User 1" });
    expect(u3).toEqual({ id: 3, name: "User 3" });
    expect(u2b).toEqual({ id: 2, name: "User 2" });
  });

  it("handles individual errors per key in a batch", async () => {
    const batcher = new Batcher<number, string>({
      async batchFn(keys) {
        return keys.map((k) => (k === 999 ? new Error("User not found") : `User ${k}`));
      },
    });

    const [u1, errResult] = await Promise.allSettled([
      batcher.load(1),
      batcher.load(999),
    ]);

    expect(u1.status).toBe("fulfilled");
    expect((u1 as PromiseFulfilledResult<string>).value).toBe("User 1");

    expect(errResult.status).toBe("rejected");
    expect((errResult as PromiseRejectedResult).reason.message).toBe("User not found");
  });

  it("can be created via coalescer.createBatcher()", async () => {
    const coal = new Coalescer();
    const batcher = coal.createBatcher({
      batchFn: async (keys: string[]) => keys.map((k) => k.toUpperCase()),
    });

    const res = await batcher.loadMany(["a", "b", "c"]);
    expect(res).toEqual(["A", "B", "C"]);
  });
});
