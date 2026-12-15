import { describe, it, expect } from "vitest";
import { Coalescer } from "../src/index.js";

function delay(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

describe("Queueing on maxInflight", () => {
  it("buffers requests in queue and processes in FIFO order as flights finish", async () => {
    const coal = new Coalescer({
      maxInflight: 2,
      overflow: "queue",
      maxQueueSize: 10,
    });

    let activeFlights = 0;
    let maxSimultaneous = 0;

    async function task(id: number) {
      activeFlights++;
      maxSimultaneous = Math.max(maxSimultaneous, activeFlights);
      await delay(40);
      activeFlights--;
      return `task-${id}`;
    }

    // Launch 4 distinct tasks: 2 enter immediately, 2 get queued
    const p1 = coal.dedupe("t1", () => task(1));
    const p2 = coal.dedupe("t2", () => task(2));
    const p3 = coal.dedupe("t3", () => task(3));
    const p4 = coal.dedupe("t4", () => task(4));

    expect(coal.queueSize).toBe(2);

    const results = await Promise.all([p1, p2, p3, p4]);

    expect(results).toEqual(["task-1", "task-2", "task-3", "task-4"]);
    expect(maxSimultaneous).toBeLessThanOrEqual(2); // Never exceeded concurrency limit!
    expect(coal.queueSize).toBe(0);
    expect(coal.size).toBe(0);
  });

  it("rejects when queue capacity is exceeded", async () => {
    const coal = new Coalescer({
      maxInflight: 1,
      overflow: "queue",
      maxQueueSize: 1,
    });

    const p1 = coal.dedupe("k1", () => delay(50));
    const p2 = coal.dedupe("k2", () => delay(50)); // enqueued
    // k3 exceeds maxQueueSize (1)
    await expect(coal.dedupe("k3", () => delay(50))).rejects.toThrow("queue is full");

    await Promise.all([p1, p2]);
  });
});
