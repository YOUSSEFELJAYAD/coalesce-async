import { describe, it, expect, vi } from "vitest";
import { RedisDistributedCoalescer, type RedisClientLike } from "../src/index.js";
import { EventEmitter } from "node:events";

function delay(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

// In-memory simulated Redis cluster with Pub/Sub and locks
class MockRedisCluster extends EventEmitter implements RedisClientLike {
  public store = new Map<string, { value: string; expiresAt: number }>();
  public channels = new Set<string>();

  async get(key: string): Promise<string | null> {
    const item = this.store.get(key);
    if (!item) return null;
    if (Date.now() > item.expiresAt) {
      this.store.delete(key);
      return null;
    }
    return item.value;
  }

  async set(
    key: string,
    value: string,
    mode: "PX" | "EX",
    duration: number,
    flag: "NX" | "XX"
  ): Promise<string | null> {
    // Atomic check-and-set without yielding event loop
    const item = this.store.get(key);
    const exists = !!item && Date.now() <= item.expiresAt;
    // NX: only if absent. XX: only if present (as Redis does).
    if (flag === "XX" ? !exists : exists) {
      return null; // Key already exists (NX check failed)
    }

    const ttlMs = mode === "PX" ? duration : duration * 1000;
    this.store.set(key, { value, expiresAt: Date.now() + ttlMs });
    return "OK";
  }

  async publish(channel: string, message: string): Promise<number> {
    queueMicrotask(() => {
      this.emit("message", channel, message);
    });
    return 1;
  }

  async subscribe(channel: string): Promise<unknown> {
    this.channels.add(channel);
    return "OK";
  }

  async unsubscribe(channel: string): Promise<unknown> {
    this.channels.delete(channel);
    return "OK";
  }
}

describe("RedisDistributedCoalescer (Multi-Pod Cluster Single-Flight)", () => {
  it("coalesces calls across multiple simulated pods: only 1 pod hits backend", async () => {
    const sharedRedis = new MockRedisCluster();

    // Pod A and Pod B running in separate processes sharing the same Redis cluster
    const podA = new RedisDistributedCoalescer({ redis: sharedRedis });
    const podB = new RedisDistributedCoalescer({ redis: sharedRedis });

    let originDbExecutions = 0;
    async function expensiveBackendQuery() {
      originDbExecutions++;
      await delay(40); // Simulate backend database latency
      return { sku: "MACBOOK-PRO", stock: 12, price: 1999 };
    }

    // Pod A and Pod B both receive requests for "product:123" at the exact same moment
    const [resultA, resultB] = await Promise.all([
      podA.dedupe("product:123", expensiveBackendQuery),
      podB.dedupe("product:123", expensiveBackendQuery),
    ]);

    // Only 1 execution across both pods!
    expect(originDbExecutions).toBe(1);

    // Both pods received the identical data
    expect(resultA).toEqual({ sku: "MACBOOK-PRO", stock: 12, price: 1999 });
    expect(resultB).toEqual({ sku: "MACBOOK-PRO", stock: 12, price: 1999 });
  });

  it("broadcasts error to waiting pods when winning pod fails", async () => {
    const sharedRedis = new MockRedisCluster();
    const pod1 = new RedisDistributedCoalescer({ redis: sharedRedis });
    const pod2 = new RedisDistributedCoalescer({ redis: sharedRedis });

    let backendAttempts = 0;
    async function failingTask() {
      backendAttempts++;
      await delay(20);
      throw new Error("Downstream payment service timeout");
    }

    const [res1, res2] = await Promise.allSettled([
      pod1.dedupe("pay:txn-1", failingTask),
      pod2.dedupe("pay:txn-1", failingTask),
    ]);

    expect(backendAttempts).toBe(1);
    expect(res1.status).toBe("rejected");
    expect(res2.status).toBe("rejected");
    expect((res1 as PromiseRejectedResult).reason.message).toBe("Downstream payment service timeout");
    expect((res2 as PromiseRejectedResult).reason.message).toBe("Downstream payment service timeout");
  });
});
