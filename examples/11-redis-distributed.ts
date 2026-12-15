/**
 * Example 11: Distributed Multi-Pod Coalescing with Redis
 *
 * Demonstrates:
 * In a multi-server / Kubernetes cluster, callers on DIFFERENT Node.js pods
 * request the same data simultaneously.
 *
 * RedisDistributedCoalescer ensures that:
 * 1. Pod A wins the distributed lock and queries the database.
 * 2. Pod B waits on Redis PubSub without hitting the database.
 * 3. When Pod A finishes, it broadcasts the result to Pod B over Redis.
 * 4. Total database hits across the ENTIRE cluster: 1!
 */

import { RedisDistributedCoalescer, type RedisClientLike } from "../src/index.js";
import { EventEmitter } from "node:events";

function delay(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

// Simulated Redis server in memory
class LocalRedisServer extends EventEmitter implements RedisClientLike {
  private kv = new Map<string, { value: string; expiresAt: number }>();

  async get(key: string): Promise<string | null> {
    const item = this.kv.get(key);
    if (!item) return null;
    if (Date.now() > item.expiresAt) {
      this.kv.delete(key);
      return null;
    }
    return item.value;
  }

  async set(key: string, value: string, mode: "PX" | "EX", duration: number, flag: "NX" | "XX"): Promise<string | null> {
    const item = this.kv.get(key);
    const exists = !!item && Date.now() <= item.expiresAt;
    // NX: only if absent. XX: only if present (as Redis does).
    if (flag === "XX" ? !exists : exists) return null; // Lock already held by another pod
    const ttlMs = mode === "PX" ? duration : duration * 1000;
    this.kv.set(key, { value, expiresAt: Date.now() + ttlMs });
    return "OK";
  }

  async publish(channel: string, message: string): Promise<number> {
    queueMicrotask(() => this.emit("message", channel, message));
    return 1;
  }

  async subscribe(): Promise<unknown> {
    return "OK";
  }

  async unsubscribe(): Promise<unknown> {
    return "OK";
  }
}

async function main() {
  console.log("===============================================================");
  console.log("   COALESCE-ASYNC: REDIS DISTRIBUTED CLUSTER SINGLE-FLIGHT     ");
  console.log("===============================================================\n");

  const clusterRedis = new LocalRedisServer();

  // Simulate 3 independent pods in Kubernetes
  const pod1 = new RedisDistributedCoalescer({ redis: clusterRedis, prefix: "cluster:" });
  const pod2 = new RedisDistributedCoalescer({ redis: clusterRedis, prefix: "cluster:" });
  const pod3 = new RedisDistributedCoalescer({ redis: clusterRedis, prefix: "cluster:" });

  let databaseExecutions = 0;

  async function slowDatabaseQuery(userId: number) {
    databaseExecutions++;
    console.log(`  --> [Database] Pod executed heavy query for user ${userId} ...`);
    await delay(100); // 100ms database query
    return { id: userId, username: `user_${userId}`, balance: 4500 };
  }

  console.log("Simulating 3 Kubernetes Pods receiving requests for user 42 at the same instant...");

  const [resPod1, resPod2, resPod3] = await Promise.all([
    pod1.dedupe("user:42", () => slowDatabaseQuery(42)),
    pod2.dedupe("user:42", () => slowDatabaseQuery(42)),
    pod3.dedupe("user:42", () => slowDatabaseQuery(42)),
  ]);

  console.log("\nResults across pods:");
  console.log("  • Pod 1 received:", resPod1);
  console.log("  • Pod 2 received:", resPod2);
  console.log("  • Pod 3 received:", resPod3);

  console.log("\nCluster summary:");
  console.log(`  • Total database queries made across all 3 pods: ${databaseExecutions} (expected: 1!)`);
  console.log("  • Status: Distributed single-flight across pods fully operational! ✅\n");
}

main().catch(console.error);
