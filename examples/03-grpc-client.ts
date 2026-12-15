/**
 * Example 3: gRPC Client Unary Call Deduplication
 *
 * Demonstrates proxying a gRPC client object and coalescing
 * concurrent identical RPC calls.
 */

import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { setTimeout as delay } from "node:timers/promises";
import { coalescedGrpc, dedupeGrpcCall, Coalescer } from "../src/index.js";

// Mock gRPC Client interface
interface UserServiceClient {
  getUser(req: { userId: number }, options?: { signal: AbortSignal }): Promise<{ userId: number; name: string }>;
  listOrders(req: { userId: number }): Promise<{ orders: string[] }>;
  clientVersion: string;
}

let rpcCounter = 0;

const rawGrpcClient: UserServiceClient = {
  clientVersion: "v1.2.0",
  async getUser(req, options) {
    rpcCounter++;
    console.log(`  --> [gRPC Wire] Invoking UserService.GetUser(userId=${req.userId})`);
    await delay(250, undefined, { signal: options?.signal });
    return { userId: req.userId, name: `Alice ${req.userId}` };
  },
  async listOrders(req) {
    rpcCounter++;
    console.log(`  --> [gRPC Wire] Invoking UserService.ListOrders(userId=${req.userId})`);
    await new Promise((resolve) => setTimeout(resolve, 250));
    return { orders: ["ORD-1", "ORD-2"] };
  },
};

async function main() {
  console.log("=== Scenario 1: Proxied gRPC Client ===");
  const client = coalescedGrpc("shop.UserService", rawGrpcClient, {
    onCoalesce(key, waiters) {
      console.log(`[gRPC Coalesced] RPC key: ${key} (waiters: ${waiters})`);
    },
  });

  rpcCounter = 0;
  console.log("Sending 3 concurrent getUser({ userId: 10 }) calls...");
  const [u1, u2, u3] = await Promise.all([
    client.getUser({ userId: 10 }),
    client.getUser({ userId: 10 }),
    client.getUser({ userId: 10 }),
  ]);

  console.log(`RPCs sent: ${rpcCounter} (expected: 1)`);
  console.log("User result:", u1);
  console.log("Non-function property passed through untouched:", client.clientVersion);

  console.log("\n=== Scenario 2: Different RPC parameters ===");
  rpcCounter = 0;
  await Promise.all([
    client.getUser({ userId: 10 }),
    client.getUser({ userId: 20 }), // Different ID
    client.listOrders({ userId: 10 }), // Different RPC method
  ]);
  console.log(`Distinct RPCs sent: ${rpcCounter} (expected: 3)`);

  console.log("\n=== Scenario 3: Standalone dedupeGrpcCall with caller cancellation ===");
  const coal = new Coalescer();
  rpcCounter = 0;
  // An incoming grpc-js server call emits "cancelled" on disconnect or deadline.
  // Bridge each caller separately. Only the group's signal controls the shared RPC.
  async function readForCaller(call: EventEmitter & { cancelled: boolean }) {
    const caller = new AbortController();
    const cancel = () => caller.abort();
    call.once("cancelled", cancel);
    try {
      if (call.cancelled) cancel();
      const request = { userId: 99 };
      return await dedupeGrpcCall(coal, "shop.UserService", "GetUser", request,
        signal => rawGrpcClient.getUser(request, { signal }), { signal: caller.signal });
    } finally {
      call.removeListener("cancelled", cancel);
    }
  }
  const a = Object.assign(new EventEmitter(), { cancelled: false });
  const b = Object.assign(new EventEmitter(), { cancelled: false });
  const leaving = readForCaller(a);
  const staying = readForCaller(b);
  a.cancelled = true;
  a.emit("cancelled");
  await assert.rejects(leaving, { name: "AbortError" });
  assert.equal((await staying).userId, 99);
  assert.equal(rpcCounter, 1);
  assert.equal(a.listenerCount("cancelled") + b.listenerCount("cancelled"), 0);
  console.log(`Standalone dedupeGrpcCall executed: ${rpcCounter} RPC(s) (expected: 1)`);
}

main().catch(error => { console.error(error); process.exitCode = 1; });
