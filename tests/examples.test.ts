import { describe, it, expect, vi } from "vitest";
import { Coalescer, coalescedFetch, coalescedGrpc, dedupeGrpcCall } from "../src/index.js";

function delay(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

describe("Examples Integration Test Suite", () => {
  // ─── Example 1: Basic Async Function Deduplication ───────────────
  it("01: deduplicates concurrent async function calls", async () => {
    const coal = new Coalescer();
    let dbExecutions = 0;

    async function fetchUser(userId: number) {
      dbExecutions++;
      await delay(30);
      return { id: userId, name: `User ${userId}` };
    }

    const results = await Promise.all([
      coal.dedupe("user:42", () => fetchUser(42)),
      coal.dedupe("user:42", () => fetchUser(42)),
      coal.dedupe("user:42", () => fetchUser(42)),
    ]);

    expect(dbExecutions).toBe(1);
    expect(results[0]).toEqual({ id: 42, name: "User 42" });
    expect(results[1]).toBe(results[0]);
    expect(results[2]).toBe(results[0]);

    // After settled, next call starts fresh
    await coal.dedupe("user:42", () => fetchUser(42));
    expect(dbExecutions).toBe(2);
  });

  // ─── Example 2: HTTP Fetch Deduplication ─────────────────────────
  it("02: deduplicates HTTP fetch and clones response bodies", async () => {
    let networkCalls = 0;
    const mockFetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      networkCalls++;
      await delay(20);
      return new Response(JSON.stringify({ status: "ok", call: networkCalls }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    });

    const fetch = coalescedFetch({}, mockFetch as typeof globalThis.fetch);

    const [res1, res2] = await Promise.all([
      fetch("https://api.test/data"),
      fetch("https://api.test/data"),
    ]);

    expect(networkCalls).toBe(1);
    const body1 = await res1.json();
    const body2 = await res2.json();

    expect(body1).toEqual({ status: "ok", call: 1 });
    expect(body2).toEqual({ status: "ok", call: 1 });
  });

  // ─── Example 3: gRPC Client Deduplication ────────────────────────
  it("03: coalesces gRPC client calls and passes non-functions", async () => {
    let rpcCount = 0;
    const client = {
      version: "1.0",
      async getUser(req: { id: number }) {
        rpcCount++;
        await delay(20);
        return { id: req.id, name: `User ${req.id}` };
      },
    };

    const proxied = coalescedGrpc("UserService", client);

    const [u1, u2] = await Promise.all([
      proxied.getUser({ id: 10 }),
      proxied.getUser({ id: 10 }),
    ]);

    expect(rpcCount).toBe(1);
    expect(u1).toEqual({ id: 10, name: "User 10" });
    expect(u2).toEqual({ id: 10, name: "User 10" });
    expect(proxied.version).toBe("1.0");
  });

  // ─── Example 4: TTL Caching and Invalidation ─────────────────────
  it("04: caches settled results for the TTL window and allows manual invalidation", async () => {
    let originFetches = 0;
    const coal = new Coalescer({ ttl: 100 });

    async function getRate() {
      originFetches++;
      await delay(10);
      return 1.08;
    }

    const r1 = await coal.dedupe("rate", getRate);
    expect(originFetches).toBe(1);
    expect(r1).toBe(1.08);

    // Within TTL
    const r2 = await coal.dedupe("rate", getRate);
    expect(originFetches).toBe(1);
    expect(r2).toBe(1.08);

    // Invalidate
    coal.invalidate("rate");
    expect(coal.hasCached("rate")).toBe(false);

    // Call after invalidation hits origin
    await coal.dedupe("rate", getRate);
    expect(originFetches).toBe(2);
  });

  // ─── Example 5: AbortSignal Handling ─────────────────────────────
  it("05: supports per-caller abort and group cancellation", async () => {
    const coal = new Coalescer();
    const ctrlA = new AbortController();

    let workerAborted = false;
    let resolveWorker!: (v: string) => void;

    const task = (signal: AbortSignal) => {
      signal.addEventListener("abort", () => {
        workerAborted = true;
      });
      return new Promise<string>((resolve) => {
        resolveWorker = resolve;
      });
    };

    const p1 = coal.dedupe("task", task, { signal: ctrlA.signal });
    const p2 = coal.dedupe("task", task);

    // Caller A aborts
    ctrlA.abort();
    await expect(p1).rejects.toThrow("aborted");

    // Worker was not aborted because caller 2 is still waiting
    expect(workerAborted).toBe(false);

    resolveWorker("success");
    expect(await p2).toBe("success");
  });

  // ─── Example 6: Database Thundering Herd ─────────────────────────
  it("06: protects database against a thundering herd of 50 concurrent callers", async () => {
    const coal = new Coalescer();
    let dbHits = 0;

    async function queryDb() {
      dbHits++;
      await delay(20);
      return { sku: "SKU-1", stock: 10 };
    }

    const callers = Array.from({ length: 50 }, () =>
      coal.dedupe("sku:1", queryDb)
    );

    const results = await Promise.all(callers);
    expect(results).toHaveLength(50);
    expect(dbHits).toBe(1);
  });

  // ─── Example 7: API Gateway Token Verification ──────────────────
  it("07: deduplicates upstream token verification at the gateway level", async () => {
    const coal = new Coalescer({ ttl: 50 });
    let authUpstreamHits = 0;

    async function verifyToken(token: string) {
      authUpstreamHits++;
      await delay(15);
      return { valid: true, sub: "user-123" };
    }

    const verify = (t: string) => coal.dedupe(`auth:${t}`, () => verifyToken(t));

    const [auth1, auth2, auth3] = await Promise.all([
      verify("jwt-token-xyz"),
      verify("jwt-token-xyz"),
      verify("jwt-token-xyz"),
    ]);

    expect(authUpstreamHits).toBe(1);
    expect(auth1.valid).toBe(true);
    expect(auth2.valid).toBe(true);
    expect(auth3.valid).toBe(true);
  });

  // ─── Example 8: WebSocket Reconnection Lock ──────────────────────
  it("08: prevents multiple socket connection attempts during reconnect", async () => {
    const coal = new Coalescer();
    let handshakeAttempts = 0;

    class MockSocket {
      async connect() {
        return coal.dedupe("ws:connect", async () => {
          handshakeAttempts++;
          await delay(25);
          return "CONNECTED";
        });
      }
    }

    const socket = new MockSocket();
    const [c1, c2, c3, c4] = await Promise.all([
      socket.connect(),
      socket.connect(),
      socket.connect(),
      socket.connect(),
    ]);

    expect(handshakeAttempts).toBe(1);
    expect(c1).toBe("CONNECTED");
    expect(c2).toBe("CONNECTED");
    expect(c3).toBe("CONNECTED");
    expect(c4).toBe("CONNECTED");
  });
});
