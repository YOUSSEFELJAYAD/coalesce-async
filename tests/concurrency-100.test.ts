import { describe, it, expect, vi } from "vitest";
import { Coalescer, coalescedFetch, coalescedGrpc } from "../src/index.js";

function delay(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

describe("100 Concurrent Callers Stress Test Suite", () => {
  // ─── Test 1: Generic Async Function with 100 Concurrent Callers ───
  it("executes exactly 1 underlying function call for 100 concurrent requests", async () => {
    let executions = 0;
    const coal = new Coalescer();

    async function heavyWorkload(id: number) {
      executions++;
      await delay(50);
      return { id, timestamp: Date.now(), computed: Math.sqrt(id) };
    }

    const promises = Array.from({ length: 100 }, () =>
      coal.dedupe("heavy:workload:100", () => heavyWorkload(100))
    );

    const results = await Promise.all(promises);

    expect(results).toHaveLength(100);
    expect(executions).toBe(1); // Only 1 actual execution!
    // All callers received the exact same reference
    const firstResult = results[0];
    expect(results.every((r) => r === firstResult)).toBe(true);
    expect(coal.size).toBe(0); // Cleaned up after settle
  });

  // ─── Test 2: HTTP fetch with 100 Concurrent Callers ───────────────
  it("deduplicates 100 concurrent fetch calls and allows all 100 to read their body stream", async () => {
    let networkCalls = 0;

    const mockFetch = vi.fn(async (input: RequestInfo | URL) => {
      networkCalls++;
      await delay(40);
      return new Response(JSON.stringify({ message: "Hello from mock API", id: 42 }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    });

    const fetch = coalescedFetch({}, mockFetch as typeof globalThis.fetch);

    // 100 callers fire fetch simultaneously
    const requests = Array.from({ length: 100 }, () =>
      fetch("https://api.service.internal/v1/resource/42")
    );

    const responses = await Promise.all(requests);

    expect(responses).toHaveLength(100);
    expect(networkCalls).toBe(1); // Wire request made only once!

    // All 100 callers independently read their response stream concurrently
    const jsonPromises = responses.map((res) => res.json());
    const jsonBodies = await Promise.all(jsonPromises);

    expect(jsonBodies).toHaveLength(100);
    expect(jsonBodies.every((b) => b.id === 42)).toBe(true);
  });

  // ─── Test 3: gRPC Client with 100 Concurrent Callers ──────────────
  it("deduplicates 100 concurrent gRPC calls through proxy", async () => {
    let rpcHits = 0;

    const rawGrpcClient = {
      async getAccount(req: { accountId: string }) {
        rpcHits++;
        await delay(35);
        return {
          accountId: req.accountId,
          balance: 15420.5,
          currency: "USD",
        };
      },
    };

    const client = coalescedGrpc("banking.AccountService", rawGrpcClient);

    const calls = Array.from({ length: 100 }, () =>
      client.getAccount({ accountId: "ACC-9988" })
    );

    const results = await Promise.all(calls);

    expect(results).toHaveLength(100);
    expect(rpcHits).toBe(1); // Only 1 RPC hit!
    expect(results.every((r) => r.accountId === "ACC-9988")).toBe(true);
  });

  // ─── Test 4: Mixed Keys: 100 callers sharded across 10 keys ────────
  it("handles 100 callers sharded across 10 distinct keys (10 callers per key)", async () => {
    const coal = new Coalescer();
    const executionCounts = new Map<string, number>();

    async function loadItem(key: string) {
      executionCounts.set(key, (executionCounts.get(key) ?? 0) + 1);
      await delay(30);
      return `result-for-${key}`;
    }

    // 10 keys: key-0 to key-9. 10 callers each = 100 total callers.
    const promises: Promise<string>[] = [];
    for (let k = 0; k < 10; k++) {
      const key = `key-${k}`;
      for (let c = 0; c < 10; c++) {
        promises.push(coal.dedupe(key, () => loadItem(key)));
      }
    }

    const results = await Promise.all(promises);

    expect(results).toHaveLength(100);
    // Exactly 10 keys were queried
    expect(executionCounts.size).toBe(10);
    // Each key had exactly 1 underlying execution
    for (let k = 0; k < 10; k++) {
      expect(executionCounts.get(`key-${k}`)).toBe(1);
    }
    expect(coal.size).toBe(0);
  });

  // ─── Test 5: Error Propagation to 100 Concurrent Callers ──────────
  it("propagates error to all 100 concurrent callers and cleans up completely", async () => {
    let failureExecutions = 0;
    const coal = new Coalescer();

    async function failingTask() {
      failureExecutions++;
      await delay(25);
      throw new Error("Critical database timeout error");
    }

    const promises = Array.from({ length: 100 }, () =>
      coal.dedupe("failing-op", failingTask)
    );

    const results = await Promise.allSettled(promises);

    expect(results).toHaveLength(100);
    expect(failureExecutions).toBe(1); // Only failed once!

    // Every single caller was rejected with the exact error
    expect(
      results.every(
        (r) =>
          r.status === "rejected" &&
          (r as PromiseRejectedResult).reason.message === "Critical database timeout error"
      )
    ).toBe(true);

    // Coalescer state is fully clean
    expect(coal.size).toBe(0);

    // Subsequent call starts fresh attempt
    let recoveredCalls = 0;
    const recovered = await coal.dedupe("failing-op", async () => {
      recoveredCalls++;
      return "recovered";
    });
    expect(recovered).toBe("recovered");
    expect(recoveredCalls).toBe(1);
  });

  // ─── Test 6: AbortSignal: 50 callers abort, 50 callers succeed ─────
  it("supports 100 concurrent callers where 50 abort and 50 receive the result", async () => {
    const coal = new Coalescer();
    const abortControllers = Array.from({ length: 50 }, () => new AbortController());

    let underlyingWorkCompleted = false;

    async function cancellableTask(signal: AbortSignal) {
      await delay(80);
      if (signal.aborted) throw new Error("Should not be aborted if 50 callers remain!");
      underlyingWorkCompleted = true;
      return "SUCCESS_DATA";
    }

    // 50 callers with AbortController
    const abortablePromises = abortControllers.map((ctrl) =>
      coal.dedupe("cancellable-test", cancellableTask, { signal: ctrl.signal })
    );

    // 50 callers without AbortController (wait for result)
    const normalPromises = Array.from({ length: 50 }, () =>
      coal.dedupe("cancellable-test", cancellableTask)
    );

    // Abort the first 50 callers after 20ms
    setTimeout(() => {
      for (const ctrl of abortControllers) {
        ctrl.abort();
      }
    }, 20);

    const [abortedSettled, normalSettled] = await Promise.all([
      Promise.allSettled(abortablePromises),
      Promise.allSettled(normalPromises),
    ]);

    // All 50 abortable callers rejected with AbortError
    expect(
      abortedSettled.every(
        (r) =>
          r.status === "rejected" &&
          (r as PromiseRejectedResult).reason.name === "AbortError"
      )
    ).toBe(true);

    // All 50 normal callers resolved with data
    expect(
      normalSettled.every(
        (r) =>
          r.status === "fulfilled" &&
          (r as PromiseFulfilledResult<string>).value === "SUCCESS_DATA"
      )
    ).toBe(true);

    expect(underlyingWorkCompleted).toBe(true);
    expect(coal.size).toBe(0);
  });

  // ─── Test 7: TTL Cache: 100 callers in-flight + 100 callers during TTL
  it("serves 100 in-flight callers + 100 subsequent TTL callers with only 1 total backend hit", async () => {
    let originCalls = 0;
    const coal = new Coalescer({ ttl: 200 }); // 200ms TTL

    async function fetchPricing() {
      originCalls++;
      await delay(40);
      return { btcUsd: 95400 };
    }

    // Wave 1: 100 callers concurrent in-flight
    const wave1 = await Promise.all(
      Array.from({ length: 100 }, () => coal.dedupe("pricing:btc", fetchPricing))
    );
    expect(wave1).toHaveLength(100);
    expect(originCalls).toBe(1);

    // Wait 50ms (within 200ms TTL window)
    await delay(50);

    // Wave 2: 100 callers concurrent during TTL cache window
    const wave2 = await Promise.all(
      Array.from({ length: 100 }, () => coal.dedupe("pricing:btc", fetchPricing))
    );
    expect(wave2).toHaveLength(100);
    // Still only 1 total origin call!
    expect(originCalls).toBe(1);
    expect(coal.hasCached("pricing:btc")).toBe(true);
  });

  // ─── Test 8: WebSocket Reconnection Lock with 100 Callers ─────────
  it("collapses 100 concurrent WebSocket reconnect triggers into exactly 1 handshake", async () => {
    const coal = new Coalescer();
    let handshakes = 0;

    class ResilientSocket {
      async ensureConnected() {
        return coal.dedupe("ws:reconnect:singleton", async () => {
          handshakes++;
          await delay(45);
          return "CONNECTED";
        });
      }
    }

    const socket = new ResilientSocket();

    const triggers = Array.from({ length: 100 }, () => socket.ensureConnected());
    const states = await Promise.all(triggers);

    expect(states).toHaveLength(100);
    expect(handshakes).toBe(1);
    expect(states.every((s) => s === "CONNECTED")).toBe(true);
  });
});
