import { describe, it, expect } from "vitest";
import { Coalescer, canonicalHttpKey } from "../src/index.js";

function delay(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

describe("100 Concurrent Callers: Streaming, Mutation Barrier & Canonical Stress", () => {
  // ─── 1. 100 Concurrent Streaming Consumers ────────────────────────
  it("multiplexes 1 upstream LLM token stream to 100 concurrent consumers in real time", async () => {
    const coal = new Coalescer();
    let upstreamGenerations = 0;

    async function* generateAiTokens(signal: AbortSignal) {
      upstreamGenerations++;
      const tokens = ["Hello", "world", "from", "coalesce", "AI", "!"];
      for (const tok of tokens) {
        if (signal.aborted) break;
        await delay(10);
        yield tok;
      }
    }

    // 100 concurrent callers subscribe to the streaming prompt
    const consumers = Array.from({ length: 100 }, async () => {
      const stream = coal.dedupeStream("prompt:ai-greeting", generateAiTokens, { replayBuffer: 100 });
      const collected: string[] = [];
      for await (const chunk of stream) {
        collected.push(chunk);
      }
      return collected.join(" ");
    });

    const results = await Promise.all(consumers);

    expect(results).toHaveLength(100);
    // Upstream stream executed only 1 time across all 100 consumers!
    expect(upstreamGenerations).toBe(1);
    expect(results.every((r) => r === "Hello world from coalesce AI !")).toBe(true);
  });

  // ─── 2. 100 Concurrent Reads + Mutation Barrier ───────────────────
  it("maintains read-after-write consistency across 100 concurrent readers during a mutation", async () => {
    const coal = new Coalescer({ ttl: 5000 });
    let dbBalance = 100;
    let readHits = 0;

    async function readBalance() {
      readHits++;
      await delay(20);
      return dbBalance;
    }

    // Pre-warm cache: balance is 100
    await coal.dedupe("account:bal", readBalance);
    expect(readHits).toBe(1);

    // Launch mutation: deduct 50
    const mutatePromise = coal.mutate("account:bal", async () => {
      await delay(35);
      dbBalance = 50; // New balance
      return "DEDUCTED";
    });

    // 100 concurrent callers read balance right as mutation is running
    const readCallers = Array.from({ length: 100 }, () =>
      coal.dedupe("account:bal", readBalance)
    );

    const [mutStatus, ...readValues] = await Promise.all([mutatePromise, ...readCallers]);

    expect(mutStatus).toBe("DEDUCTED");
    expect(readValues).toHaveLength(100);
    // All 100 readers observed the new post-mutation balance (50), NOT the old stale 100!
    expect(readValues.every((v) => v === 50)).toBe(true);
  });

  // ─── 3. 100 Concurrent Callers with Reordered Query Parameters ────
  it("canonicalizes 100 requests with randomly shuffled query params into 1 execution", async () => {
    const coal = new Coalescer();
    let originExecutions = 0;

    async function executeSearch() {
      originExecutions++;
      await delay(25);
      return { total: 42, items: ["itemA", "itemB"] };
    }

    const paramPermutations = [
      "/search?a=1&b=2&c=3",
      "/search?c=3&b=2&a=1",
      "/search?b=2&c=3&a=1",
      "/search?a=1&c=3&b=2",
      "/search?c=3&a=1&b=2&_t=99999", // With noise param
    ];

    // 100 callers with varying query orders
    const callers = Array.from({ length: 100 }, (_, i) => {
      const url = paramPermutations[i % paramPermutations.length];
      const key = canonicalHttpKey("GET", url);
      return coal.dedupe(key, executeSearch);
    });

    const results = await Promise.all(callers);

    expect(results).toHaveLength(100);
    // All 100 requests collapsed into 1 single execution because canonical keys match!
    expect(originExecutions).toBe(1);
    expect(results.every((r) => r.total === 42)).toBe(true);
  });
});
