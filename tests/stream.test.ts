import { describe, it, expect } from "vitest";
import { Coalescer } from "../src/index.js";

function delay(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

describe("Streaming & LLM Token Multiplexer (dedupeStream)", () => {
  it("multiplexes a single stream across multiple concurrent consumers in real time", async () => {
    const coal = new Coalescer();
    let upstreamGenerations = 0;

    async function* generateTokens(signal: AbortSignal) {
      upstreamGenerations++;
      const words = ["The", "quick", "brown", "fox", "jumps"];
      for (const w of words) {
        if (signal.aborted) break;
        await delay(15);
        yield w;
      }
    }

    // Two callers subscribe to the exact same stream concurrently
    const stream1 = coal.dedupeStream("prompt:fox", generateTokens);
    const stream2 = coal.dedupeStream("prompt:fox", generateTokens);

    const collect1: string[] = [];
    const collect2: string[] = [];

    const p1 = (async () => {
      for await (const chunk of stream1) {
        collect1.push(chunk);
      }
    })();

    const p2 = (async () => {
      for await (const chunk of stream2) {
        collect2.push(chunk);
      }
    })();

    await Promise.all([p1, p2]);

    expect(upstreamGenerations).toBe(1); // Exactly 1 upstream stream generated!
    expect(collect1).toEqual(["The", "quick", "brown", "fox", "jumps"]);
    expect(collect2).toEqual(["The", "quick", "brown", "fox", "jumps"]);
    expect(coal.hasStream("prompt:fox")).toBe(false); // Cleaned up when complete
  });

  it("replays buffered chunks to a slightly late concurrent subscriber", async () => {
    const coal = new Coalescer();

    async function* source() {
      yield "token-1";
      await delay(20);
      yield "token-2";
      await delay(20);
      yield "token-3";
    }

    const streamA = coal.dedupeStream("stream:late", source, { replayBuffer: 10 });
    const receivedA: string[] = [];
    const receivedB: string[] = [];

    const promiseA = (async () => {
      for await (const c of streamA) {
        receivedA.push(c);
      }
    })();

    // Subscriber B joins after 15ms (token-1 already yielded)
    await delay(15);
    const streamB = coal.dedupeStream("stream:late", source, { replayBuffer: 10 });

    const promiseB = (async () => {
      for await (const c of streamB) {
        receivedB.push(c);
      }
    })();

    await Promise.all([promiseA, promiseB]);

    // Both subscribers received all 3 tokens thanks to replay buffer
    expect(receivedA).toEqual(["token-1", "token-2", "token-3"]);
    expect(receivedB).toEqual(["token-1", "token-2", "token-3"]);
  });
});
