/**
 * Example 12: Streaming & Write Barrier Mutation Showcase
 *
 * Demonstrates:
 * 1. LLM Token Stream Multiplexer: 1 upstream AI stream teed to 3 concurrent subscribers.
 * 2. Write Barrier: Read-after-write consistency protecting against race conditions.
 * 3. Tag-based invalidation across multiple cached records.
 * 4. Canonical Query Normalization (sorting parameter orders).
 */

import { Coalescer, canonicalHttpKey } from "../src/index.js";

function delay(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function main() {
  console.log("===============================================================");
  console.log("  COALESCE-ASYNC: STREAMING, MUTATION BARRIER & CANONICAL KEYS ");
  console.log("===============================================================\n");

  const coal = new Coalescer({ ttl: 5000 });

  // ─── 1. LLM Token Stream Multiplexer ──────────────────────────────
  console.log("--- 1. LLM Streaming Deduplication (dedupeStream) ---");
  let aiStreamsGenerated = 0;

  async function* simulateLlmTokenStream(signal: AbortSignal) {
    aiStreamsGenerated++;
    console.log("  --> [AI Model] Generating token stream for prompt...");
    const tokens = ["Artificial", "Intelligence", "meets", "Request", "Coalescing", "!"];
    for (const t of tokens) {
      if (signal.aborted) break;
      await delay(40);
      yield t;
    }
  }

  console.log("3 clients request the exact same AI stream concurrently...");

  const sub1 = coal.dedupeStream("ai:prompt-1", simulateLlmTokenStream);
  const sub2 = coal.dedupeStream("ai:prompt-1", simulateLlmTokenStream);
  const sub3 = coal.dedupeStream("ai:prompt-1", simulateLlmTokenStream);

  const [t1, t2, t3] = await Promise.all([
    (async () => {
      const chunks: string[] = [];
      for await (const c of sub1) chunks.push(c);
      return chunks.join(" ");
    })(),
    (async () => {
      const chunks: string[] = [];
      for await (const c of sub2) chunks.push(c);
      return chunks.join(" ");
    })(),
    (async () => {
      const chunks: string[] = [];
      for await (const c of sub3) chunks.push(c);
      return chunks.join(" ");
    })(),
  ]);

  console.log("  Client 1 received stream:", t1);
  console.log("  Client 2 received stream:", t2);
  console.log("  Client 3 received stream:", t3);
  console.log(`  Upstream AI generation calls made: ${aiStreamsGenerated} (expected: 1!)\n`);

  // ─── 2. Write Barrier Mutation Lock ───────────────────────────────
  console.log("--- 2. Write Barrier / Mutation Lock (mutate) ---");
  let inventory = 50;
  let dbQueries = 0;

  async function getInventory() {
    dbQueries++;
    await delay(30);
    return inventory;
  }

  // Pre-warm cache
  const cachedInventory = await coal.dedupe("inventory:widget", getInventory);
  console.log(`  Initial cached inventory: ${cachedInventory}`);

  // Trigger mutation (e.g. user orders 5 widgets)
  console.log("  Executing mutation: deducting 5 widgets with write barrier...");
  const mutatePromise = coal.mutate("inventory:widget", async () => {
    await delay(50);
    inventory = 45; // Updated database state
    return "ORDER_PLACED";
  });

  // Concurrent read happens while mutation is in progress
  const readDuringMutation = coal.dedupe("inventory:widget", getInventory);

  const [mutResult, freshStock] = await Promise.all([mutatePromise, readDuringMutation]);

  console.log(`  Mutation status: ${mutResult}`);
  console.log(`  Read during mutation observed fresh stock: ${freshStock} (NOT stale 50!)`);
  console.log(`  Total DB queries: ${dbQueries}\n`);

  // ─── 3. Cache Tagging & Invalidation ──────────────────────────────
  console.log("--- 3. Cache Tagging & Invalidation ---");
  await coal.dedupe("user:10:profile", async () => ({ name: "Alice" }), { tags: ["user:10"] });
  await coal.dedupe("user:10:settings", async () => ({ theme: "dark" }), { tags: ["user:10"] });

  console.log(`  Cached entries before invalidateTag: has profile=${coal.hasCached("user:10:profile")}, has settings=${coal.hasCached("user:10:settings")}`);

  console.log("  Calling coal.invalidateTag('user:10')...");
  coal.invalidateTag("user:10");

  console.log(`  Cached entries after invalidateTag: has profile=${coal.hasCached("user:10:profile")}, has settings=${coal.hasCached("user:10:settings")}\n`);

  // ─── 4. Canonical Query Normalizer ────────────────────────────────
  console.log("--- 4. Canonical Query Normalizer ---");
  const key1 = canonicalHttpKey("GET", "/api/products?sort=price&category=phones&page=1");
  const key2 = canonicalHttpKey("GET", "/api/products?page=1&category=phones&sort=price&_t=17955210");

  console.log("  URL 1 Key:", key1);
  console.log("  URL 2 Key:", key2);
  console.log(`  Do reordered query params match canonical key? ${key1 === key2} ✅\n`);
}

main().catch(console.error);
