/**
 * Example 2: HTTP Request Deduplication with coalescedFetch
 *
 * Demonstrates drop-in fetch deduplication, cloned response streams,
 * and custom key generation.
 */

import { coalescedFetch } from "../src/index.js";

let networkCalls = 0;

// Mock underlying fetch to simulate remote server
async function mockFetch(input: RequestInfo | URL, init?: RequestInit): Promise<Response> {
  networkCalls++;
  const url = typeof input === "string" ? input : input.toString();
  const method = init?.method ?? "GET";
  console.log(`  --> [Network] Wire request: ${method} ${url}`);

  await new Promise((resolve) => setTimeout(resolve, 200));

  const body = JSON.stringify({
    url,
    method,
    timestamp: Date.now(),
    data: "Mock response data",
  });

  return new Response(body, {
    status: 200,
    headers: { "Content-Type": "application/json" },
  });
}

async function main() {
  console.log("=== Scenario 1: Concurrent GET requests ===");
  const fetch = coalescedFetch({}, mockFetch as typeof globalThis.fetch);

  networkCalls = 0;
  console.log("3 components simultaneously request /api/products/101...");

  const [res1, res2, res3] = await Promise.all([
    fetch("https://api.example.com/products/101"),
    fetch("https://api.example.com/products/101"),
    fetch("https://api.example.com/products/101"),
  ]);

  console.log(`Network calls made: ${networkCalls} (expected: 1)`);

  // Each caller gets an independent Response object with its own readable stream!
  const data1 = await res1.json();
  const data2 = await res2.json();
  const data3 = await res3.json();

  console.log("Caller 1 data:", data1);
  console.log("Caller 2 data:", data2);
  console.log("All responses successfully read their body independently: true");

  console.log("\n=== Scenario 2: Different query params / methods ===");
  networkCalls = 0;
  await Promise.all([
    fetch("https://api.example.com/products/101"),
    fetch("https://api.example.com/products/102"), // Different URL
    fetch("https://api.example.com/products/101", { method: "POST", body: '{"qty":1}' }), // Different method/body
  ]);
  console.log(`Distinct requests network calls: ${networkCalls} (expected: 3)`);
}

main().catch(console.error);
