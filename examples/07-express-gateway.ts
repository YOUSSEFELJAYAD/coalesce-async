/**
 * Example 7: HTTP API Gateway / Reverse Proxy Simulation
 *
 * Demonstrates how an API Gateway or BFF layer deduplicates requests
 * dispatched to microservices.
 */

import { Coalescer, strongHash } from "../src/index.js";

const coal = new Coalescer({
  ttl: 1000, // 1s micro-cache for high-frequency gateway endpoints
});

let upstreamAuthCalls = 0;

// Simulates an upstream OAuth/Auth service token verification
async function verifyTokenUpstream(token: string) {
  upstreamAuthCalls++;
  console.log(`  --> [Upstream Auth] Validating token "${token.slice(0, 10)}..."`);
  await new Promise((resolve) => setTimeout(resolve, 120));
  return {
    valid: true,
    userId: "usr_88219",
    roles: ["user", "premium"],
  };
}

// Gateway Auth Middleware function
async function authenticateRequest(authHeader: string) {
  const token = authHeader.replace(/^Bearer\s+/, "");
  // Deduplicate concurrent incoming requests using the same token.
  // Key on a hash of the token: keys show up in logs, metrics and traces.
  return coal.dedupe(`auth:token:${strongHash(token)}`, () => verifyTokenUpstream(token));
}

async function main() {
  console.log("Simulating 10 incoming requests arriving with the same JWT bearer token...");

  const dummyToken = "Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.dummy_payload";

  const responses = await Promise.all(
    Array.from({ length: 10 }, (_, i) => authenticateRequest(dummyToken))
  );

  console.log(`Incoming requests authenticated: ${responses.length}`);
  console.log(`Upstream verification calls made: ${upstreamAuthCalls} (expected: 1)`);
  console.log("User verified as:", responses[0].userId);
}

main().catch(console.error);
