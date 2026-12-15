# Examples Directory

## Overview

These 12 standalone scripts show how to count upstream calls, inspect shared
results and handle cancellation. They import the [library](../src/README.md)
from source and simulate their upstream services locally.

## Interface

From the repository root, run `npm run example:01` through `npm run example:12`
individually, or `npm run examples` to run them in order. Each script starts
its own `main()` when loaded. The package exports the library separately.
`[../package.json:scripts.examples]` `[../package.json:exports]` `[01-basic-async.ts:main]`

### Index of Examples

| npm script | Scenario | What to look for in `main()` |
|------|----------|-------------------|
| [`example:01`](01-basic-async.ts) | Basic async calls | Five direct reads, five shared reads, a later read and lifecycle hooks. `[01-basic-async.ts:main]` |
| [`example:02`](02-http-fetch.ts) | HTTP | Three independently readable responses from one mock GET, then distinct URLs and methods. `[02-http-fetch.ts:main]` |
| [`example:03`](03-grpc-client.ts) | Unary gRPC | Compare the proxy with `dedupeGrpcCall`. A simulated incoming cancellation aborts one caller while the other finishes the shared RPC. `[03-grpc-client.ts:main]` |
| [`example:04`](04-ttl-caching.ts) | Cache lifetime | Inspect `hasCached`, manual invalidation and `onExpire` with a 1,500 ms TTL. `[04-ttl-caching.ts:main]` |
| [`example:05`](05-abort-signal.ts) | Cancellation | One caller leaves, all callers leave, then a caller uses `AbortSignal.timeout()`. `[05-abort-signal.ts:main]` |
| [`example:06`](06-database-thundering-herd.ts) | Product lookup | Count simulated queries for 100 callers requesting the same SKU. `[06-database-thundering-herd.ts:main]` |
| [`example:07`](07-express-gateway.ts) | Gateway simulation | Ten requests share token verification with a one-second TTL. `[07-express-gateway.ts:main]` `[07-express-gateway.ts:coal]` |
| [`example:08`](08-websocket-reconnect.ts) | Reconnection | Five concurrent calls share a simulated handshake. `[08-websocket-reconnect.ts:main]` |
| [`example:09`](09-concurrency-100-benchmark.ts) | Concurrency | Compare 100 async, HTTP and gRPC callers, a 50/50 cancellation split and two waves of cache callers. `[09-concurrency-100-benchmark.ts:main]` |
| [`example:10`](10-advanced-features.ts) | Resilience and metrics | Stale refresh, retry, circuit breaking, batching, queueing, GraphQL, fallback and Prometheus output. `[10-advanced-features.ts:main]` |
| [`example:11`](11-redis-distributed.ts) | Distributed coordination | Three coalescers share one in-memory Redis simulation. `[11-redis-distributed.ts:main]` |
| [`example:12`](12-streaming-and-mutation.ts) | Streams and writes | Three token subscribers, a read during a write, tag invalidation and canonical query keys. `[12-streaming-and-mutation.ts:main]` |

## Invariants

- In example 05 the surviving caller receives its result. When both callers leave, the worker's shared signal cancels its timer. `[05-abort-signal.ts:main]` `[05-abort-signal.ts:slowTask]`
- Example 07 hashes the token after removing the bearer prefix. The mock verifier always returns success. `[07-express-gateway.ts:authenticateRequest]` `[07-express-gateway.ts:verifyTokenUpstream]`
- In example 12 the read started during the write should return 45. Invalidating the shared user tag removes both cached entries. `[12-streaming-and-mutation.ts:main]`

## Side Effects

- The scripts use timers and print results. Example 07 prints part of its dummy token, so keep the fixture synthetic. `[02-http-fetch.ts:mockFetch]` `[07-express-gateway.ts:verifyTokenUpstream]`
- Example 11 stores expiring values in a map and emits messages in a microtask. For a real Redis run, see the [stress harness](../stress/README.md). `[11-redis-distributed.ts:LocalRedisServer]`

## Verification

Run `npm test` from the repository root for assertions. The example scripts
print their expected counts and catch errors with `console.error`, so check
the output when running them directly. `[09-concurrency-100-benchmark.ts:main]`

### How to Run the Examples

Use `npx tsx` with a script path or the corresponding npm script.

```bash
# Example 1: Basic async dedup
npx tsx examples/01-basic-async.ts

# Example 2: HTTP fetch dedup
npx tsx examples/02-http-fetch.ts

# Example 3: gRPC client proxy
npx tsx examples/03-grpc-client.ts

# Example 4: TTL caching & invalidation
npx tsx examples/04-ttl-caching.ts

# Example 5: AbortSignal cancellation
npx tsx examples/05-abort-signal.ts

# Example 6: Database thundering herd simulation
npx tsx examples/06-database-thundering-herd.ts

# Example 7: API Gateway upstream verification
npx tsx examples/07-express-gateway.ts

# Example 8: WebSocket reconnection lock
npx tsx examples/08-websocket-reconnect.ts

# Examples 9–12: concurrency, advanced features, simulated Redis, streams and writes
npm run example:09
npm run example:10
npm run example:11
npm run example:12
```

Run the full set in order with one command.

```bash
npm run examples
```
