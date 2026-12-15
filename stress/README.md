# Stress harness

## Overview

`stress-1m.ts` measures how often the [library](../src/README.md) runs the
upstream function and checks the value each caller receives. It runs three
workloads in one Node process. Each defaults to one million calls to
`dedupe()`. Timers simulate the upstream function. Redis coordination uses
real connections. HTTP traffic is covered separately by the
[loopback tests](../tests/http-e2e.test.ts).

## Interface

Run `npm run stress` from the repository root. The script reads numeric
environment variables with `Number`. Use positive integers, since the Redis
percentiles require at least one round. `[../package.json:scripts.stress]`
`[stress-1m.ts:num]` `[stress-1m.ts:cluster]`

| Workload | Default settings | Execution |
|---|---|---|
| Local | `BURSTS=5000`, `BURST_SIZE=200` | Up to 100 concurrent bursts, each with its own key. `[stress-1m.ts:singleProcess]` |
| Multiple Redis clients | `PODS=10`, `PER_POD=200`, `ROUNDS=500` | Each simulated pod has its own coalescer. All use the same key and prefix within a run. `[stress-1m.ts:cluster]` |
| One Redis client pair | `PER_POD=200`, `SAME_POD_ROUNDS=5000` | The pod count is fixed at one. `[stress-1m.ts:SAME_POD_ROUNDS]` |

## Invariants

- The local run checks the answer count, burst IDs, total executions equal to `BURSTS`, and zero remaining in-flight and queued calls. `[stress-1m.ts:singleProcess]`
- Each Redis run checks the answer count and round IDs. Every result's computation time must be at or after the start of its round. Total executions may exceed the round count by at most 5%. The harness also reports how many rounds ran exactly once. `[stress-1m.ts:cluster]`
- A failed check sets the final exit code to 1. A skipped Redis workload alone leaves it at 0. The summary counts only completed calls and reports incomplete Redis coverage when a workload skips. `[stress-1m.ts:check]` `[stress-1m.ts:cluster]` `[stress-1m.ts:process.exit]`

## Side Effects

- Set `REDIS_TEST_PORT` to a decimal port from 1 through 65535 to use a disposable local server. Empty or invalid values fail immediately. Leave it unset to use a loopback-only Docker container from the cached `redis:7-alpine` image. A missing Docker executable or absent image skips the Redis workloads. Docker lookup errors, startup failures and readiness timeouts fail the run. `[../tests/helpers/resp-redis.ts:startRedisServer]` `[../tests/helpers/resp-redis.ts:waitUntilReady]`
- Each pod opens command and subscriber sockets. The coalescers use a timestamped prefix for Redis keys and messages. Cleanup closes the coalescers and clients and stops only containers the helper started. `[stress-1m.ts:cluster]` `[../tests/helpers/resp-redis.ts:startRedisServer]`
- The harness requests garbage collection when available and prints heap samples, throughput, call counts and Redis round latencies. These measurements have no pass threshold. `[stress-1m.ts:heap]` `[stress-1m.ts:singleProcess]` `[stress-1m.ts:cluster]`

## Verification

Run `npm test` from the repository root. For a short run of the harness itself,
use the following settings with disposable Redis available.

```bash
BURSTS=20 BURST_SIZE=10 PODS=2 PER_POD=5 ROUNDS=50 SAME_POD_ROUNDS=50 npm run stress
```

Expect 200 local answers, 500 across two pods and 250 from one pod. Look for
all three sets of checks and a final `RESULT: all checks passed`.
