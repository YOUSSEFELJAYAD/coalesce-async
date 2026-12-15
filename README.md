![coalesce-async — Share one in-flight operation. Five requests converge and the result returns to all five callers.](assets/coalesce-async-banner.gif)

# coalesce-async

**Share one in-flight read across callers in JavaScript and TypeScript.**

Three requests ask for the stock count of the same item in the same warehouse.
With one `Coalescer` and a common key, the first request starts a lookup.
The other two join it. Each caller can stop waiting independently.
Once the lookup finishes, the next request starts fresh unless you enable
caching.

[Download the explainer (MP4)](assets/coalesce-async-explainer.mp4) · [Read the transcript](assets/coalesce-async-explainer.md) · 11 min 16 s · 74 MB

On GitHub, select **View raw**, then open the downloaded video.

The narrated animation shows three requests converging on one stock lookup
and the result returning to each caller. It then shows when to batch reads,
share a stream or keep operations separate. Captions are included.

[Quick start](#quick-start) · [Choose an API](#capabilities) · [Examples](./examples/README.md) · [API reference](docs/API.md) · [Guides](#documentation) · [Verification](#system-verification) · [License](#license)

## Quick Start

From a clean checkout with Node 24 and npm, build the library and run the
[first example](examples/01-basic-async.ts). It counts simulated database
calls with and without sharing.

```sh
npm ci
npm run build
npm run example:01
```

For a smaller experiment, save this as `stock.mjs` in the repository root
after building and run `node stock.mjs`. It needs no database or network.

```js
import { setTimeout as delay } from "node:timers/promises";
import { Coalescer, compositeKey } from "coalesce-async";

const reads = new Coalescer();
const key = compositeKey("stock", "north", "SKU-42"); // Operation, warehouse, item
let lookups = 0;

function readStock(callerSignal) {
  return reads.dedupe(key, groupSignal => {
    lookups += 1;
    return delay(25, 12, { signal: groupSignal }); // Simulate a read returning 12 units.
  }, { signal: callerSignal });
}

const counts = await Promise.all([readStock(), readStock(), readStock()]);
console.log(counts, lookups); // Expected [12, 12, 12] and 1 lookup

await readStock();
console.log(lookups); // Expected 2 lookups
```

**Try changing one line.** Replace `new Coalescer()` with
`new Coalescer({ ttl: 1_000, maxEntries: 500 })`. The overlapping calls
still share the work. If the later call arrives within a second of completion,
it reuses the result and the lookup count stays at one.

## Capabilities

| What you need | Start here |
| --- | --- |
| Share concurrent reads for the same key | [`Coalescer.dedupe`](docs/API.md#dedupe) |
| Keep recent results or refresh stale ones in the background | [`ttl`, `swr` and `maxEntries`](docs/API.md#constructor-coalesceroptions) |
| Group different keys into one ordered bulk lookup | [`Batcher.load` and `loadMany`](docs/API.md#batcher) |
| Coordinate reads with a local write | [`mutate`](docs/API.md#mutate), `invalidate`, `invalidateTag` and `invalidatePattern` |
| Share an async iterable from its first chunk | [`dedupeStream` and `StreamFlight`](docs/API.md#dedupestream) |
| Wrap an HTTP, unary gRPC or GraphQL client | [`coalescedFetch`, `coalescedGrpc` and `coalescedGraphQL`](docs/API.md#protocol-wrappers) |
| Share eligible HTTP responses on the server | [`createExpressMiddleware` and `createWebMiddleware`](docs/API.md#web-middlewares) |
| Coordinate reads across workers | [`RedisDistributedCoalescer`](docs/API.md#redisdistributedcoalescer) |
| Limit concurrency and handle transient failures | [Queue options](docs/API.md#constructor-coalesceroptions), [`executeWithRetry`](docs/API.md#executewithretry) and [`CircuitBreaker`](docs/API.md#circuitbreaker) |
| Inspect counters, export Prometheus text or trace a call | [`getMetrics` and `toPrometheusMetrics`](docs/API.md#metrics--prometheus), [`TracedCoalescer`](docs/API.md#tracedcoalescer) |

## System Overview

Create one `Coalescer` per group of callers that can share work. An instance
created inside a request can only join reads made through that instance.
The first caller supplies the function and retry policy for the shared work.
For separate processes, use `RedisDistributedCoalescer` with a shared prefix
and keys that mean the same thing to every worker.

```mermaid
flowchart LR
    calls["Concurrent reads"] --> local["Coalescer"]
    local -->|"cache miss, no active read"| work["Caller-supplied function"]
    work -->|"result or error"| local
    local -->|"per-caller outcome"| calls
```

### Global invariants

- **Share a key only when callers can share the result.** Include the operation,
  tenant, access scope and every input that affects the response. For example,
  use `compositeKey("stock", tenantId, scopeId, warehouseId, sku)`. Use stable
  values across processes. Keep credentials out of keys and URLs.
- **Give each caller its own signal.** In the example, `callerSignal` cancels
  one wait. The last caller to leave aborts `groupSignal`. Pass that signal to
  the upstream operation so it can stop. Each caller can supply its own
  `fallback`, and fallback values stay out of the cache.
- **Choose reads that can run again.** Retries, background refreshes and Redis
  lease expiry can all cause repeated work. Keep writes separate from shared
  reads. A local write barrier coordinates one instance.

### Global side effects

A local instance holds active calls and optional cache entries in memory.
Set `maxEntries` to bound the number of retained entries. Redis coordination
writes expiring keys and uses Pub/Sub and polling. Tracing passes keys and
exceptions to the tracer you supply.

## Common patterns

Append the first three snippets to `stock.mjs` with caching disabled on `reads`.

### Cancel one caller

Both calls use the same key.
The second caller keeps the lookup alive when the first leaves.

```js
const controller = new AbortController();
const first = readStock(controller.signal);
const second = readStock();
controller.abort();

const results = await Promise.allSettled([first, second]);
console.log(results.map(result => result.status)); // ["rejected", "fulfilled"]
```

### Keep reads in step with a write

Use the same key and instance for both operations. Here the in-memory value
stands in for a database row.

```js
const inventory = new Coalescer({ ttl: 60_000, maxEntries: 500 });
let onHand = 12;
const read = () => inventory.dedupe(key, async () => onHand, {
  tags: ["warehouse:north"],
});

await read(); // 12
await inventory.mutate(key, async () => { onHand = 11; });
await read(); // 11
```

`mutate` waits for running reads of that key, holds back new ordinary reads
and clears the cached result even if the write fails. For a larger change,
`inventory.invalidateTag("warehouse:north")` removes related entries.
For human-readable keys such as `stock:SKU-42`, you can also use
`inventory.invalidatePattern("stock:*")`.
`compositeKey` returns a hash, so tags are useful for grouping its results.

### Share a stream

Pass an `AsyncIterable` factory to `dedupeStream`. Two subscribers can share
one token stream while the buffer still holds every chunk from the start.
Once the replay buffer overflows, a new subscriber starts a fresh source.

```js
async function* tokens(signal) {
  for (const word of ["In", " stock"]) {
    yield await delay(10, word, { signal });
  }
}

const a = reads.dedupeStream("demo:stock-summary", tokens);
const b = reads.dedupeStream("demo:stock-summary", tokens);
const chunks = await Promise.all([Array.fromAsync(a), Array.fromAsync(b)]);
console.log(chunks.map(parts => parts.join(""))); // ["In stock", "In stock"]
```

Consume each subscription or cancel it. See the
[streaming and mutation example](examples/12-streaming-and-mutation.ts)
for subscriber output and timing.

### Add HTTP middleware

Mount Express middleware after the code that resolves caller identity and
parses request bodies. Here `app` is an existing Express application.

```js
import { createExpressMiddleware } from "coalesce-async";

app.use(createExpressMiddleware({
  ttl: 2_000,
  includeHeaders: ["accept-language"],
}));
```

For a Web `Request` and a handler returning `Promise<Response>`, use
[`createWebMiddleware`](docs/API.md#createwebmiddleware). If you build
[canonical HTTP keys](docs/API.md#canonical-key-utilities) directly,
`canonicalHttpKey` includes only headers you select with `includeHeaders`.

## Documentation

| Guide | What you’ll find |
| --- | --- |
| [API reference](docs/API.md) | Signatures, options, defaults and known limits |
| [Recipes](docs/RECIPES.md) | Database reads, HTTP clients, gRPC cancellation and custom keys |
| [Architecture](docs/ARCHITECTURE.md) | Diagrams of read sharing, cache refreshes, write barriers and Redis coordination |
| [Research and prior art](docs/RESEARCH.md) | The problem, design influences and related libraries |
| [Test inventory](docs/TEST-COVERAGE.md) | Scope of the checks, optional prerequisites and recorded limitations |

### Subdirectories & System Boundaries

| Directory | Start here |
| --- | --- |
| [Library](./src/README.md) | The [TypeScript](https://www.typescriptlang.org/) implementation and [public exports](src/index.ts) |
| [Examples](./examples/README.md) | Twelve examples, including a [Redis simulation](examples/11-redis-distributed.ts) |
| [Stress harness](./stress/README.md) | Local bursts and real Redis connections in one Node process |

Relative links into `docs/`, `examples/`, `src/`, `stress/` and `tests/`
refer to files in the source repository. These directories are outside the
[package’s declared file list](package.json). Links to headings within this
README stay on this page.

## Safety defaults

Share a response only when both callers are entitled to it. The following
defaults apply to the built-in keys. Make tenant and user identity explicit
when the library cannot see them. See the [known limits](#known-limits)
for inputs that need special handling.

<details>
<summary>HTTP middleware · identity, routing, cache eligibility and URL handling</summary>

### HTTP middleware

- **Caller identity** includes a hash of `Authorization`, `Cookie`, `Proxy-Authorization` and `X-Api-Key`. Express also keys on the available TLS client fingerprint. Use `identity` for additional context such as tenant and user IDs.
- **Routing headers** include `Host`, `:authority`, `Forwarded`, `X-Forwarded-Host`, `X-Forwarded-Proto`, `X-Forwarded-Port`, `X-Forwarded-Prefix`, `X-Original-URL` and `X-Rewrite-URL`. If the client IP affects the response, include it explicitly.
- **Range and conditional headers** include `Range`, `If-Range`, `If-None-Match`, `If-Modified-Since`, `If-Match` and `If-Unmodified-Since`. They separate requests for partial or conditional responses from ordinary reads.
- **Response variants** must match the headers named in `Vary` before replay. Middleware learns those headers for later requests. `Vary: *`, `Set-Cookie`, `private` and `no-store` make waiting requests run their own handlers.
- **TTL storage** requires a 2xx or 3xx status and a body within `maxCachedBodyBytes` (256 KiB by default). Middleware checks cache directives and expiry. New instances default to 500 entries. A supplied `Coalescer` retains its own capacity. Both factories support `(coalescer, options)` and expose the instance as `middleware.coalescer`. A `shouldCache` rule receives the captured response or a passthrough marker.
- **URL normalization** sorts query groups by decoded name, keeps repeated values in order and drops empty segments, `_t`, `_` and `nocache`. Use `stripQueryParams: []` to keep all names. For absolute HTTP(S) URLs it lowercases the scheme and host and fills in an empty path with `/`. It encodes literal whitespace and preserves path encodings, trailing slashes and fragments.
- **Web methods** use Fetch spelling rules. For extension methods, enable the exact spelling handled by the route. The default Web key separates `REPORT` and `Report`.
- **Custom keys** replace the built-in key. With `keyGenerator`, include every credential and tenant field needed to separate callers. Explicit `identity`, `headerMode` and the response’s `Vary` still apply. Retry downstream operations within the handler. Middleware never retries the handler itself.

</details>

<details>
<summary>Fetch, GraphQL and gRPC · request scope and cancellation</summary>

### Protocol wrappers and keys

- **Fetch** defaults to GET and HEAD. Its key includes the URL, non-ignored request headers (including `baggage`) and options such as `redirect`, `credentials` and `dispatcher`. It skips tracing headers such as `traceparent` and `x-request-id`. Use `includeHeaders` to force them into the key. With a custom `keyFn`, include every input that changes who may share a response.
- **Personal Fetch responses** stay out of the cache. Followers fetch their own copies when the runtime exposes `Set-Cookie`, `Cache-Control: private` or `no-store`, `Vary: *` or a `Vary` field the wrapper ignores. A successful refresh with these restrictions also retires the previous stale entry. Each caller can abort its own body. A failed or oversized body loses its cache entry. The default body limit is 5 MiB.
- **GraphQL** accepts query strings and parsed documents and includes request extras such as headers and context in the key. Detected mutations, subscriptions, batches, unknown documents and forced network reads pass through. Responses with a nonempty `errors` array stay out of the cache.
- **gRPC** can coalesce writes unless you supply a `methods` allowlist of safe unary reads. `exclude` takes precedence. Pass credentials in `metadata` or `callOptions` when using `dedupeGrpcCall`. The helper cannot see values captured only inside a function.
- **gRPC cancellation** requires an [application bridge](docs/RECIPES.md#grpc-microservice-client). Forward each incoming call's cancellation or deadline to its own abort signal. Use the group signal for shared upstream work.
- **Client caches** default to 500 entries when enabled. Treat shared GraphQL and gRPC results as immutable.
- **Key material** such as selected headers is hashed with `strongHash` (SHA-256). URLs and caller-supplied keys can still contain readable text. `stableStringify` handles deep structures and cycles, hashes long parts and falls back to instance identity for repeatedly visited cyclic objects. One-shot iterators are keyed by instance without consuming them. Functions, opaque class instances and detected `#private` state can also use instance identity. Use explicit immutable key parts for private or externally stored state. A reused instance can keep its identity after its internal state changes.

</details>

<details>
<summary>Express and Web handlers · response replay and streaming</summary>

### Handler state and response replay

- **Header tracking** in Express (`headerMode: "auto"`) includes explicit reads of tracing and client-IP headers, even when the handler also enumerates headers. Web defaults to `"all"`, which skips connection and tracing noise as well as `X-Forwarded-For`, `X-Real-IP`, `X-Client-IP`, `True-Client-IP` and `CF-Connecting-IP`. Use `includeHeaders` or `identity` for any of these that affect the response. Express tracks reads through a Proxy, so `structuredClone(req.headers)` throws while it runs. Clone a copy with `structuredClone({ ...req.headers })`, or use `headerMode: "all"`.
- **Stale responses** behave differently in the two handlers. The Express request that starts a refresh runs the live handler and gets its response. Followers can receive stale copies during that refresh. Web middleware can return a stale response to the initiating caller too.
- **Capture limits** let followers run their own handlers when Express flushes headers or starts an event stream. If a Web body stalls past `handlerTimeoutMs`, followers also proceed independently. The foreground leader keeps its stream, including buffered bytes. The middleware cancels timed-out background bodies.
- **Express request state** includes eligible own properties such as `req.user`, `req.ctx`, `req._tenant`, non-enumerable fields and symbols. The default key also accounts for session content, parsed query values, rewritten URLs and `res.locals`. Request IDs and loggers are normally ignored. The middleware walks attached state on every request and bypasses sharing if it cannot safely read or serialize it. Use `ignoreRequestProps` only for irrelevant fields. Supply `identity` for outside state such as a `WeakMap` or data stored elsewhere on `res`.
- **Unread request bodies** cause Express to bypass sharing. Express checks the request stream because some parsers set `req.body` to `{}` even when they skip the body. Mount the parser first to include the parsed body in the default key. Web middleware bypasses requests with a body.
- **Each request keeps its own pre-set response headers.** Headers that earlier middleware already put on the response (request-id echo, CORS origin, rate-limit counters) stay with that request. The middleware replays changes made by the handler. Responses that send trailers are not shared.

</details>

<details>
<summary>Redis · leases, freshness, remote results and shutdown</summary>

### Redis coordination

- See the [Redis configuration examples](docs/API.md#redis-configuration-examples) for `ioredis`, the node-redis adapter and server checks. Use a separate `subscriberRedis` connection. The library calls `redis.duplicate()` when available if you omit it.
- **Before dispatch**, the elected worker checks its token and counts command latency against the lease. If renewal is already due, it must refresh atomically or re-enter election. `waitTimeoutMs` covers election and waiting for peers. Configure Redis client command timeouts and an upstream deadline separately. A disconnect can fail callers, and lost Redis state can allow overlapping executions.
- **Lease renewal and release** check ownership atomically with `eval` when supported. Without scripts, a separate `GET` followed by `DEL`, `PEXPIRE` or `SET ... XX` can still affect a successor. Prefer a client with working single-key `EVAL` support. Clients unable to renew a lease require `allowNonRenewableLocks: true`.
- **Freshness** uses Redis arrival order when both sequence numbers are reliable (`eval`, or `incr` with `pexpire`). Otherwise the waiter compares the completion timestamp with its call time plus `clockSkewMs`. Set `resultReuseMs` to reuse completed successes deliberately.
- **Remote results** cross Redis as JSON. Remote errors retain only their name and message. A Redis follower receives no gRPC status code or trailing metadata. Use `await coalescer.close()` at shutdown to stop lease renewals, clear the local cache and close an internally duplicated subscriber. Close any connections you supplied separately.
- **After writes**, local invalidation leaves peer caches and Redis reuse entries intact. Use a [shared committed revision](docs/RECIPES.md#database-query-dedup) in the key when readers need the new value immediately.
- **Local metrics** count Redis coordination on each participating instance. Count actual upstream attempts inside the elected callback.

</details>

## Behaviour worth knowing

### Cache and capacity

- `ttl` and `swr` both default to zero. To store a result, enable a lifetime
  and allow storage through the instance and active callers’ `shouldCache`
  rules. A rule that throws prevents storage.
- `prime(key, value)` reports whether the cache accepted the value. Use
  `{ onlyIfIdle: true }` to skip a key with an active read or write. Expiry
  timers hold weak references to cache entries and their owner.
- `invalidate`, `invalidateTag` and `invalidatePattern` prevent matching
  in-flight reads from filling the cache. Existing callers can finish.
  A later caller waits for the old read to settle, then gets a fresh read.
- At `maxInflight` the default is to reject new work. Set `overflow: "queue"`
  to wait for capacity. A cancelled operation holds its slot until upstream
  work settles, even when `size` has fallen to zero. Set upstream deadlines.
- A stale result can still be served when capacity or the circuit breaker
  prevents a background refresh. [Cache example](examples/04-ttl-caching.ts)

### Nested calls and writes

- Use `tx.dedupe` inside `mutate` and `ctx.mutate` inside `dedupe`. Calls
  through these handles keep their context across `await`. For direct calls,
  the library looks for `AsyncLocalStorage` or `AsyncContext.Variable`.
  You can also supply `new Coalescer({ asyncContext })`.
- A read inside a write to the same key can see intermediate state. Await
  the write first if you need its final value. Sibling writes to the same
  key run in order. A nested write can run before an outside write that
  is waiting for its parent read.
- A mutation keeps its key while a nested mutation is still writing.
  After an execution finishes, calls from its old handles count as outside
  calls. If nested calls form a [wait cycle](docs/ARCHITECTURE.md#9-wait-cycles),
  the operation that closes the cycle can run directly.
- An outside stream opening waits for a write to finish. A stream opened
  inside a write to the same key runs separately. Existing streams may
  continue through a write or invalidation.

### Batching and retries

- `Batcher` expects one result per distinct key in the same order as the
  input. An `Error` in one position rejects callers for that key. The
  default comparison includes own fields even if `toJSON()` omits them.
  Use a deterministic `keySerializer` that covers the full lookup scope.
- `executeWithRetry` counts the first call as an attempt. For example,
  `attempts: 3` allows up to two retries. A retry can run the original
  function again for all remaining callers.
- `CircuitBreaker.acquire()` returns `false` for a closed circuit or a
  numeric token for a half-open trial. Pass it back unchanged to
  `recordSuccess`, `recordFailure` or `release`. The breaker ignores reports
  from replaced trials.

## Known limits

The [API guide](docs/API.md#known-limits-and-how-to-handle-them) explains
these limits with examples.

| Situation | What to do |
| --- | --- |
| `structuredClone(req.headers)` throws during Express header tracking | Clone `{ ...req.headers }` or use `headerMode: "all"`. |
| A class keeps lookup state in private fields or a `WeakMap` | Supply explicit immutable values for every input that changes the result. |
| A large typed array carries extra lookup fields | Use [explicit scope and an exact byte range](docs/API.md#large-typed-arrays) when those inputs completely describe the lookup. |
| Nested calls lose their context after `await` | Use the supplied context handle or configure `asyncContext`. |
| Queued inner calls need slots held by their parents | Fetch dependencies first, give the inner calls a separate instance or increase `maxInflight`. |
| A write must stop existing streams | Cancel their subscriptions explicitly. New callers get a fresh stream. |

## System Verification

### Running Examples & Tests

Use a clean checkout with Node 24, built-in SQLite, npm, tar and the declared
development dependencies, including Express. After the [build](#quick-start),
choose the command that matches what you want to inspect.

| Command | Scope |
| --- | --- |
| `npm test` | Default Vitest suite. Check the skip count. |
| `npm run examples` | All twelve examples, including the simulated Redis client |
| `npm run example:12` | Streaming, writes, tags and query normalization |
| `npm run stress` | Three workloads with one million `dedupe()` calls each at default sizes when Redis is available |

Certificate tests require OpenSSL. For the real Redis cases, set
`REDIS_TEST_PORT` to a disposable local Redis server’s port or make
`redis:7-alpine` available in Docker’s local image cache. The helper can
start a temporary container. Missing prerequisites can cause skips.
The [separate SDK checks](docs/TEST-COVERAGE.md#reproducing-the-checks)
use additional clients and run outside the default suite.

## Stress test of coalescer calls

```bash
npm run stress
```

The [stress harness](./stress/README.md) makes **three million calls to
`dedupe()`** at default sizes when Redis is available. It runs in one Node
process and uses timers for upstream work. It sends no HTTP traffic.
The [HTTP integration tests](tests/http-e2e.test.ts) count real loopback
requests separately.

- **Local** runs 5,000 bursts of 200 calls, up to 100 bursts at a time.
- **Ten coalescers sharing Redis** run 500 rounds with 200 calls per coalescer.
- **One coalescer using Redis** runs 5,000 rounds with 200 calls each.

Each distributed coalescer uses a separate pair of Redis connections.
The two Redis workloads use a 5 ms timer for each origin execution.

### Historical measurements on Node 26 and Linux x64

These figures describe earlier runs of the harness on a single machine.
They do not predict HTTP throughput or performance on another host.

| | Local | Ten coalescers with Redis | One coalescer with Redis |
|---|---|---|---|
| Calls answered | 1,000,000 | 1,000,000 | 1,000,000 |
| Times the function ran | 5,000 (once per burst) | 500 to 504 for 500 rounds | 5,000 (once per round) |
| Calls saved | 99.5% | 99.95% | 99.5% |
| Total time | 2.4 to 2.7 s | 7.6 to 7.9 s | about 35 s |
| Throughput | about 400,000 calls/s | about 130,000 calls/s | about 28,000 calls/s |
| Time for one round | n/a | median 15 ms, p95 20 ms, p99 23 ms | median 7 ms, p95 9 ms, p99 10.5 ms |
| Heap after the run (forced GC) | 7.2 MiB (7.9 before) | 8.1 MiB (7.4 before) | 8.2 MiB (7.9 before) |

The single-coalescer Redis workload runs ten times as many sequential rounds as the ten-coalescer workload.

The harness checks answer counts and burst or round IDs. Part 1 also checks
the total execution count and that no reads remain in flight or queued.
Parts 2 and 3 reject results computed before the round started and fail if
executions exceed 105% of the round count. Heap figures are measurements.

### Benchmark limits

- The historical runs used Redis 7 in Docker on the same host.
- The "pods" are `RedisDistributedCoalescer` instances in one Node process,
  each with two Redis connections. The harness exercises locking, publishing
  and freshness logic on one host. It does not measure cross-host latency
  or clock skew.
- A late arrival during lock handoff can cause another execution. In the
  historical ten-instance runs, typically 496 to 500 of 500 rounds ran once.
  One round ran four times across roughly 60 runs. With a single instance
  every round ran once.
- Parts 2 and 3 are skipped, and say so, when no Redis is available
  (`REDIS_TEST_PORT`, or Docker with the `redis:7-alpine` image).
- Sizes can be changed with `BURSTS`, `BURST_SIZE`, `PODS`, `PER_POD`,
  `ROUNDS` and `SAME_POD_ROUNDS`, for example
  `PODS=20 PER_POD=500 ROUNDS=100 npm run stress`.

---

## License

This project is licensed under the [MIT License](LICENSE).

Copyright (c) 2026 Youssef El jayad
