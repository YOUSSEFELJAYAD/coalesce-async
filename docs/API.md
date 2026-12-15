# API Reference — `coalesce-async`

Complete reference for all classes, methods, wrappers, and options.

---

## Table of Contents

- [Coalescer](#coalescer)
  - [Constructor & Options](#constructor-coalesceroptions)
  - [dedupe()](#dedupe)
  - [dedupeStream()](#dedupestream)
  - [mutate()](#mutate)
  - [invalidate(), invalidateTag() & invalidatePattern()](#invalidate-invalidatetag--invalidatepattern)
  - [createBatcher()](#createbatcher)
  - [Metrics & Prometheus](#metrics--prometheus)
- [Web Middlewares](#web-middlewares)
  - [createExpressMiddleware()](#createexpressmiddleware)
  - [createWebMiddleware()](#createwebmiddleware)
- [Canonical Key Utilities](#canonical-key-utilities)
  - [canonicalHttpKey()](#canonicalhttpkey)
  - [normalizeUrlQuery()](#normalizeurlquery)
- [Protocol Wrappers](#protocol-wrappers)
  - [coalescedFetch()](#coalescedfetch)
  - [coalescedGrpc() & dedupeGrpcCall()](#coalescedgrpc--dedupegrpccall)
  - [coalescedGraphQL() & graphqlKey()](#coalescedgraphql--graphqlkey)
- [Distributed & Resiliency](#distributed--resiliency)
  - [RedisDistributedCoalescer](#redisdistributedcoalescer)
  - [CircuitBreaker](#circuitbreaker)
  - [executeWithRetry()](#executewithretry)
  - [Batcher](#batcher)
  - [TracedCoalescer](#tracedcoalescer)
- [Known Limits and How to Handle Them](#known-limits-and-how-to-handle-them)
  - [structuredClone(req.headers) throws](#1-structuredclonereqheaders-throws-inside-a-handler)
  - [Classes that hide their state](#2-a-class-that-hides-its-state-is-compared-by-its-visible-fields)
  - [Re-entrant calls without async context](#3-re-entrant-call-after-an-await-on-a-runtime-without-async-context)
  - [Nested calls and the overflow queue](#4-nested-calls-can-starve-when-the-overflow-queue-is-in-use)
  - [Mutations and running streams](#5-a-mutation-does-not-wait-for-streams-that-are-already-running)

---

## Coalescer

```ts
import { Coalescer } from "coalesce-async";
```

```mermaid
flowchart LR
    call["dedupe(key, fn)"] --> c{"cache?"}
    c -- fresh --> ret["return value"]
    c -- stale --> swr["return stale + refresh once"]
    c -- none --> f{"in flight?"}
    f -- yes --> join["join"]
    f -- no --> run["run fn once"]
    join --> ret
    run --> ret
```

The complete flow, with the queue, the circuit breaker and mutations, is in
[ARCHITECTURE.md](ARCHITECTURE.md#1-what-happens-to-one-dedupe-call).

### Constructor: `CoalescerOptions`

```ts
new Coalescer(options?: CoalescerOptions)
```

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `maxInflight` | `number` | `Infinity` | Maximum simultaneous shared executions. An abandoned execution holds its slot until it settles. |
| `overflow` | `OverflowStrategy` | `"reject"` | Choose `"reject"` to fail new keys at capacity or `"queue"` to wait for a slot. |
| `maxQueueSize` | `number` | `100` | Maximum queued callers when `overflow: "queue"`. |
| `queueTimeoutMs` | `number` | `10000` | Longest a queued caller waits before it is rejected. |
| `ttl` | `number` | `0` | Cache time-to-live in ms for successful results. |
| `swr` | `number` | `0` | Stale-while-revalidate window in ms after the TTL: the stale value is returned at once while one background refresh runs. |
| `maxEntries` | `number` | `Infinity` | Maximum cached entries before LRU eviction. |
| `shouldCache` | `(value, key) => boolean` | — | Return false to keep a result out of the cache. |
| `retry` | `RetryOptions` | — | Retry settings (see `executeWithRetry()`). |
| `circuitBreaker` | `CircuitBreakerOptions` | — | Circuit breaker settings (see `CircuitBreaker`). |
| `asyncContext` | `AsyncContextLike` | detected | Call-chain storage used to recognise re-entrant calls. Only needed on runtimes without `AsyncLocalStorage` / `AsyncContext`. |
| `onCoalesce` | `(key, waiters) => void` | — | Called when a caller joins a flight already in progress. |
| `onSettle` | `(key, durationMs, error?) => void` | — | Called when a flight settles. |
| `onExpire` | `(key) => void` | — | Called when a cached entry expires. |
| `onRevalidate` | `(key) => void` | — | Called when a background SWR refresh starts. |

Inspect the instance with `size` (registered in-flight keys), `queueSize`, `cacheSize`, `has(key)`, `hasCached(key)`, `hasStale(key)`, `hasStream(key)`, `entries()`.

---

### dedupe()

```ts
coalescer.dedupe<T>(
  key: string,
  fn: (signal: AbortSignal, ctx: CoalescerContext) => T | Promise<T>,
  options?: DedupeOptions<T>
): Promise<T>
```

Concurrent calls with the same key normally run `fn` once and share the result. The last departing caller aborts the group signal and detaches the flight. Its upstream work still counts against `maxInflight` until it finishes, even if `size` and `activeInflight` are zero. Forward the signal and use upstream timeouts to avoid blocking queued work.

`CoalescerContext` provides `dedupe`, `mutate` and `dedupeStream`. Its `background` flag also covers descendants of a stale refresh. `revalidating` identifies the refresh itself. Check `invalidated` before caching a derived result under another key.

- `signal` aborts when every caller of the flight has left: pass it to your I/O.
- `ctx` is a handle for nested calls: `ctx.dedupe(...)` and `ctx.mutate(...)` behave like the coalescer's own methods and know they are called from inside this execution (see Known Limits §3).

#### `DedupeOptions<T>`
- `signal?: AbortSignal`: this caller's own abort signal. Aborting it rejects this caller only.
- `tags?: string[]`: cache tags for group invalidation.
- `retry?: RetryOptions`: overrides merged with instance settings for the executing call.
- `fallback?: (error: Error) => T | Promise<T>`: Each caller can recover from a shared failure independently. The cache excludes fallback values. Aborting the caller during an asynchronous fallback rejects its wait. The fallback itself may continue running.
- `shouldCache?: (value: T) => boolean`: every active participant’s rule and the instance rule must allow storage. A throwing rule vetoes storage.

---

### dedupeStream()

```ts
coalescer.dedupeStream<T>(
  key: string,
  sourceFactory: (signal: AbortSignal) => AsyncIterable<T>,
  options?: StreamMultiplexerOptions
): AsyncIterable<T>
```

Shares one streaming source (LLM tokens, SSE) between concurrent subscribers. Every subscriber receives the stream from its first chunk. Streams have separate limits. The `maxInflight`, queue, circuit breaker, retry and TTL settings for `dedupe()` do not apply. A signal that is already aborted rejects on iteration.

- `replayBuffer?: number`: chunks retained so late joiners can be replayed the start (default: 1000). Once a stream has produced more than this, a new caller gets a fresh upstream instead of joining mid-stream.
- `maxPendingChunks?: number` limits the live backlog per subscriber to 10,000 chunks by default. Initial replay chunks are counted separately.
- `signal?: AbortSignal`: stops this subscriber. When every subscriber has left, the upstream is cancelled.

---

`StreamFlight<T>(maxBuffer, onComplete, onAbandon?)` is the lower-level multiplexer. Construct it with `new`, subscribe with `subscribe(signal?, maxPendingChunks?)` and start it once with `start(sourceFactory, upstreamSignal)`. Each iterator registers independently when created. Check `joinable` and `subscriberCount` for its state. The high-level `dedupeStream` reserves its first subscriber immediately, so consume the result or abort its signal. The replay bound must be a nonnegative safe integer and the pending bound a positive safe integer.

### mutate()

```ts
coalescer.mutate<T>(key: string, fn: (tx: CoalescerContext) => Promise<T>): Promise<T>
```

The write barrier holds back new reads of `key`, waits for running reads, executes `fn`, drops the cache entry even on failure and releases waiting reads. Mutations of one key run one after another. A same-key mutation nested inside another runs as part of it. Inside `fn`, `tx.dedupe(key, ...)` runs directly and sees the write. Await nested work that must finish before the write completes.

An unobserved cross-key join from a writer leaves new stream openings and queued readers behind the write. An awaited dependency cycle can allow a nested read during the write to avoid deadlock. A half-open breaker observer that starts a write leaves the blocked queue's original deadlines and individual cache predicates in effect. If the leader cancels there, the oldest surviving caller supplies the operation.

The barrier applies to one `Coalescer` instance. When using Redis, see [cache scope after writes](#redisdistributedcoalescer) before relying on read-after-write consistency.

---

### invalidate(), invalidateTag() & invalidatePattern()

```ts
coal.invalidate("user:profile:42");        // one key
coal.invalidate();                         // everything
coal.invalidateTag("user:42");             // every entry tagged "user:42"
coal.invalidatePattern("user:profile:*");  // keys matching a wildcard (or a RegExp)
```

All three forms also prevent matching in-flight results from filling the cache. Existing callers still receive the result. Later callers wait for a fresh read. String patterns use `*` as the wildcard. A regular expression retains its original `lastIndex`.

`prime(key, value, { tags?, onlyIfIdle?, source? })` returns whether the cache admitted the value. It respects lifetime, capacity and the instance predicate. Set `onlyIfIdle` to skip a key with a running read or mutation. When priming a derived key, supply the originating `CoalescerContext` as `source`. Invalidation of that context blocks admission even if it occurs inside a cache predicate. Expiry timers hold weak references to the cache and its entries.

`new LruCache<K, V>(capacity, onEvict?)` stores up to `capacity` entries. `get` refreshes recency and `peek` preserves it. `set` calls `onEvict(key, value)` after inserting a replacement for the oldest entry at capacity. It also supports `has`, `delete`, `clear`, `size`, `keys`, `values`, `entries` and iteration.

---

### createBatcher()

```ts
const users = coalescer.createBatcher<number, User>({
  batchFn: (ids) => db.usersByIds(ids), // same length and order as `ids`
});
const user = await users.load(42);
```

Shorthand for `new Batcher(options)`; see [Batcher](#batcher).

---

### Metrics & Prometheus

`originExecutions` counts executions started by this instance, once for a retry sequence. `originErrors` counts failures of those executions. In `getLocalCoalescer().getMetrics()`, the execution is a call into Redis coordination. Both the owner and a waiting peer can record one execution each for a single upstream call. A Redis reuse hit can also count as a local execution. A remote failure can increment both local error counters. The Prometheus samples have the same scope. To count actual attempts, instrument the database query or RPC inside the elected callback, including its retries.

```ts
coalescer.getMetrics();          // CoalescerMetrics object
coalescer.toPrometheusMetrics(); // text exposition format
```

`new MetricsCollector()` provides standalone counters. Its `incRequest()`, `incCoalesced()`, `incCacheHit()`, `incSwrHit()`, `incSwrRevalidation()`, `incRetry()`, `incCircuitBreakerRejection()`, `incQueued()`, `incQueueRejection()`, `incOriginExecution()` and `incOriginError()` methods increment individual counts. Pass current in-flight, queued and cached counts to `getMetrics()` or `toPrometheus()` in that order. All three gauges default to zero.

`CoalescerMetrics` includes `totalRequests`, `coalescedHits`, `cacheHits`, `swrHits`, `swrRevalidations`, `retriedAttempts`, `circuitBreakerRejections`, `queuedRequests`, `queueRejections`, `originExecutions`, `originErrors`, `activeInflight`, `currentQueueSize`, `activeCacheEntries`, `efficiencyPercentage` (`(coalescedHits + cacheHits + swrHits) / totalRequests`, as a percentage; callers that shared a queued execution are not counted as hits, and a stale hit counts although it starts a refresh).

---

## Web Middlewares

Both factories accept `MiddlewareOptions` or an existing `Coalescer` followed by optional middleware settings. The returned `ExpressCoalesceMiddleware` or `WebCoalesceMiddleware` has a read-only `.coalescer` property. New instances default to 500 cache entries and accept `CoalescerOptions`. Supplied instances retain their own settings. A cache predicate receives the internal capture record (status, headers and body, or a passthrough marker). Middleware runs each handler once. Apply retries to its downstream calls.

The default key includes identity headers, range and conditional headers, and the routing headers `Host`, `:authority`, `Forwarded`, `X-Forwarded-Host`, `X-Forwarded-Proto`, `X-Forwarded-Port`, `X-Forwarded-Prefix`, `X-Original-URL` and `X-Rewrite-URL`. The `"all"` mode skips connection, tracing and proxy noise, including `baggage`, `X-Forwarded-For`, `X-Real-IP`, `X-Client-IP`, `True-Client-IP` and `CF-Connecting-IP`. Use `includeHeaders` or `identity` for any of these that affect the response. Express auto tracking also observes explicit reads of tracing and client-IP headers. Response `Vary` still applies.

Express auto tracking records reads of `rawHeaders` and `headersDistinct`. Express `"all"` mode also distinguishes repeated header lines from a single comma-joined value after excluding noise. Keep the request and its identity stable until the handler completes. Both middleware implementations recheck headers, URL, method and explicit identity before dispatch and replay. Express also rechecks attached state with built-in keying. A detected change sends the request to its own handler. Use a deterministic, side-effect-free `identity` function because it can run more than once.

| Option | Default | Description |
|--------|---------|-------------|
| `methods` | `["GET", "HEAD"]` | Web normalizes DELETE, GET, HEAD, OPTIONS, POST and PUT. Other methods must match the configured spelling. Express compares uppercased methods. |
| `keyGenerator` | — | `(req) => string`. Replaces built-in keying and defaults to listed mode. Separate credentials and tenants yourself. Explicit `headerMode`, `identity` and response `Vary` still apply. |
| `identity` | — | `(req) => unknown`. Extra caller identity added to the key (tenant, session user, ...). |
| `ignoreIdentityHeaders` | `false` | Share across callers even when credentials differ. Only for fully public responses. |
| `headerMode` | `"auto"` (Express), `"all"` (Web) | Express `"auto"` tracks header reads. Web treats it as `"all"`. `"listed"` uses the base key and learned variants. |
| `includeHeaders` | `[]` | Headers that are always part of the key. |
| `ignoreHeaders` | `[]` | Headers that never change the response. |
| `ignoreRequestProps` | `[]` | Express only. Request properties that never affect the result. |
| `stripQueryParams` | `["_t", "_", "nocache"]` | Query parameters dropped from the key. |
| `maxBodyBytes` | `1 MiB` | Largest response body that is captured and shared. |
| `maxCachedBodyBytes` | `256 KiB` | Largest response body kept for the TTL. |
| `handlerTimeoutMs` | `30000` | Release followers to run their handlers. A foreground Web leader keeps its stream, including buffered chunks and a pending read. Timed-out background bodies are cancelled. |

### createExpressMiddleware()
```ts
import { createExpressMiddleware } from "coalesce-async";

app.use(createExpressMiddleware({
  ttl: 2000,
  swr: 5000,
}));
```

Works with Express 4 and Connect-style servers, over HTTP/1.1 and the HTTP/2 compatibility API. The first request of a group is answered by your handler as usual; the others receive a copy of its status, headers and body. Mount body parsers before it if requests carry bodies. Only Express inspects attached request state, `res.locals` and available TLS client identity. Surface external state such as a `WeakMap` or async context through `identity`. Calling `flushHeaders()`, streaming SSE or declaring an oversized body releases followers early.

With Express SWR, the request starting a refresh runs the live handler on its own response and receives fresh data. Concurrent followers can receive stale copies. With Web middleware the triggering request can also receive stale data immediately.

### createWebMiddleware()
```ts
import { createWebMiddleware } from "coalesce-async";

const coalesce = createWebMiddleware({ ttl: 2000 });

// Any fetch-style server (Bun, Deno, Workers, Node adapters):
async function handler(req: Request): Promise<Response> {
  return new Response(JSON.stringify(await loadData(new URL(req.url))));
}

export default {
  fetch: (req: Request) => coalesce(req, () => handler(req)),
};
```

The second argument must return the `Response` (`() => Promise<Response>`). In frameworks whose `next()` resolves to nothing (Hono, for example), adapt it so that it does, e.g. `() => next().then(() => c.res)`, and return what the middleware gives back.

---

## Canonical Key Utilities

### canonicalHttpKey()
```ts
canonicalHttpKey(method, url, body?, headers?, options?);
// "GET:/items?a=1&b=2"  or  "POST:/items h:<hash> b:<hash>"
```
The standalone helper uppercases every method. For case-sensitive extension methods, include the exact method in a custom key. The default Web middleware key already does this.

Set `includeHeaders` in `CanonicalHttpKeyOptions` to select the headers to hash. The default ignores every header, including `Authorization` and `Cookie`. For server-side sharing include all relevant identity, routing, variant and tenant headers. A supplied body (including an empty string) is hashed for methods other than GET and HEAD. URL handling follows `normalizeUrlQuery`.

### normalizeUrlQuery()
```ts
normalizeUrlQuery("/items?b=2&a=1&_t=123"); // "/items?a=1&b=2"
normalizeUrlQuery(url, []);                 // strip nothing
```
Sorts by decoded name while retaining order within bracket groups (`a`, `a[]`, `a[b]`). Drops empty query segments and the names `_t`, `_` and `nocache` by default. Pass `stripQueryParams` to replace the list. For absolute HTTP(S) URLs it lowercases the scheme and host and supplies `/` for an empty path. It preserves credentials, path case, dot segments, repeated slashes, parameter encodings and fragments. Literal whitespace is percent-encoded.

Other exports include `strongHash(text)` (SHA-256 hex), `stableStringify(value)` (deterministic, key-order independent serialisation), `compositeKey(...parts)`, `httpKey()`, `grpcKey()`, `identityOf(object)`, and the header lists `IDENTITY_HEADERS`, `VARIANT_HEADERS`, `ROUTING_HEADERS`. The deprecated `simpleHash` remains for compatibility. Its 32-bit hash can collide easily. Keep it out of cache keys.

Use explicit, immutable values for shared keys, for example `compositeKey("row", tenantId, permissionScope, rowId, revision)`. The caller must supply every dimension of access and freshness. Reusing an object after its private state changes can still reuse its key. Neither inherited state nor external authorization context is reliably discoverable.

`compositeKey` now includes own fields alongside `toJSON()` output. Hidden fields, explicit undefined values, sparse holes and negative zero can change older hashes. `compositeKey`, `grpcKey` and `graphqlKey` namespace local identities such as private instances, functions and unregistered symbols per loaded module. These parts can reduce sharing and need Web Crypto to initialize the namespace. Ordinary records of strings and integers remain portable. The legacy `stableStringify` honors custom JSON output, and `identityOf` is local. Avoid both as a substitute for explicit shared scope. During an upgrade, move affected keys to a fresh prefix and retire older workers before relying on the new comparison.

### Large typed arrays

JavaScript lists every indexed element when looking for extra named properties. To bound that work, automatic request keys inspect those fields on typed arrays up to 65,536 elements. Above that limit the same object can acquire different metadata between calls. Each call therefore gets its own identity, including for nested arrays and Node buffers. This applies to `compositeKey`, `grpcKey`, `graphqlKey`, default batches and automatic wrapper keys. An unchanged oversized view also loses sharing and cache hits. Creating many one-use keys can consume cache capacity and Redis storage until expiry. Prefer explicit keys for this workload.

For a lookup determined only by tenant, access scope and the visible bytes, make those inputs explicit. Include the element type or other metadata too if the origin uses it.

```ts
const bytes = new DataView(input.buffer, input.byteOffset, input.byteLength);
const key = compositeKey("lookup", tenantId, accessScope, bytes);
```

This range excludes bytes outside a slice. Keep inputs stable until the call settles. Automatic wrappers can recheck bytes before dispatch and retries, but cannot inspect every property of an oversized view. Custom key functions must stay deterministic across those checks. Avoid returning a fresh per-call key from a custom serializer. The legacy `stableStringify` format for large views still omits extra named fields.

---

## Protocol Wrappers

### coalescedFetch()
```ts
import { coalescedFetch } from "coalesce-async";

const fetch = coalescedFetch({ ttl: 1000 });
const [a, b] = await Promise.all([fetch(url), fetch(url)]); // one network request
```

`coalescedFetch(options?, baseFetch = globalThis.fetch)`. The returned function and the optional `keyFn` accept a URL string, a `Request` or a `URL`, followed by an optional `RequestInit`. Node 24 consumers with matching Node types can use these declarations without enabling TypeScript's DOM library. Each caller gets its own `Response` copy. `FetchWrapperOptions` extends `CoalescerOptions` with the settings below.

| Option | Default | Description |
|--------|---------|-------------|
| `methods` | `["GET", "HEAD"]` | Methods to coalesce. Requests with a non-string body are never coalesced. |
| `ignoreHeaders` | tracing headers | Extra request headers to leave out of the key. |
| `includeHeaders` | `[]` | Headers to keep in the key even if they are tracing headers. |
| `maxCachedBodyBytes` | `5 MiB` | Largest response body kept for the TTL. |
| `keyFn` | — | `(input, init) => string`. Replaces the built-in key entirely. |

`Set-Cookie`, `Cache-Control: private` or `no-store`, `Vary: *` and a `Vary` field omitted from the default key cause each follower to fetch separately. These responses stay out of the cache. When a successful refresh declares one of these restrictions, the wrapper drops the old stale entry. Only headers visible to the runtime can be checked. The default key includes `baggage`. Requests with cache mode `reload`, `no-cache` or `no-store`, or a request directive of `no-cache` or `no-store`, bypass the wrapper.

The cache admits eligible 2xx and 3xx responses at headers so callers can stream. It checks `no-cache`, `Pragma`, expiry and nonpositive cache lifetimes, taking `s-maxage` precedence over `max-age`. A failed or oversized body loses its entry. A background refresh must finish within the body limit before replacing a stale entry. Each caller can abort its copy. Use `fetch.coalescer` for introspection and invalidation.

### coalescedGrpc() & dedupeGrpcCall()
```ts
import { coalescedGrpc } from "coalesce-async";

const client = coalescedGrpc("shop.ProductService", promiseClient, {
  methods: ["getProduct", "listProducts"], // reads only
});
```

Use a promise-returning unary client. Pass a `methods` allowlist of safe reads. Omitting it can coalesce writes and skips names starting with `make`. Exclusions, lifecycle methods, streaming flags, callbacks, `onHeader`, `onTrailer` and `timeoutMs` always bypass sharing. `GrpcWrapperOptions.keyFn(service, method, request)` customizes the base key. The wrapper adds metadata and call options in argument order and excludes a trailing caller signal. A frozen custom options object whose signal cannot be replaced passes through. Unary request keys retain property visibility on array and binary-view metadata and the presence of explicitly undefined option fields. Instances of the same class carrying only a caller signal can still share.

`dedupeGrpcCall(coalescer, service, method, request, fn, options?)` accepts `DedupeGrpcCallOptions<T>`. Supply `metadata` and `callOptions` for keying and `signal` for cancellation. Credentials captured only by `fn` cannot isolate callers.

```ts
await dedupeGrpcCall(coal, "shop.Products", "Get", request,
  groupSignal => promiseClient.get(request, metadata, { signal: groupSignal }),
  { metadata, signal: callerSignal });
```

An incoming gRPC deadline or disconnect reaches the coalescer only if the application forwards it. For grpc-js, bridge each server call's `cancelled` event to its own `AbortController` and pass that signal as `callerSignal` above or as the distributed read's `signal`. Forward the **group** signal to the shared operation. A callback-style outgoing RPC needs an adapter that calls its handle's `cancel()`. See the [cancellation recipe](RECIPES.md#grpc-microservice-client).

### coalescedGraphQL() & graphqlKey()
```ts
import { coalescedGraphQL } from "coalesce-async";

const client = coalescedGraphQL(rawClient); // rawClient.query({ query, variables, ... })
```

`coalescedGraphQL(client, opts?)` accepts `GraphQLWrapperOptions` with coalescer settings and an optional `keyFn(text, variables, operationName)`. Text is the supplied string or a stable representation prefixed with `ast:`. `graphqlKey(query, variables?, operationName?)` computes the default base key from a string or a parsed `GraphQLDocumentNodeLike`, ignoring AST locations. The default key reads inherited executable fields on parsed nodes and honors own properties that shadow them. An empty plain variables object and omitted variables have the same key. A supplied variable with value `undefined` has its own key. The wrapper includes the presence of extra request fields such as context and headers, and isolates custom request instances. Use `GraphQLClientLike` for the client and `GraphQLRequest` for the argument to its `query` method.

Mutations, subscriptions, unknown document shapes, batches, `network-only` and `no-cache` requests pass through. Results containing a nonempty `errors` array stay out of the cache. Fetch, GraphQL and gRPC wrappers default to 500 cache entries. GraphQL and gRPC callers share result references, so treat them as immutable. Keep inputs stable until a call settles. The wrappers recheck identity before dispatch and retries, and reject a changed key. Custom key functions must be deterministic. See [large typed arrays](#large-typed-arrays) for the per-call isolation rule and explicit key alternative.

---

## Distributed & Resiliency

### RedisDistributedCoalescer
```ts
import { RedisDistributedCoalescer } from "coalesce-async";

const coal = new RedisDistributedCoalescer({
  redis,            // commands
  subscriberRedis,  // Pub/Sub needs its own connection
});
const report = await coal.dedupe("report:42", buildReport);
```

The elected pod executes the function under a lease. Local callers can receive the original value. Remote callers receive its JSON round trip, or an error when it cannot be encoded. Remote errors carry a name and message. Subclass identity, custom fields, status and stack do not travel. Use operations that tolerate repeated execution if a lease expires.

For gRPC, only callers on the owner can inspect the original error's status code and trailing metadata. A Redis peer gets a reconstructed `Error`. Classify retryable statuses at the owner. If peers need a domain outcome, return a deliberately scoped JSON value and set an appropriate `shouldCache` policy. Keep raw trailers out of shared results.

`RedisDistributedCoalescerOptions` combines local coalescer settings with the options below. Retries and the circuit breaker apply to the elected origin function. Coordination failures do not trigger origin retries. Local TTL/SWR and cluster-wide result reuse are separate. The origin pod sends `cacheable: false` when its cache rules veto a result. Upgrade all consumers before relying on that marker to prevent later reuse. A waiting pod’s additional cache rules apply to its own cache.

Keys and prefixes must be well-formed UTF-16. The constructor throws a `TypeError` for an invalid prefix and `dedupe()` rejects an invalid key before sending it to Redis. This prevents distinct unpaired surrogates from being encoded as the same replacement character.

New Redis arrival counters start at a randomized offset before the first increment. Existing counters keep their values. This reduces the chance that a recreated counter repeats a recent sequence after key loss. It cannot guarantee freshness across arbitrary Redis state loss, especially while older clients can recreate counters from zero. Avoid evicting live coordination keys.

The wait budget covers Redis election, subscription, polling and checks before dispatch. A late successful lock reply triggers best-effort cleanup. If the reply is lost the lock may remain until expiry. Before starting the origin, the worker reads the lock token and checks elapsed time since it issued `SET NX`. A missing or expired grant sends it back to election within the same budget. The worker schedules renewal from the start of the grant or extension command. When the first third of the lease has elapsed before dispatch, the worker conditionally extends the same token with a single-key script. If the script is unavailable, ownership changed or the extension reply itself consumed a renewal interval, it gives up that grant and competes again within the wait budget. Allow enough lease time for grant, verification and renewal round trips.

Without scripting, cleanup discards a token read that took a third of the configured lease or crossed the worker’s conservative expiry. A fallback renewal also checks that expiry before writing. These checks reduce stale writes. A successor can still take over after a check and before Redis receives a separate delete, extension or overwrite. Use working single-key `EVAL` for conditional renewal and release. Configure matching lease settings across workers.

A token check cannot fence the work that follows it. Expiry, failover or loss of Redis state can allow concurrent origins. Keep operations safe to repeat. Set client command and reconnect timeouts for outages. Short budgets can fail waiting callers during failover, and longer budgets cannot guarantee recovery. The library cannot cancel commands already sent. Client timeouts also bound pending cleanup at shutdown. Set a separate deadline for local queueing and actual upstream work.

| Option | Default | Description |
|--------|---------|-------------|
| `redis` | required | Client with `get`, `set` (NX/XX, PX), `publish`; optionally `eval`, `del`, `pexpire`, `incr`, `duplicate`. |
| `subscriberRedis` | `redis.duplicate()` | Connection used for subscriptions. |
| `prefix` | `"coalesce:"` | Prefix of every Redis key. |
| `lockTimeoutMs` | `10000` | Lock lease. Renewed while `fn` runs. |
| `maxLockHoldMs` | `30 × lockTimeoutMs` | Longest one execution may keep renewing. |
| `waitTimeoutMs` | `15000` | Budget per Redis election and remote wait, excluding elected origin work. |
| `resultTtlMs` | `2000` | How long an outcome stays readable for pods that missed the publish. |
| `pollIntervalMs` | `100` | How often a waiting pod re-checks. |
| `resultReuseMs` | `0` | Let callers arriving after an execution reuse its result for this long. |
| `clockSkewMs` | `0` | Clock margin used only when Redis arrival sequencing is unavailable or unreliable. |
| `allowNonRenewableLocks` | `false` | Accept a client that cannot renew the lock. |

`getLocalCoalescer()` returns the local layer. Call `await coal.close()` at shutdown to stop renewals, release subscriptions, abort active origins and clear the local cache. The coalescer closes only a subscriber it duplicated. Close connections you supplied separately. Provide a dedicated `subscriberRedis` if the command client lacks `duplicate()`.

**Cache scope after writes.** Calling `mutate`, `invalidate`, `invalidateTag` or `invalidatePattern` on that layer affects only that instance. Peers can still return their own cached values. With `resultReuseMs > 0`, even an evicted local entry can be repopulated from an earlier Redis success until the reuse window expires. The default of zero disables completed-result reuse while retaining in-flight sharing. For read-after-write behavior, have every reader use the [same committed revision in its key](RECIPES.md#database-query-dedup).

```mermaid
flowchart LR
    subgraph podA["Pod A"]
        a1["callers"] --> la["local coalescer"]
    end
    subgraph podB["Pod B"]
        b1["callers"] --> lb["local coalescer"]
    end
    la -- "lock won: runs fn" --> redis[("Redis<br/>lock, result, pub/sub")]
    lb -- "lock held: waits" --> redis
    redis -- "result" --> lb
```

The message sequence is drawn in
[ARCHITECTURE.md](ARCHITECTURE.md#8-ten-pods-one-redis).

#### Redis configuration examples

Every pod (process) needs two connections: one for commands, one for
Pub/Sub. A connection that has subscribed cannot run ordinary commands, so
the two cannot be the same connection. All pods that should share work must
use the same `prefix`.

The combined `RedisClientLike` interface fits ioredis. Separate adapters can implement `RedisCommandClient` and `RedisSubscriberClient` independently. Use the same renewal policy for every process sharing a prefix. If you explicitly allow nonrenewable locks, keep the lease longer than the slowest operation. Clients that cannot release a lock use up to eight fallback slots and cannot protect work beyond the lease. Only adapters that multiplex commands and subscriptions internally can omit both `subscriberRedis` and `duplicate()`.

**ioredis**

```ts
import { Redis } from "ioredis";
import { RedisDistributedCoalescer } from "coalesce-async";

const redis = new Redis(process.env.REDIS_URL ?? "redis://127.0.0.1:6379", {
  maxRetriesPerRequest: 3, // fail a command after 3 retries instead of queueing forever
  enableReadyCheck: true,
});
const subscriberRedis = redis.duplicate(); // second connection, for Pub/Sub only

export const coalescer = new RedisDistributedCoalescer({
  redis,
  subscriberRedis,           // optional with ioredis: redis.duplicate() is used when omitted
  prefix: "myapp:coalesce:", // same on every pod; keeps these keys apart from your other data
  lockTimeoutMs: 10_000,     // lock lease; renewed automatically while the work runs
  waitTimeoutMs: 15_000,     // Redis election and remote wait budget
  resultTtlMs: 2_000,        // how long a finished result stays readable for late subscribers
  // clockSkewMs: 50,        // fallback margin when arrival sequencing is unavailable
});

const report = await coalescer.dedupe("report:today", () => buildReport());

// During application shutdown
await coalescer.close();
await Promise.all([subscriberRedis.quit(), redis.quit()]);
```

**node-redis (`redis` package)**

This adapter translates command options, `pExpire` and channel callbacks.

```ts
import { EventEmitter } from "node:events";
import { createClient } from "redis";
import { RedisDistributedCoalescer, type RedisCommandClient, type RedisSubscriberClient } from "coalesce-async";

const makeClient = (url: string) => createClient({ url });
type Client = ReturnType<typeof makeClient>;

export function fromNodeRedis(client: Client, subscriber: Client) {
  const events = new EventEmitter();
  const redis: RedisCommandClient = {
    get: key => client.get(key),
    set: (key, value, mode, duration, flag) =>
      client.set(key, value, { expiration: { type: mode, value: duration }, condition: flag }),
    publish: (channel, message) => client.publish(channel, message),
    eval: (script, numKeys, ...args) =>
      client.eval(script, { keys: args.slice(0, numKeys), arguments: args.slice(numKeys) }),
    del: key => client.del(key),
    pexpire: (key, ms) => client.pExpire(key, ms),
    incr: key => client.incr(key),
  };
  const subscriberRedis: RedisSubscriberClient = {
    subscribe: channel =>
      subscriber.subscribe(channel, (message, from) => events.emit("message", from, message)),
    unsubscribe: channel => subscriber.unsubscribe(channel),
    on(event, listener) {
      events.on(event, listener);
      return this;
    },
    removeListener(event, listener) {
      events.removeListener(event, listener);
      return this;
    },
  };
  return { redis, subscriberRedis };
}

const client = makeClient(process.env.REDIS_URL ?? "redis://127.0.0.1:6379");
const subscriber = client.duplicate();
await Promise.all([client.connect(), subscriber.connect()]);

export const coalescer = new RedisDistributedCoalescer({
  ...fromNodeRedis(client, subscriber),
  prefix: "myapp:coalesce:",
});

// During application shutdown
await coalescer.close();
await Promise.all([subscriber.close(), client.close()]);
```

Local checks with Redis 7, ioredis 6.2 and node-redis 6.4 each produced one execution for 150 concurrent calls across three coalescers.

**On the Redis server** nothing special is required: the coalescer uses
`SET ... NX PX`, `GET`, `PUBLISH` / `SUBSCRIBE`, `EVAL`, `INCR`, `PEXPIRE` and
`DEL`, all on short-lived keys under your `prefix`. Things worth checking:

| Setting | Why it matters |
|---|---|
| `maxmemory-policy` | Lock and result keys carry a TTL. With `volatile-*` or `allkeys-*` eviction and a full instance, Redis may evict a lock early and the work runs twice. Use an instance with headroom, or `noeviction`. |
| ACL / managed-Redis restrictions | Prefer `EVAL` for ownership checks, release, renewal and arrival counting. Fallbacks are `DEL` or short-lived `SET XX` for release, `PEXPIRE` or `SET XX` for renewal, and `INCR` plus `PEXPIRE` for sequencing. Separate checks and writes can race lease expiry. A client unable to renew requires `allowNonRenewableLocks: true`. |
| Redis Cluster | Keep coordination keys for a result in the same slot with a common hash tag when using atomic result reuse. The local suite exercises standalone Redis. |
| Persistence (RDB / AOF) | Coordination keys expire. Arrival counters persist for at least ten minutes of inactivity. |
| Pod clocks | Prefer Redis arrival sequences. Without them, completion must be later than the call time plus `clockSkewMs`. |

### CircuitBreaker
```ts
new Coalescer({
  circuitBreaker: { failureThreshold: 5, resetTimeoutMs: 30_000, halfOpenSuccessThreshold: 2 },
});
```

The `CircuitState` values are `CLOSED`, `OPEN` and `HALF_OPEN`. After `failureThreshold` consecutive failures the circuit opens and calls fail at once with `CircuitBreakerOpenError` (or get their `fallback`). After `resetTimeoutMs` it half-opens and lets one trial through at a time; `halfOpenSuccessThreshold` successes close it, one failure reopens it. `onStateChange(state, previous)` reports transitions.

For standalone use, `breaker.check()` tests whether the open interval has elapsed and can transition to half-open. Only `const trial = breaker.acquire()` reserves a trial. Follow it with exactly one of `recordSuccess(trial)`, `recordFailure(trial)` or `release(trial)`. Use `getState()` to inspect the breaker and `reset()` to close it and clear counts.

### executeWithRetry()
```ts
import { executeWithRetry } from "coalesce-async";

await executeWithRetry(() => callApi(), { attempts: 3, backoffMs: 100 }, signal);
```

`RetryOptions`: `attempts` (total tries, default 1), `backoffMs` (default 100, doubled each time), `maxBackoffMs` (default 5000), `jitter` (default true), `retryIf(error)`, `onRetry(attempt, error, delayMs)`. The same options are accepted as `retry` by `Coalescer` and `dedupe()`.

### Batcher
```ts
import { Batcher } from "coalesce-async";

const users = new Batcher<number, User>({
  batchFn: async (ids) => {
    const rows = await db.usersByIds(ids);
    return ids.map((id) => rows.find((r) => r.id === id) ?? new Error(`no user ${id}`));
  },
  maxBatchSize: 100, // default
  delayMs: 0,        // default: collect within the current tick
});
await users.load(42);
await users.loadMany([1, 2, 3]);
```

Configure a batch with `BatcherOptions`. The batcher collects `load()` calls and passes distinct keys to `batchFn` up to `maxBatchSize`. Return one entry per key in order. An `Error` entry rejects that key's callers. The batcher checks each serialized key again at dispatch. Keep keys stable and serializers deterministic. If a key changes, that caller rejects and unchanged duplicates can still run.

**Compatibility.** The default now uses request serialization. It compares own fields alongside `toJSON()` output, including hidden or explicitly undefined fields. It distinguishes sparse holes from undefined entries and negative zero from zero. Separate function instances can reduce batching. Public `stableStringify` retains the legacy comparison. `compositeKey` now uses the stricter comparison described above. Use `keySerializer: key => stableStringify(key)` for the previous comparison only when it preserves every lookup dimension. For scoped data prefer an explicit key such as `keySerializer: key => compositeKey(key.tenant, key.id)`.

### TracedCoalescer
```ts
import { TracedCoalescer } from "coalesce-async";

const traced = new TracedCoalescer(coalescer, { tracer }); // any OpenTelemetry-style tracer
await traced.dedupe("user:42", loadUser);
```

Supply a `TracerLike` in `TracingOptions`. Its `startSpan` method returns a `SpanLike` for each `dedupe()` call. The name and the first three attributes describe the state when the call was made: `coalesce.waiter` if a flight for the key was already in progress, otherwise `coalesce.flight`; `coalesce.key`, `coalesce.is_piggybacking`, `coalesce.is_cache_hit`. They are an estimate: a caller held back by a mutation or an invalidated flight may end up in the other role. Two attributes are exact, set when the call ends: `coalesce.is_origin_executor` (present on the span of the caller whose function actually ran) and `coalesce.is_shared_result` (true when the caller was handed a result produced for someone else, from a flight it joined or from the cache). Local rejections and caller fallbacks are excluded from shared results. `spanNamePrefix` changes span names only. Attributes keep the `coalesce.` prefix. `traced.getCoalescer()` returns the underlying instance.

---

## Known Limits and How to Handle Them

Five things the library cannot do for you. Each entry gives the symptom, the
reason, and the fix.

### 1. `structuredClone(req.headers)` throws inside a handler

**Symptom.** With the Express middleware in its default `headerMode: "auto"`,
`structuredClone(req.headers)` (or sending `req.headers` to a worker) throws
`DataCloneError` while the handler runs. It works without the middleware.

**Why.** To know which headers shaped a response, the middleware replaces
`req.headers` with a `Proxy` while the handler runs. JavaScript cannot clone a
Proxy. Dropping the Proxy would stop the middleware seeing checks such as
`"x-debug" in req.headers` or `Object.keys(req.headers)`, and requests that
differ in those headers could then share a response.

**Fix.** Clone a plain copy, which also records the read correctly:

```ts
const copy = structuredClone({ ...req.headers });
```

Or switch tracking off and key on every header instead:

```ts
app.use(createExpressMiddleware({ headerMode: "all" }));
```

### 2. A class that hides its state is compared by its visible fields

**Symptom.** Two instances that differ only in hidden state are treated as
the same value, so two callers can share one response.

**Why.** Keys use observable data. The library checks constructor source for
common native and transpiled private fields. When detected, each instance gets
a distinct identity. This heuristic can miss hidden state and cannot detect a
change inside the same private field. For example, two instances can have
different tokens stored in an external map.

```ts
const tokens = new WeakMap<Session, string>();
class Session {
  region = "eu";                       // visible: part of the key
  constructor(token: string) { tokens.set(this, token); } // invisible
}
```

**Fix.** Tell the library what identifies the value. Any one of these:

```ts
// a) give the class a toJSON(): its result is what gets keyed
class Session {
  toJSON() { return { region: this.region, token: tokens.get(this) }; }
}

// b) Express / Web middleware: name the caller yourself
app.use(createExpressMiddleware({ identity: (req) => req.session.userId }));

// c) direct use: build the key from the real identity
coalescer.dedupe(`report:${userId}`, loadReport);
```

The same applies to state kept outside the request altogether (a `WeakMap`
keyed by `req`, properties on `res` other than `res.locals`): use `identity`.

### 3. Re-entrant call after an `await`, on a runtime without async context

**Symptom.** A nested call on the same key never settles:

```ts
await coalescer.mutate("user:1", async () => {
  await db.update(...);
  return coalescer.dedupe("user:1", loadUser); // waits for its own mutation
});
```

The library detects `AsyncLocalStorage` through `process.getBuiltinModule("node:async_hooks")` or uses `AsyncContext.Variable`. Without either mechanism or a supplied `asyncContext`, it can only recognize plain nested calls made before the first `await`.

**Fix.** Use the handle your function receives; it works on every runtime:

```ts
await coalescer.mutate("user:1", async (tx) => {
  await db.update(...);
  return tx.dedupe("user:1", loadUser);
});

await coalescer.dedupe("user:1", async (signal, ctx) => {
  await ctx.mutate("user:1", fixUp);
  return loadUser();
});
```

Or supply call-chain storage once, and leave the code as it is:

```ts
const coalescer = new Coalescer({ asyncContext: myStorage }); // { run(store, fn), getStore() }
```

### 4. Nested calls can starve when the overflow queue is in use

**Symptom.** With `maxInflight` reached and `overflow: "queue"`, a function
that calls `dedupe()` on another key is rejected with
`queue timeout (...) exceeded`:

```ts
const coalescer = new Coalescer({ maxInflight: 1, overflow: "queue" });
await coalescer.dedupe("A", async () => {
  return coalescer.dedupe("B", loadB); // queued behind A, which is waiting for it
});
```

The same happens when two keys call each other in a circle while one of them
is queued.

**Why.** The nested call needs a slot, and every slot is held by an execution
that is waiting for it. Wait cycles between running executions are recognised
and broken, but a caller sitting in the queue has no execution yet, so there
is nothing to follow. `queueTimeoutMs` (default 10 s) turns this into an error
instead of a hang.

**Fix.** Keep nested work out of the limit, by any of:

```ts
// a) size the limit for the nesting: slots > (concurrent outer calls x nesting depth)
new Coalescer({ maxInflight: 100, overflow: "queue", queueTimeoutMs: 5_000 });

// b) use a separate Coalescer for the inner resource
const inner = new Coalescer();
await outer.dedupe("A", async () => inner.dedupe("B", loadB));

// c) fetch the dependency first, outside the limited function
const b = await coalescer.dedupe("B", loadB);
await coalescer.dedupe("A", () => buildA(b));
```

### 5. A mutation does not wait for streams that are already running

**Symptom.** A subscriber that was already reading a `dedupeStream()` when
`mutate(key)` ran keeps receiving the stream that started before the write.

**Why.** `mutate()` waits for running reads because they are short. A stream
(an LLM response, SSE) can last minutes, and holding every write behind it
would be worse. An outside caller opening a stream during the mutation
waits for it to finish. Inside the mutation, `tx.dedupeStream(key, ...)`
starts an isolated stream. After a mutation or `invalidate(key)`, new
callers get a new stream.

**Fix.** If existing subscribers must not outlive a write, end their stream
yourself by aborting the signal you gave them, then let them re-subscribe:

```ts
const live = new AbortController();
const stream = coalescer.dedupeStream("feed", openFeed, { signal: live.signal });

await coalescer.mutate("feed", async () => {
  await writeFeed();
});
live.abort(); // subscribers on this signal stop; the next dedupeStream("feed") is fresh
```
