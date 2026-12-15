# coalesce-async · Explainer transcript

[Watch the explainer (MP4)](coalesce-async-explainer.mp4) · [API reference](../docs/API.md)

The timestamps mark the start of each scene. The paragraphs reproduce the captions. The notes describe the diagrams and give the exact API names.

## Shared reads

### 00:00 · coalesce-async

Three views ask for the same stock count. Watch them share one lookup and each get the answer.

> **Diagram and API**
>
> The cart, list and detail page start three overlapping requests. The three paths converge on a single lookup and fan back out with its answer.

### 00:10 · Start one lookup

Create one Coalescer for the callers that can share results. On a cache miss, the first call runs the supplied function. Other calls with the same key can join while it runs.

> **Diagram and API**
>
> Create one `Coalescer` for the sharing scope. `dedupe(key, fn, options)` calls `fn` with a group signal and a `CoalescerContext`. A later call after completion normally starts over.

### 00:22 · Which callers can share?

Now change the example. The detail view switches warehouses. Build the key from operation, warehouse and item. Two views want item 42 in warehouse A. They can share. Warehouse B needs its own lookup because its answer can differ.

> **Diagram and API**
>
> `compositeKey("stock", warehouse, item)` keeps warehouse A and B distinct. Only use the same key when the callers can accept the same result.

### 00:38 · One caller leaves

Cancel the cart with its own signal. The list still needs the result. When everyone leaves, the group signal aborts. Pass it to the lookup. If the read fails, each caller can choose a fallback. Fallback values stay out of the cache.

> **Diagram and API**
>
> Use `DedupeOptions.signal` for one caller and pass the group signal upstream. A per-call `fallback` can supply an alternative after a failure. Cancellation still requires the underlying work to cooperate.

### 00:55 · See what is running

Check a key with has. Read size to count registered keys. Entries lists each active key, its waiter count, and how long that execution has been running. If abandoned work ignores cancellation, it still occupies capacity until it settles.

> **Diagram and API**
>
> `has(key)` and `size` describe registered reads. `entries()` returns `key`, `waiters` and `elapsedMs` for each. `elapsedMs` measures the execution. Streams have a separate `hasStream(key)` check.

## Freshness

### 01:12 · How long is the count useful?

Caching is off by default. Here, the stock count stays fresh for one second. For five more seconds, a stale value can return while a refresh runs if capacity and the breaker allow. Without a successful refresh, this entry expires after six seconds.

> **Diagram and API**
>
> The example uses `ttl` of 1,000 ms and `swr` of 5,000 ms. `hasCached` checks the fresh window and `hasStale` checks the stale window. A successful refresh starts a new lifetime.

### 01:31 · Choose what to keep

Set a lifetime and a size limit. All applicable cache rules must allow storage. Prime returns whether it stored a supplied value. Only if idle skips busy keys. Check freshness separately from the number of stored entries.

> **Diagram and API**
>
> Set `maxEntries` to bound storage and use `cacheSize` for its current size. Both global and active callers’ `shouldCache` rules apply. `prime(key, value, options)` accepts `tags`, `onlyIfIdle` and a `source` context to guard against invalidated work.

### 01:46 · Which entry leaves next?

Imagine a cache with two slots. Insert A, then B. Reading A with get makes it recent. A peek would leave the order alone. Insert C. After insertion, the eviction callback receives B and its old value.

> **Diagram and API**
>
> `new LruCache(capacity, onEvict)` stores nothing at zero capacity. `set` writes an entry. `get` refreshes recency and `peek` preserves it. With two slots, reading A before adding C evicts B. After inserting C, the cache calls `onEvict` with B’s key and value.

### 02:01 · Inspect and clear a cache

Use has to distinguish a missing key from a stored undefined value. The default iterator yields entries. You can also walk keys or values. Delete removes one key. Clear empties the cache. Neither fires the eviction callback.

> **Diagram and API**
>
> `has` checks membership and `size` counts entries. `keys()`, `values()`, `entries()` and `[Symbol.iterator]()` walk from least to most recent. `delete` and `clear` remove entries without capacity eviction callbacks.

### 02:17 · Retire old answers

After a stock correction, invalidate one item, a tagged group, or a matching pattern. Existing callers can still finish. An invalidated read cannot refill the cache. Later callers wait for a fresh read instead of joining that old one.

> **Diagram and API**
>
> `invalidate(key)` retires one answer. `invalidate()` covers all keys on that instance. Use `tags` with `invalidateTag`, or a wildcard or regular expression with `invalidatePattern`.

### 02:34 · Sequence a write

A same-key mutation waits for tracked reads. Other writes take turns. New outside reads wait. The cached entry is cleared even if the write fails. A stream that was already running can continue through a write.

> **Diagram and API**
>
> `mutate(key, fn)` coordinates same-key writes with tracked reads on this instance. It does not turn the data store into a transaction. An existing stream may continue.

### 02:48 · A read inside a write

Inside a write, use the context passed to the callback, even after an await. A nested read of that same key can run directly. It may see an intermediate value. If the final value matters, start the read after the mutation finishes.

> **Diagram and API**
>
> `CoalescerContext` provides `dedupe`, `mutate` and `dedupeStream`. Its `background`, `revalidating` and `invalidated` flags distinguish background work, the refresh itself and work that cannot populate the cache. For call-chain tracking, `asyncContext` accepts an `AsyncContextLike` with `run` and `getStore`.

## Load control

### 03:05 · When every slot is busy

Suppose two reads are running and the limit is two. A matching caller can still join. A new key is rejected by default at capacity. Queue mode lets it wait. Bound the queue with maxQueueSize and queueTimeoutMs. Watch queueSize.

> **Diagram and API**
>
> `CoalescerOptions.maxInflight` defaults to unlimited. At a finite limit, `overflow` selects `reject` or `queue`. Queue mode defaults to `maxQueueSize` of 100 and `queueTimeoutMs` of 10,000. `queueSize` reports waiting callers.

### 03:21 · Retry a transient failure

Three attempts mean the first try plus at most two retries. The default is one try. Filter failures, cap the exponential delay and use jitter to spread retries. Observe the delay with onRetry. The caller starting the work supplies the retry policy.

> **Diagram and API**
>
> `executeWithRetry(fn, options, signal)` uses `attempts`, `retryIf`, `backoffMs`, `maxBackoffMs`, `jitter` and `onRetry`. The diagram turns off jitter to show 100 ms and 200 ms delays. Per-call `retry` fields override the global settings for the caller starting the work.

### 03:39 · Give a service time to recover

Repeated failures can open the circuit. New work then fails fast or uses a fallback. After cooldown, the half-open circuit offers one trial slot. With a positive timeout, an expired trial can be replaced. Enough successful trials close the circuit. A failed trial opens it again.

> **Diagram and API**
>
> Use `circuitBreaker` in the coalescer or use `CircuitBreaker` directly. `failureThreshold` counts consecutive failures. `resetTimeoutMs` controls cooldown and, when positive, trial expiry. `halfOpenSuccessThreshold` governs recovery. A rejected call can raise `CircuitBreakerOpenError`.

### 03:59 · Account for each trial

Check can enter the half-open state. Acquire reserves the trial. Return its token once, to recordSuccess, recordFailure, or release if unused. Inspect or reset the breaker, and observe transitions with onStateChange.

> **Diagram and API**
>
> `check()` can move OPEN to HALF_OPEN. `acquire()` returns `false` for ordinary admission or a token for a half-open trial. Pair it once with `recordSuccess`, `recordFailure` or `release`. Replaced tokens are ignored. `getState`, `reset` and `onStateChange` expose the lifecycle.

## Batches and streams

### 04:16 · Group different items

Coalescing shares one key. A batcher can also group different keys into one bulk read. Load one item or many. Requests for 42, 17 and 42 need two unique answers. Return one result per unique key, in order. An Error entry rejects the callers for that key.

> **Diagram and API**
>
> `createBatcher` creates a separate `Batcher`. `load` requests one key and `loadMany` requests an array. In the diagram the two requests for item 42 share one result, while 17 gets its own.

### 04:35 · Choose the batch boundary

The factory creates an independent batcher. By default, it collects until the next microtask or 100 unique keys. Keep keys stable. If one individual load rejects, loadMany rejects too. If the batch function throws or returns the wrong length, the whole batch fails.

> **Diagram and API**
>
> Configure `batchFn`, `maxBatchSize`, `delayMs` and `keySerializer`. Preserve the order of unique keys. A returned `Error` affects its key, and one rejected input rejects `loadMany`.

### 04:54 · Share a sequence of updates

A live stock feed delivers a sequence. Each consumer receives the stream from the start. A late arrival can join while every chunk is replayable. By default, the stream keeps up to 1,000 chunks. After replay overflow, later calls open a new source. Consume or cancel the stream you request.

> **Diagram and API**
>
> `dedupeStream` takes a source factory for an async iterable. `replayBuffer` limits shared history. `maxPendingChunks` limits each subscriber’s backlog. Both count chunks, regardless of byte size. Pass a subscriber `signal` when a reader may leave.

### 05:15 · Control the stream directly

With StreamFlight, subscribe creates an iterable. Each iterator registers its own reader. Start the source once. Check whether late readers can join, count subscribers, or cancel an empty stream. By default, each reader can queue 10,000 live chunks. A reader exceeding its limit fails independently.

> **Diagram and API**
>
> `StreamFlight` accepts a replay limit, a completion callback and an optional abandonment callback. `subscribe()` creates an iterable and `start()` runs the source with an upstream signal. Inspect `joinable` and `subscriberCount`. Use `cancelIfEmpty()` when no readers remain.

## Request keys

### 05:37 · Describe the same work

Composite keys combine the parts that determine the answer. Stable stringify provides an older comparison format. Its rules differ from the composite key serializer. Object identity belongs to one loaded copy of the module. Across processes, use stable data.

> **Diagram and API**
>
> `compositeKey` combines lookup dimensions. `stableStringify` is a separate serialization format. `identityOf` distinguishes object references within the loaded module instance.

### 05:55 · When a key needs a digest

Strong hash turns a string into a fixed-length SHA-256 digest. The older simple hash stays for compatibility. Avoid it for cache keys. A digest cannot recover a missing warehouse or item. Include those first.

> **Diagram and API**
>
> `strongHash` returns a hexadecimal SHA-256 digest. `simpleHash` is a deprecated 32-bit helper.

### 06:11 · When query order changes

The basic HTTP key keeps the URL. Normalization sorts parameter names and keeps repeated values in order. The canonical helper uses that order. By default, it strips underscore, underscore T, and nocache. If these parameters matter, set stripQueryParams to an empty list.

> **Diagram and API**
>
> `httpKey` keeps the URL as supplied. `normalizeUrlQuery` sorts parameter names. `canonicalHttpKey` uses normalized ordering and drops `_`, `_t` and `nocache` by default. Set `stripQueryParams` to `[]` to retain them.

### 06:31 · Pick the headers that matter

The standalone canonical helper includes no headers by default. These three named lists group caller, response variant and routing headers. Select the fields that affect your result. Middleware has its own defaults.

> **Diagram and API**
>
> `IDENTITY_HEADERS` covers caller context, `VARIANT_HEADERS` covers ranges and conditions, and `ROUTING_HEADERS` covers host and routing. `includeHeaders` selects key inputs for the standalone helper.

## Adapters

### 06:46 · Use a familiar fetch call

Wrap fetch for GET and HEAD by default. You can set methods, key rules and a body size limit for caching. Private, no-store or visible Set-Cookie responses bypass caching. Followers fetch separately. The same rules apply to Vary: * or a Vary field naming a header the wrapper ignores.

> **Diagram and API**
>
> `coalescedFetch` exposes `.coalescer`. The built-in key uses request details and header rules from `includeHeaders` and `ignoreHeaders`. You can override `methods` and `keyFn`. The default `maxCachedBodyBytes` is 5 MiB. If the wrapper sees `Set-Cookie`, `Cache-Control` with `private` or `no-store`, `Vary: *`, or `Vary` naming an ignored header, followers issue their own fetches and the wrapper skips caching the response.

### 07:06 · Share reads on the server

Use the Express middleware with Express or Connect. For the Web API, pass a Request and a callback that returns a promise for a Response. Both default to GET and HEAD. A request body can cause sharing to be skipped.

> **Diagram and API**
>
> `createExpressMiddleware` and `createWebMiddleware` expose `.coalescer`. `methods`, `keyGenerator`, `identity`, `headerMode`, `includeHeaders`, `ignoreHeaders`, `ignoreIdentityHeaders`, `ignoreRequestProps` and query rules affect selection or grouping. Only ignore inputs that cannot affect the answer.

### 07:21 · Share now, skip storage

Set the storage limit to 128 kibibytes, down from the default of 256. A two hundred kilobyte reply fits the one mebibyte sharing limit, but exceeds our smaller storage limit. Limit handler wait time separately. Private replies bypass replay.

> **Diagram and API**
>
> `maxBodyBytes` defaults to 1 MiB and `maxCachedBodyBytes` to 256 KiB. A 200 KB response fits the sharing limit and exceeds the example’s configured 128 KiB cache limit. `handlerTimeoutMs` bounds how long followers wait before running their own handler. Retry downstream reads inside the handler.

### 07:40 · Select unary gRPC reads

Wrap a promise client. Select unary reads and leave streaming methods out. The key uses service, method and payload. For single calls, include relevant metadata and call options. Callbacks and an explicit timeoutMs option bypass sharing. Forward deadlines and cancellation to the transport.

> **Diagram and API**
>
> `coalescedGrpc` wraps promise-based unary methods. Set `methods`, `exclude` and optionally `keyFn`. The wrapper bypasses recognized streams, callbacks and a non-null `timeoutMs` call option. `grpcKey` builds a key. `dedupeGrpcCall` shares an individual call and accepts `metadata` and `callOptions`. Bridge incoming deadlines and cancellation to each caller’s signal, then forward the group signal to the transport.

### 08:01 · Distinguish GraphQL operations

Wrap a GraphQL client to share eligible queries. The key helper uses the document, variables and operation name. Mutations, subscriptions and forced network reads pass through. A result with a nonempty errors list stays out of the cache.

> **Diagram and API**
>
> `coalescedGraphQL` wraps a query client. `graphqlKey` combines the document, variables and operation name. A custom `keyFn` can adjust key construction. Pass the request `signal` for per-caller cancellation.

## Across processes

### 08:18 · Coordinate separate processes

A local instance only sees its own callers. The Redis adapter coordinates reads across processes. Use the same prefix and stable key. One process takes a lease while peers wait for the outcome. Remote callers get a JSON snapshot. For errors, only the name and message carry over.

> **Diagram and API**
>
> `RedisDistributedCoalescer.dedupe` coordinates a read under a common `prefix`. Use a stable key and results that survive a JSON round trip. Remote errors retain only their name and message.

### 08:38 · A lease has a deadline

Choose the lease duration, renewal limit and how long a peer can wait. If a lease ends while work continues, another process may execute the same read. Set the maximum renewal period separately from the budget for election and remote waiting.

> **Diagram and API**
>
> `lockTimeoutMs` sets the lease and `maxLockHoldMs` limits renewals. `waitTimeoutMs` covers election and remote waiting. `allowNonRenewableLocks` opts into adapters that cannot renew. Expiry or failover can lead to repeated execution. Keep the operation safe to repeat.

### 08:54 · Who can reuse the answer?

While waiting, peers can poll for the result alongside publish and subscribe notifications. The result lifetime gives existing waiters time to recover an outcome if they missed the message. A separate reuse window lets later callers use a completed success. That window defaults to zero.

> **Diagram and API**
>
> `pollIntervalMs` controls checks alongside Pub/Sub. `resultTtlMs` retains outcomes for existing waiters. `resultReuseMs` permits reuse of a completed success by later callers and defaults to zero. `clockSkewMs` is a fallback margin when arrival ordering is unavailable.

### 09:13 · Manage the connection lifetime

Use a command connection and a separate subscriber, or a client that can duplicate the connection. Inspect the local instance through getLocalCoalescer. Await close when you finish. The adapter cleans up its own duplicate. Your application owns the clients it supplied.

> **Diagram and API**
>
> Supply `redis` and, when needed, `subscriberRedis`. `getLocalCoalescer()` returns the local instance. Await `close()` and manage the lifetime of your own clients.

### 09:31 · Whose cache did we clear?

The count changed in warehouse A. Clearing one local cache leaves peer caches untouched. A previously stored success can also return during the optional Redis reuse window. When fresh reads matter after a write, have every reader include the same committed revision in its key.

> **Diagram and API**
>
> Calling `getLocalCoalescer().invalidate(key)` on A leaves B’s cache unchanged. A revision in the key helps only once readers agree on the new revision.

## Observability

### 09:49 · Read the counters in context

In our example, three calls arrive, two join, and one local execution starts. getMetrics returns a snapshot. The Prometheus method returns text. Retries can make several upstream attempts inside one execution. Measure the origin separately.

> **Diagram and API**
>
> `getMetrics()` and `toPrometheusMetrics()` expose a coalescer’s counts and gauges. The example’s three requests, two joins and one execution illustrate the counters. A retry can add another attempt.

### 10:08 · Collect your own samples

The standalone collector has eleven increment methods for requests, reuse, retries, queues and outcomes. Pass current gauges in this order. Active reads, queued callers, then cached entries. Export text or take a snapshot. Reset clears the counters.

> **Diagram and API**
>
> `MetricsCollector` counts demand and reuse with `incRequest`, `incCoalesced`, `incCacheHit`, `incSwrHit` and `incSwrRevalidation`. Use `incRetry`, `incCircuitBreakerRejection`, `incQueued` and `incQueueRejection` for load control. Use `incOriginExecution` and `incOriginError` for execution outcomes. Pass the three gauges to `getMetrics` or `toPrometheus`. `reset` clears counters.

### 10:27 · Follow a call through a trace

Wrap an instance with a tracer to create a span for each call. The initial role is an estimate. Final attributes describe who executed the function and who shared a result. getCoalescer returns the original instance.

> **Diagram and API**
>
> `TracedCoalescer` takes a coalescer and tracing options with a `tracer` and optional `spanNamePrefix`. `dedupe` traces a caller and `getCoalescer` gives access to the wrapped instance.

### 10:42 · Watch the lifecycle

Use onCoalesce for joins and onSettle for completed work. Observer failures do not change the answer. Use onExpire for expiry and onRevalidate when a refresh starts. The TypeScript exports describe these options, adapter contracts and result shapes.

> **Diagram and API**
>
> `onCoalesce` observes joins, `onSettle` observes completion, `onExpire` reports expiry and `onRevalidate` signals a refresh. Keep these observers separate from application decisions.

## Field guide

### 11:00 · What should you share?

For overlapping reads with the same answer, share the work. For different items, batch them. For a sequence, share the stream. Start with the operation your callers need. Add caching and retries only when their tradeoffs fit.

> **Diagram and API**
>
> One shared answer calls for `dedupe`. Different keys can go through `createBatcher`. An ordered sequence fits `dedupeStream`.

## TypeScript contracts

The package also exports types for the following parts of the API.

- **Reads and caller context** — `CoalescerOptions`, `DedupeOptions`, `OverflowStrategy`, `CoalescerContext`, `AsyncContextLike`
- **HTTP key construction** — `CanonicalHttpKeyOptions`
- **Stream limits and cancellation** — `StreamMultiplexerOptions`
- **Server middleware** — `MiddlewareOptions`, `ExpressCoalesceMiddleware`, `WebCoalesceMiddleware`
- **Breaker and retry policies** — `CircuitBreakerOptions`, `CircuitState`, `RetryOptions`
- **Metrics and batching** — `CoalescerMetrics`, `BatcherOptions`
- **Redis connections and options** — `RedisDistributedCoalescerOptions`, `RedisClientLike`, `RedisCommandClient`, `RedisSubscriberClient`
- **Tracing** — `TracerLike`, `SpanLike`, `TracingOptions`
- **Fetch and gRPC** — `FetchWrapperOptions`, `GrpcWrapperOptions`, `DedupeGrpcCallOptions`
- **GraphQL clients and requests** — `GraphQLWrapperOptions`, `GraphQLRequest`, `GraphQLClientLike`, `GraphQLDocumentNodeLike`
