# coalesce-async library

## Overview

A `Coalescer` groups concurrent reads by string key within one instance.
It can also retain successful results, coordinate writes and share streams.
Protocol adapters decide which requests may share a key. The optional Redis
adapter coordinates reads across instances.

## Interface

The package exposes one ES module. Keep runtime exports and public types in
`index.ts` in sync with the API reference. `[../package.json:exports]`
`[index.ts:Coalescer]`

| Area | Public API | Source |
|---|---|---|
| Reads and writes | `Coalescer.dedupe(key, fn, options?)` returns a promise. The function receives a group signal and a `CoalescerContext`. `mutate(key, fn)` passes the context to a writer. | `[coalescer.ts:dedupe]` `[coalescer.ts:mutate]` |
| Configuration | `CoalescerOptions`, `DedupeOptions`, `OverflowStrategy` and `AsyncContextLike` control instance policy, individual calls and nested work. | `[index.ts:CoalescerOptions]` |
| Cache and inspection | `prime`, `invalidate`, `invalidateTag`, `invalidatePattern`, `has`, `hasCached`, `hasStale`, `hasStream`, `entries`, `size`, `cacheSize` and `queueSize`. The standalone `LruCache` supports both recency-changing `get` and read-only `peek`. | `[coalescer.ts:Coalescer]` `[lru.ts:LruCache]` |
| Streams | `dedupeStream` returns an `AsyncIterable`. `StreamFlight` supports `start`, `subscribe`, `joinable` and `subscriberCount`. `StreamMultiplexerOptions` controls replay, cancellation and queue limits. | `[coalescer.ts:dedupeStream]` `[stream-multiplexer.ts:StreamFlight]` |
| Keys | `httpKey`, `grpcKey`, `compositeKey`, `stableStringify`, `identityOf` and `strongHash`. Keep the deprecated `simpleHash` out of cache keys. | `[index.ts:httpKey]` `[key.ts:simpleHash]` |
| HTTP normalization | `normalizeUrlQuery`, `canonicalHttpKey`, `CanonicalHttpKeyOptions`, `IDENTITY_HEADERS`, `VARIANT_HEADERS` and `ROUTING_HEADERS`. | `[index.ts:canonicalHttpKey]` |
| Server middleware | `createExpressMiddleware` and `createWebMiddleware` accept `MiddlewareOptions` or a `Coalescer` and optional settings. The returned `ExpressCoalesceMiddleware` and `WebCoalesceMiddleware` expose `.coalescer`. Web handlers take a request and a callback returning `Promise<Response>`. | `[middleware.ts:createExpressMiddleware]` `[middleware.ts:createWebMiddleware]` |
| Clients | `coalescedFetch` returns a fetch function with a `.coalescer` property. `coalescedGrpc` and `coalescedGraphQL` proxy clients. `dedupeGrpcCall` and `graphqlKey` are standalone helpers. | `[fetch-wrapper.ts:coalescedFetch]` `[grpc-wrapper.ts:dedupeGrpcCall]` `[graphql-wrapper.ts:coalescedGraphQL]` |
| Client types | `FetchWrapperOptions`, `GrpcWrapperOptions`, `DedupeGrpcCallOptions`, `GraphQLWrapperOptions`, `GraphQLRequest`, `GraphQLDocumentNodeLike` and `GraphQLClientLike`. | `[index.ts:FetchWrapperOptions]` `[index.ts:GrpcWrapperOptions]` `[index.ts:GraphQLWrapperOptions]` |
| Batching | `createBatcher` constructs an independent `Batcher` with `BatcherOptions`, `load` and `loadMany`. | `[coalescer.ts:createBatcher]` `[batcher.ts:Batcher]` |
| Resilience | `executeWithRetry`, `RetryOptions`, `CircuitBreaker`, `CircuitBreakerOptions`, `CircuitState` and `CircuitBreakerOpenError`. | `[index.ts:executeWithRetry]` `[index.ts:CircuitBreaker]` |
| Redis | `RedisDistributedCoalescer` accepts `RedisDistributedCoalescerOptions` with separate `RedisCommandClient` and `RedisSubscriberClient` interfaces or a combined `RedisClientLike`. Use `dedupe`, `getLocalCoalescer` and `close`. | `[distributed.ts:RedisDistributedCoalescer]` |
| Observability | `getMetrics` and `toPrometheusMetrics` expose counters and gauges. Exports include `MetricsCollector`, `CoalescerMetrics`, `TracedCoalescer`, `TracingOptions`, `TracerLike` and `SpanLike`. | `[coalescer.ts:getMetrics]` `[coalescer.ts:toPrometheusMetrics]` `[index.ts:TracedCoalescer]` |

## Invariants

### Sharing and cancellation

- A normal read checks cache, active work, capacity and the circuit breaker in that order. The caller that starts the work supplies the function and retry policy. Active joiners contribute tags and cache predicates and keep their own fallbacks. Fallback results stay out of the cache. A caller can stop waiting while its fallback runs. `[internal.ts:runFallback]` `[coalescer.ts:dispatch]` `[coalescer.ts:startInflight]` `[coalescer.ts:withFallback]`
- Aborting one caller leaves the others waiting. When the last waiter leaves, the coalescer aborts the shared signal and detaches the flight. Its result cannot populate the cache. The execution still counts against `maxInflight` until it settles. `[coalescer.ts:detachWaiter]` `[coalescer.ts:startInflight]`
- At `maxInflight`, new keys are rejected by default. Queue mode groups by key while counting and timing out individual callers. The defaults are 100 queued callers and 10 seconds. `[coalescer.ts:constructor]` `[coalescer.ts:enqueue]` `[coalescer.ts:processQueue]`
- Retry attempts include the initial call. The default is one. When the circuit is `HALF_OPEN`, return the token from `acquire()` to exactly one of `recordSuccess`, `recordFailure` or `release`. A replaced trial's token is ignored. `[retry.ts:executeWithRetry]` `[circuit-breaker.ts:acquire]` `[circuit-breaker.ts:isStale]`
- A batch needs one ordered result per unique pending key. The default uses request serialization to keep own fields alongside a redacted JSON representation. An `Error` element rejects that key's waiters. A thrown batch error or length mismatch rejects the entire batch. `[batcher.ts:load]` `[batcher.ts:run]`

### Cache, writes and streams

- Retention requires a positive `ttl` or `swr`, available storage and approval from applicable `shouldCache` rules. A stale hit can start a background refresh only when capacity and the breaker permit it. `[coalescer.ts:maybeCache]` `[coalescer.ts:dispatch]`
- Invalidation lets existing callers finish while blocking new callers from joining the old read or reusing its result. Successful `prime` protects the supplied value from an older read. Middleware checks both `onlyIfIdle` and the source context when priming a newly learned variant. Finite expiry timers reference their owner and entry weakly. `[coalescer.ts:invalidate]` `[coalescer.ts:prime]` `[coalescer.ts:dispatch]`
- An ordinary mutation waits for tracked same-key reads, serializes writes and invalidates even on failure. Later reads and stream openings wait for the barrier. Existing streams continue. A stream opened inside a same-key mutation runs separately. Use the supplied context for nested work across awaits. Recognized cycles can run directly to avoid self-waits. `[coalescer.ts:mutateFrom]` `[coalescer.ts:dedupeFrom]` `[coalescer.ts:dedupeStream]`
- A late subscriber can join only while the full stream is replayable. Once the replay buffer overflows, the coalescer starts a new stream for later callers. A slow subscriber exceeding its pending limit fails independently. `[coalescer.ts:openStream]` `[stream-multiplexer.ts:joinable]` `[stream-multiplexer.ts:subscribe]`

### Request identity

- `httpKey` keeps the supplied URL. `canonicalHttpKey` sorts query groups, preserves order within a group and drops `_t`, `_` and `nocache` by default. It hashes only explicitly selected headers. Pass `stripQueryParams: []` if those names carry meaning. `[key.ts:httpKey]` `[canonical.ts:normalizeUrlQuery]` `[canonical.ts:canonicalHttpKey]`
- Built-in middleware keys include routing, conditional, range and identity headers. Express also accounts for attached request state, available TLS identity and headers read by the handler. Web defaults to all headers except noise, including several proxy and client-IP headers. A custom `keyGenerator` must separate credentials and tenants. An explicit `identity`, header mode and response `Vary` still apply. `[middleware.ts:keyOptions]` `[middleware.ts:identityKeyPart]` `[middleware.ts:createExpressMiddleware]` `[middleware.ts:createWebMiddleware]`
- Both middlewares default to GET and HEAD. Web keeps exact extension method spelling in its allowlist and built-in key. Unread Express bodies and Web requests with bodies bypass sharing. Personal responses and `Vary: *` bypass replay. Sharing and TTL storage are separate decisions, with default body limits of 1 MiB and 256 KiB respectively. `[middleware.ts:hasUnreadBody]` `[middleware.ts:isPersonal]` `[middleware.ts:captureLeader]` `[middleware.ts:captureWebLeader]`
- Express uses the triggering response for a live refresh while followers can receive stale data. Web can serve stale data to the triggering request too. A Web body timeout releases followers and preserves the foreground stream. `[middleware.ts:createExpressMiddleware]` `[middleware.ts:captureWebLeader]`
- Fetch defaults to GET and HEAD. Its default key includes non-ignored headers and response-shaping options. A custom `keyFn` replaces it. Followers fetch separately for visible `Set-Cookie`, `private`, `no-store`, `Vary: *` or `Vary` on an ignored header. These responses also bypass caching. `[fetch-wrapper.ts:coalescedFetch]` `[fetch-wrapper.ts:cacheable]`
- Select safe unary gRPC reads with `methods`. Exclusions, lifecycle methods, stream flags, callbacks and `timeoutMs` take precedence. The proxy keys on metadata and options apart from the caller signal. Supply `metadata` and `callOptions` to `dedupeGrpcCall` to isolate credentials and variants. `[grpc-wrapper.ts:coalescedGrpc]` `[grpc-wrapper.ts:dedupeGrpcCall]`
- GraphQL reads inherited executable AST fields and includes extra request fields such as context and headers even when explicitly undefined. Batches, unknown document shapes and detected mutations or subscriptions pass through. `GraphQLRequest.query` accepts text or a parsed document. Forced network reads pass through. Nonempty `errors` prevent caching. `[graphql-wrapper.ts:coalescedGraphQL]` `[graphql-wrapper.ts:describeDocument]` `[graphql-wrapper.ts:GraphQLRequest]`

### Distributed reads

- Distributed keys and prefixes must be well-formed UTF-16. Remote waiters check execution identity and prefer Redis arrival sequences. New counters use a random starting value to reduce overlap after key loss. If sequencing is unavailable or unreliable, they compare completion time with the call time plus `clockSkewMs`. `resultReuseMs` opts into reuse of completed successes across instances. `[distributed.ts:runDistributed]` `[distributed.ts:writeLatest]`
- Remote callers receive a JSON snapshot or an error reconstructed from its name and message. A local caller can still receive an unencodable value. Origin retries happen under the lease. Lease renewal stops after `maxLockHoldMs` even if work continues, so duplicate execution is possible. `[distributed.ts:execute]` `[distributed.ts:keepLease]`

## Side Effects

- Local calls update maps, cache entries, tags and metrics. They schedule timers, attach abort listeners and invoke supplied functions and hooks. Retries and stale refreshes can call the origin again. Lifecycle observer failures are isolated from the result. `[internal.ts:notifyObserver]` `[coalescer.ts:startInflight]` `[coalescer.ts:maybeCache]` `[coalescer.ts:enqueue]` `[retry.ts:executeWithRetry]`
- Key generation can read getters and invoke `toJSON`. Functions and opaque objects can receive process-local identities. Use explicit stable data for keys shared across processes. `[key.ts:stableStringify]` `[key.ts:identityOf]`
- Express temporarily proxies headers and wraps response methods. Web buffers eligible bodies. Fetch clones responses and watches cacheable bodies for failures or oversize transfers. `[middleware.ts:trackHeaderReads]` `[middleware.ts:captureLeader]` `[middleware.ts:captureWebLeader]` `[fetch-wrapper.ts:watchCachedBody]`
- The stream reader consumes the upstream iterator and attempts to close it when the last subscriber leaves early. `[stream-multiplexer.ts:start]` `[stream-multiplexer.ts:abandon]`
- The elected pod stores the outcome, releases the lock and publishes a message. Waiting pods can also poll. `await coalescer.close()` stops renewals, clears the local cache, removes subscriptions and closes only an internally duplicated subscriber. The application owns clients it supplies. `[distributed.ts:runDistributed]` `[distributed.ts:announceRaw]` `[distributed.ts:close]`
- Tracing sends the key, result attributes and any recorded exception to the supplied tracer. Keep secrets out of keys. Prometheus output is returned as text. `[otel.ts:TracedCoalescer]` `[metrics.ts:toPrometheus]`

## Verification

From the repository root on Node 24, run `npm run build` and `npm test`.
For Redis coverage, use a disposable local Redis on `REDIS_TEST_PORT` or
the cached Docker image `redis:7-alpine`. Check the test summary for skips.
