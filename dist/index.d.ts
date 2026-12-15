/**
 * coalesce-async — Deduplicate concurrent identical async calls.
 *
 * Works with HTTP (fetch), gRPC, GraphQL, WebStreams / SSE / LLMs, or any arbitrary async function.
 *
 * Capabilities:
 * - Concurrent In-flight Request Deduplication
 * - TTL Caching & Manual Invalidation
 * - Stale-While-Revalidate (SWR) with background revalidation
 * - Bounded LRU Cache Eviction (maxEntries)
 * - Cache Tagging & Wildcard Invalidation (invalidateTag, invalidatePattern)
 * - Write Barrier / Mutation Lock (mutate)
 * - Streaming & LLM Token Multiplexer (dedupeStream)
 * - Canonical URL Query Normalizer & Header Allowlist (canonicalHttpKey)
 * - Express and Web Request Middleware (createExpressMiddleware, createWebMiddleware)
 * - Per-caller AbortSignal & automatic group cancellation
 * - Automatic Retry with Exponential Backoff & Jitter
 * - Circuit Breaker to prevent cascading failures
 * - Queueing / Backpressure modes on maxInflight
 * - Fallback / Graceful degradation handlers
 * - DataLoader-style Micro-Batching (createBatcher)
 * - Distributed Multi-Pod Redis Coalescer (RedisDistributedCoalescer)
 * - Built-in Metrics & Prometheus exporter
 * - OpenTelemetry Tracing Integration (TracedCoalescer)
 *
 * @module
 */
export { Coalescer } from "./coalescer.js";
export type { CoalescerOptions, DedupeOptions, OverflowStrategy, CoalescerContext, AsyncContextLike, } from "./coalescer.js";
export { httpKey, grpcKey, compositeKey, strongHash, stableStringify, identityOf, simpleHash } from "./key.js";
export { canonicalHttpKey, normalizeUrlQuery, IDENTITY_HEADERS, VARIANT_HEADERS, ROUTING_HEADERS, } from "./canonical.js";
export type { CanonicalHttpKeyOptions } from "./canonical.js";
export { LruCache } from "./lru.js";
export { StreamFlight } from "./stream-multiplexer.js";
export type { StreamMultiplexerOptions } from "./stream-multiplexer.js";
export { createExpressMiddleware, createWebMiddleware } from "./middleware.js";
export type { MiddlewareOptions, ExpressCoalesceMiddleware, WebCoalesceMiddleware } from "./middleware.js";
export { CircuitBreaker, CircuitBreakerOpenError } from "./circuit-breaker.js";
export type { CircuitBreakerOptions, CircuitState } from "./circuit-breaker.js";
export { executeWithRetry } from "./retry.js";
export type { RetryOptions } from "./retry.js";
export { MetricsCollector } from "./metrics.js";
export type { CoalescerMetrics } from "./metrics.js";
export { Batcher } from "./batcher.js";
export type { BatcherOptions } from "./batcher.js";
export { RedisDistributedCoalescer } from "./distributed.js";
export type { RedisDistributedCoalescerOptions, RedisClientLike, RedisCommandClient, RedisSubscriberClient } from "./distributed.js";
export { TracedCoalescer } from "./otel.js";
export type { TracerLike, SpanLike, TracingOptions } from "./otel.js";
export { coalescedFetch } from "./fetch-wrapper.js";
export type { FetchWrapperOptions } from "./fetch-wrapper.js";
export { coalescedGrpc, dedupeGrpcCall } from "./grpc-wrapper.js";
export type { GrpcWrapperOptions, DedupeGrpcCallOptions } from "./grpc-wrapper.js";
export { coalescedGraphQL, graphqlKey } from "./graphql-wrapper.js";
export type { GraphQLWrapperOptions, GraphQLRequest, GraphQLClientLike, GraphQLDocumentNodeLike } from "./graphql-wrapper.js";
