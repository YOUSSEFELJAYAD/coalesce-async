/**
 * Core dedup engine — protocol-agnostic.
 *
 * Features:
 * - Concurrent In-Flight Request Deduplication
 * - TTL Caching & Manual Invalidation
 * - Stale-While-Revalidate (SWR) with background revalidation
 * - Bounded LRU Cache Eviction (maxEntries)
 * - Cache Tagging & Wildcard Invalidation (invalidateTag, invalidatePattern)
 * - Write Barrier / Mutation Lock (mutate)
 * - Streaming & LLM Token Deduplication (dedupeStream)
 * - Per-caller AbortSignal & automatic group cancellation
 * - Automatic Retry with Exponential Backoff & Jitter
 * - Circuit Breaker to prevent cascading downstream failures
 * - Queueing / Backpressure modes on maxInflight
 * - Fallback / Graceful degradation handlers
 * - Built-in Metrics & Prometheus exporter
 * - DataLoader-style micro-batching factory
 */
import { type CircuitBreakerOptions } from "./circuit-breaker.js";
import { type RetryOptions } from "./retry.js";
import { type CoalescerMetrics } from "./metrics.js";
import { Batcher, type BatcherOptions } from "./batcher.js";
import { type StreamMultiplexerOptions } from "./stream-multiplexer.js";
export type OverflowStrategy = "reject" | "queue";
export interface CoalescerOptions {
    /** Maximum concurrent shared executions, including cancelled work until it settles. Default: Infinity */
    maxInflight?: number;
    /** Overflow behavior when maxInflight is reached. 'reject' throws immediately; 'queue' buffers. Default: 'reject' */
    overflow?: OverflowStrategy;
    /** Maximum queued requests when overflow is 'queue'. Default: 100 */
    maxQueueSize?: number;
    /** Milliseconds a queued request can wait before timing out. Default: 10000 */
    queueTimeoutMs?: number;
    /** Time-to-live in ms for cached successful results. Default: 0 (disabled) */
    ttl?: number;
    /**
     * Stale-While-Revalidate window in ms. If set, an expired entry within
     * (ttl + swr) is returned immediately to the caller, while triggering
     * a single deduplicated background fetch to refresh the cache.
     */
    swr?: number;
    /** Maximum entries retained in the cache using LRU eviction. Default: Infinity (unbounded) */
    maxEntries?: number;
    /** Global retry configuration */
    retry?: RetryOptions;
    /**
     * Async call-chain storage used to recognise re-entrant calls. Detected
     * via process.getBuiltinModule("node:async_hooks") or AsyncContext. Pass your
     * own (anything with `run(store, fn)` and `getStore()`) on other runtimes.
     */
    asyncContext?: AsyncContextLike;
    /** Circuit breaker configuration */
    circuitBreaker?: CircuitBreakerOptions;
    /**
     * Decide per result whether it may be stored in the TTL/SWR cache.
     * Return false for results that must not outlive the in-flight request
     * (error responses, per-user payloads, ...). Default: cache everything.
     */
    shouldCache?: (value: unknown, key: string) => boolean;
    /** Lifecycle Callbacks. Exceptions thrown by callbacks are swallowed. */
    onCoalesce?: (key: string, waiters: number) => void;
    onSettle?: (key: string, durationMs: number, error?: Error) => void;
    onExpire?: (key: string) => void;
    onRevalidate?: (key: string) => void;
}
/**
 * Handle passed to the function given to `dedupe()` / `mutate()`.
 *
 * Use it for any call you make on the same Coalescer from inside that
 * function. Calls made through the handle are known to come from inside the
 * enclosing execution, so a call on the key that is already being read or
 * mutated runs directly instead of waiting for itself. This works on every
 * runtime, with or without AsyncLocalStorage.
 */
export interface CoalescerContext {
    /** True when executing as (or inside) an SWR background revalidation rather than directly for a waiting caller. */
    readonly background: boolean;
    /** True only when THIS invocation is itself an SWR background revalidation (not inherited by nested calls). */
    readonly revalidating?: boolean;
    /** True for direct reads and when invalidation, replacement or a pending mutation prevents caching. */
    readonly invalidated?: boolean;
    dedupe<T>(key: string, fn: (signal: AbortSignal, ctx: CoalescerContext) => T | Promise<T>, options?: DedupeOptions<T>): Promise<T>;
    mutate<T>(key: string, fn: (ctx: CoalescerContext) => Promise<T>): Promise<T>;
    dedupeStream<T>(key: string, sourceFactory: (signal: AbortSignal) => AsyncIterable<T>, options?: StreamMultiplexerOptions): AsyncIterable<T>;
}
export interface DedupeOptions<T = unknown> {
    /** Per-call AbortSignal. Aborting removes THIS caller only. */
    signal?: AbortSignal;
    /** Cache tags for group invalidation (e.g. ['user:42', 'org:10']) */
    tags?: string[];
    /** Overrides the global retry fields for the caller starting the execution. */
    retry?: RetryOptions;
    /** Fallback handler if origin and retries fail. Returns degraded response instead of throwing. */
    fallback?: (error: Error) => T | Promise<T>;
    /**
     * Per-call cache rule, applied in addition to the Coalescer-level
     * `shouldCache`: all active callers and the global rule must allow caching.
     */
    shouldCache?: (value: T) => boolean;
}
export declare function isLocalRejectionFor(err: unknown, owner: Coalescer, key: string): boolean;
/** @internal The signal must be the one supplied to the shared origin. */
export declare function vetoFlightCache(signal: AbortSignal): void;
/**
 * Carries a value along an async call chain, like Node's AsyncLocalStorage.
 * The value is opaque to the implementer: store it and hand it back.
 */
export interface AsyncContextLike {
    getStore(): unknown;
    run<R>(store: unknown, fn: () => R): R;
}
export declare class Coalescer {
    private readonly inflight;
    /** Abandoned flights leave the joinable map immediately but still occupy capacity. */
    private activeExecutions;
    private readonly cache;
    private readonly queue;
    private readonly queuedByKey;
    private queuedCount;
    private readonly streamInflight;
    private readonly mutationBarriers;
    /** The mutation behind each barrier, and the execution behind each running read. */
    private readonly barrierFrames;
    /** The barrier each barrier was queued behind, and which barriers are down again. */
    private readonly barrierBefore;
    private readonly releasedBarriers;
    /** Per key: the last mutation that ran ahead of a queued one (they still take turns). */
    private readonly runAhead;
    private readonly readFrames;
    private readonly context;
    /** Every execution still running per key, including ones whose callers all left. */
    private readonly running;
    private readonly tagToKeys;
    private readonly keyToTags;
    private readonly metrics;
    private readonly circuitBreaker?;
    private readonly maxInflight;
    private readonly overflow;
    private readonly maxQueueSize;
    private readonly queueTimeoutMs;
    private readonly ttl;
    private readonly swr;
    private readonly cacheDisabled;
    private readonly retryOpts?;
    private readonly shouldCache?;
    private readonly onCoalesce?;
    private readonly onSettle?;
    private readonly onExpire?;
    private readonly onRevalidate?;
    constructor(opts?: CoalescerOptions);
    /**
     * Deduplicate any async function call.
     */
    dedupe<T>(key: string, fn: (signal: AbortSignal, ctx: CoalescerContext) => T | Promise<T>, options?: DedupeOptions<T>): Promise<T>;
    /**
     * Make a call on behalf of whatever execution the caller is inside of.
     *
     * From the outside this is just `start()`. From inside an execution, the
     * call gets a node of its own in the wait graph: everything the call waits
     * for hangs off that node, and the caller is recorded as waiting for the
     * node only while it really is. A call whose promise nobody picks up
     * (fire-and-forget) stops counting after a few microtasks, so the caller is
     * not treated as depending on work it never waits for.
     */
    private nestedCall;
    /** dedupe(), called from inside the execution `parent` (undefined: from the outside). */
    private dedupeFrom;
    /** Run `fn` right here: not coalesced, not cached, not waiting for anything. */
    private runDirect;
    /** runDirect() without the caller's fallback applied. */
    private direct;
    private mergeRetry;
    private tagLocalRejection;
    /** Shared and direct reads follow the same retry, breaker, and metrics policy. */
    private executeOrigin;
    /** Execute `fn` directly inside `frame`, honoring retry, circuit breaker, metrics, onSettle, and signal. */
    private runInFrameWithSignal;
    /** Same-key mutations already under way inside `scope` (the caller's innermost execution of the key). */
    private scopeEarlier;
    private joinScope;
    /**
     * Wait for the same-key mutations that were already under way inside the
     * caller's own execution (`earlier`), except ones the caller is inside of
     * and ones that are waiting for the caller.
     */
    private afterScope;
    /** Mutations of `key` that went ahead of a queued one and are not over yet, oldest first. */
    private aheadOf;
    /** Record that a mutation of `key` runs ahead of a queued one, until `done`. */
    private goAhead;
    /** Resolves once every nested mutation running as part of `frame` is over. */
    private leftovers;
    /**
     * Run `finish` when the mutation `frame` is completely over: at once, or
     * (if nested mutations it started are still writing, because nobody awaited
     * them) after those. Until then the mutation still counts as running.
     */
    private whenOver;
    /** The execution the current code is running inside of, if any. */
    private current;
    /** Record that `from` waits for `to` until the returned function is called. */
    private link;
    /** `promise`, with `from` recorded as waiting for `to` until it settles. */
    private linked;
    /**
     * True when `target` is (directly or through others) waiting for an
     * execution the caller is running inside of. Waiting for `target` would
     * then close a circle that can never resolve.
     */
    private dependsOn;
    /** True when following "waits for" from `target` leads to one of `goals`. */
    private reaches;
    /**
     * Deduplicate a real-time streaming AsyncIterable (e.g. LLM token stream, SSE).
     * Multiple concurrent callers consume the exact same stream chunks in real-time.
     *
     * Every caller receives the stream from its first chunk. A caller arriving
     * after the replay buffer has overflowed gets a fresh upstream rather than
     * a stream with a hole in it.
     */
    dedupeStream<T>(key: string, sourceFactory: (signal: AbortSignal) => AsyncIterable<T>, options?: StreamMultiplexerOptions): AsyncIterable<T>;
    private dedupeStreamFrom;
    /** Join or start the stream for `key`, without regard to mutations. */
    private openStream;
    /**
     * Execute a mutation with read-after-write consistency.
     * Pauses incoming reads for `key`, drains any active in-flight read,
     * executes `fn()`, invalidates cache for `key`, and resumes waiting reads.
     *
     * Mutations on the same key run one after another. The cache entry is
     * invalidated even if `fn` throws, since a failed write may have been
     * partially applied.
     *
     * Re-entrant calls are recognised automatically where `AsyncLocalStorage`
     * (via `process.getBuiltinModule("node:async_hooks")`) or `AsyncContext`
     * exists, or via the `ctx` handle on every runtime: `dedupe(key)` inside its
     * own mutation runs directly and sees the mutation's writes; `mutate(key)`
     * inside a read of the same key does not wait for that read; a nested
     * `mutate(key)` joins the outer one.
     */
    mutate<T>(key: string, fn: (ctx: CoalescerContext) => Promise<T>): Promise<T>;
    /** mutate(), called from inside the execution `parent` (undefined: from the outside). */
    private mutateFrom;
    /** Compress only our own chain. Other waiters may still be following a released barrier. */
    private previousBarrier;
    /** Both queued and run-ahead mutations drain unrelated reads, including
     * abandoned work. A read waiting on this mutation cannot finish before it. */
    private drainReads;
    /**
     * Invalidate a single key, or all keys if no key provided.
     *
     * A read that is in flight at the time of invalidation still resolves for
     * its callers, but its result is NOT written to the cache (it may predate
     * whatever change triggered the invalidation).
     */
    invalidate(key?: string): void;
    /**
     * Drop cached entries and prevent active reads bearing this tag from caching their results.
     */
    invalidateTag(tag: string): void;
    /**
     * Invalidate cached entries, in-flight reads (preventing caching), and
     * in-flight streams matching a wildcard pattern (e.g. "user:*:profile") or RegExp.
     */
    invalidatePattern(pattern: string | RegExp): void;
    /**
     * Put a value into the TTL/SWR cache directly, as if `dedupe(key, ...)` had
     * just produced it. Subject to the same rules as any cached result
     * (`ttl`/`swr` enabled, `shouldCache`, `maxEntries`). Returns true if stored.
     * With `onlyIfIdle`, skip a key with an active read or mutation.
     */
    prime<T>(key: string, value: T, options?: {
        tags?: string[];
        onlyIfIdle?: boolean;
        source?: CoalescerContext;
    }): boolean;
    createBatcher<K, V>(opts: BatcherOptions<K, V>): Batcher<K, V>;
    getMetrics(): CoalescerMetrics;
    toPrometheusMetrics(): string;
    get size(): number;
    /** Number of callers currently waiting in the overflow queue. */
    get queueSize(): number;
    get cacheSize(): number;
    has(key: string): boolean;
    hasStream(key: string): boolean;
    hasCached(key: string): boolean;
    hasStale(key: string): boolean;
    entries(): Array<{
        key: string;
        waiters: number;
        elapsedMs: number;
    }>;
    /** Read the cache without disturbing LRU recency. */
    private peekCache;
    /**
     * Enclosing executions of `key` on this instance: those named explicitly by
     * the caller's context handle, plus those found in the async call chain.
     */
    private enclosing;
    private inFrame;
    /** Tags named by a caller that was served from the cache also apply to the entry. */
    private indexTags;
    /** The handle given to a function running inside `frame`. */
    private contextFor;
    /** Dispatch once no mutation holds the key; check and dispatch share one tick. */
    private dispatchAfterMutations;
    /** Apply THIS caller's fallback to a failed shared execution. */
    private withFallback;
    /**
     * Route a call: cache → in-flight → back-pressure → circuit breaker → origin.
     * Registers a new flight synchronously so callers and the queue see its slot immediately.
     */
    private dispatch;
    /** Background is inherited by children. Only the refresh itself has revalidating=true and no initial waiters. */
    private startInflight;
    /**
     * Wait for a flight as one of its callers. If, while waiting, that flight
     * comes to wait for the execution we are part of, leave it and run `fn`
     * directly instead.
     */
    private joinFlight;
    private waitWithSignal;
    private detachWaiter;
    /**
     * Park a caller until capacity frees up. Callers queued for the same key
     * share one group, so they are served by a single execution.
     */
    private enqueue;
    /**
     * Drain the queue while there is capacity. A group that is satisfied
     * without occupying a slot (cache hit, piggyback, breaker rejection) does
     * not stop the loop, so later groups are never stranded.
     */
    private processQueue;
    private maybeCache;
    /** Drop only this stored value. A concurrent replacement may still be valid. */
    protected removeCachedValue(key: string, value: unknown): void;
    /** Subclasses can watch resources owned by an admitted cache entry. */
    protected onCacheStored(_key: string, _value: unknown): void;
    /** Called when that value expires, is replaced, evicted, or invalidated. */
    protected onCacheRemoved(_key: string, _value: unknown): void;
    private cleanUpCacheEntry;
    private armExpiry;
    private static expire;
    private removeKeyTags;
}
