/**
 * Redis Distributed Coalescer.
 *
 * Extends single-process coalescing across multiple Node.js instances / Kubernetes pods.
 *
 * Architecture:
 * 1. L1 (Local): In-memory Coalescer deduplicates callers on the SAME pod (0 network hops).
 * 2. L2 (Distributed): Distributed single-flight lock via Redis SET NX PX.
 *    - The winning pod executes fn(), stores the outcome under a key unique to
 *      that execution, RELEASES the lock, then publishes the outcome.
 *    - Waiting pods subscribe via Redis Pub/Sub, and also poll: if the lock
 *      disappears or the holder is known to have finished, they stop waiting
 *      instead of timing out.
 *
 * Notes:
 * - Results cross pods as JSON. Waiting pods receive the JSON round-trip of the
 *   value (Dates become strings, etc.); a result that cannot be serialised is
 *   still returned to the winning pod's own callers, and other pods get an error.
 * - Lock release: the lock is freed as soon as the work is done, using the
 *   best method the client offers: `eval` (atomic), else `del`, else a plain
 *   `SET key value PX 1 XX` (which every Redis client supports).
 * - A client that can neither renew nor overwrite a lock (no `eval`, no
 *   `pexpire`, and a `set` that ignores "XX": in practice a test double, not
 *   real Redis) is refused with a clear error rather than silently risking
 *   two pods running the same work. `allowNonRenewableLocks: true` accepts
 *   such a client. All pods then check a bounded set of fallback lock slots.
 * - A caller only receives an outcome that finished after it asked. Arrival
 *   order is trusted first whenever both the caller and executor have sequence
 *   numbers from a per-key counter in Redis: every caller takes a number, and
 *   the executor reads that counter the moment its work finishes. A caller with
 *   `arrival <= parsed.seq` arrived before completion and shares the outcome
 *   regardless of clock skew in either direction; a caller with a higher number
 *   arrived afterwards and runs the work afresh. (Needs `eval`, or `incr` +
 *   `pexpire`.)
 *   When arrival sequencing is unavailable (client cannot count or Redis failed
 *   to provide a sequence), the check falls back to comparing the outcome's
 *   completion time against `calledAt + clockSkewMs`.
 *   Set `resultReuseMs` to deliberately reuse a finished result for a short
 *   window instead (a small cluster-wide cache).
 * - Aim to renew every third of a lease, measured from the start of the
 *   grant or extension command. Renewal stops after `maxLockHoldMs`.
 *   Delays, expiry or Redis state loss can still permit overlapping work.
 * - `eval` is preferred: the other methods compare-then-write in two steps,
 *   which can race a change of ownership between commands.
 */
import { Coalescer, type CoalescerOptions, type DedupeOptions } from "./coalescer.js";
export interface RedisCommandClient {
    /** Redis GET */
    get(key: string): Promise<string | null>;
    /**
     * Redis SET with a millisecond expiry (`PX`) and NX/XX condition.
     * Split into literal overloads so `ioredis` and custom clients are directly assignable.
     * NX = only if absent (lock acquisition); XX = only if present (lease renewal / release).
     */
    set(key: string, value: string, mode: "PX", duration: number, flag: "NX"): Promise<string | null>;
    set(key: string, value: string, mode: "PX", duration: number, flag: "XX"): Promise<string | null>;
    /** Publish message to channel */
    publish(channel: string, message: string): Promise<number>;
    /** Optional: atomic lock release, renewal, arrival counting and guarded result reuse. */
    eval?(script: string, numKeys: number, ...args: string[]): Promise<unknown>;
    /** Optional: Redis DEL, used to release the lock when `eval` is unavailable (else SET ... XX is used). */
    del?(key: string): Promise<unknown>;
    /** Optional: Redis PEXPIRE, used to renew the lock lease when `eval` is unavailable (else SET ... XX is used). */
    pexpire?(key: string, ms: number): Promise<unknown>;
    /** Optional: Redis INCR. With `pexpire`, enables arrival ordering when `eval` is unavailable. */
    incr?(key: string): Promise<number>;
    /** Optional: create a second connection (ioredis). Used for the subscriber when none is given. */
    duplicate?(): RedisSubscriberClient;
}
export interface RedisSubscriberClient {
    /** Subscribe to channel */
    subscribe(channel: string): Promise<unknown>;
    /** Unsubscribe from channel */
    unsubscribe(channel: string): Promise<unknown>;
    /** Event listener for incoming pub/sub messages */
    on(event: "message", listener: (channel: string, message: string) => void): this;
    removeListener(event: "message", listener: (channel: string, message: string) => void): this;
    /** Optional: gracefully close connection (ioredis / node-redis). */
    quit?(): Promise<unknown> | unknown;
    /** Optional: close connection (node-redis v5 / custom clients). */
    close?(): Promise<unknown> | unknown;
    /** Optional: immediately disconnect connection (ioredis / node-redis). */
    disconnect?(): Promise<unknown> | unknown;
}
/** Combined interface for clients that expose both sets of commands, including ioredis. */
export interface RedisClientLike extends RedisCommandClient, RedisSubscriberClient {
    duplicate?(): RedisClientLike;
}
export interface RedisDistributedCoalescerOptions extends CoalescerOptions {
    /** Redis client for commands (SET, GET, PUBLISH) */
    redis: RedisCommandClient | RedisClientLike;
    /**
     * Dedicated subscriber Redis client (required by the Redis protocol: a
     * connection in subscriber mode cannot run GET/SET). If omitted,
     * `redis.duplicate()` is used when available. Only a multiplexing adapter
     * that supports commands while subscribed may omit both.
     */
    subscriberRedis?: RedisSubscriberClient | RedisClientLike;
    /** Key prefix in Redis. Default: 'coalesce:' */
    prefix?: string;
    /** Distributed lock lease time in milliseconds. Default: 10000 */
    lockTimeoutMs?: number;
    /** Redis election and remote wait budget, excluding the elected origin's work. Default: 15000 */
    waitTimeoutMs?: number;
    /**
     * How long a finished execution's outcome stays readable for pods that
     * subscribed just too late to see the publish. Default: 2000
     */
    resultTtlMs?: number;
    /** How often a waiting pod re-checks the lock and result. Default: 100 */
    pollIntervalMs?: number;
    /**
     * Longest time one execution may keep renewing its lock lease.
     * Default: 30 × lockTimeoutMs
     */
    maxLockHoldMs?: number;
    /**
     * Let callers that arrive AFTER an execution finished reuse its successful
     * result for this many milliseconds, cluster-wide, instead of executing
     * again. Default: 0 (every such caller gets a fresh execution)
     */
    resultReuseMs?: number;
    /**
     * Wall-clock skew margin used ONLY as a fallback when arrival sequencing
     * (`eval`, or `incr` + `pexpire`) is unavailable. When sequencing is active,
     * arrival order is authoritative regardless of clock skew. Default: 0
     */
    clockSkewMs?: number;
    /**
     * The lock must be renewable while `fn` runs, or a slow `fn` would be run
     * a second time by another pod once the lease expires. A client offering
     * none of `eval`, `pexpire` or a `set` that honours "XX" is therefore
     * rejected with an error. Set this to true to use such a client anyway
     * (keep `lockTimeoutMs` above your slowest `fn`). Use the same setting on all
     * pods. Clients unable to clear a slot wait once every slot is full.
     * Default: false
     */
    allowNonRenewableLocks?: boolean;
}
export declare class RedisDistributedCoalescer {
    private readonly localCoalescer;
    private readonly retryOpts?;
    private readonly breaker?;
    private readonly cacheLocally;
    private readonly shouldCacheFn?;
    private readonly cacheRules;
    private readonly redis;
    private readonly subRedis;
    private readonly ownsSubRedis;
    private readonly subErrorHandler;
    private subErrorListenerAttached;
    private readonly prefix;
    private readonly lockTimeoutMs;
    private readonly waitTimeoutMs;
    private readonly resultTtlMs;
    private readonly pollIntervalMs;
    private readonly maxLockHoldMs;
    private readonly resultReuseMs;
    private readonly clockSkewMs;
    private readonly arrivalCounterTtlMs;
    private readonly allowNonRenewableLocks;
    private evalDisabled;
    private pexpireDisabled;
    private closed;
    private closePromise?;
    private capability?;
    private readonly lastSettled;
    /** Keys currently executing `fn` locally on this pod (local joiners skip Redis arrival round-trips). */
    private readonly localExecuting;
    /** One `message` listener on the subscriber connection, fanned out per channel. */
    private readonly channelHandlers;
    private readonly onAnyMessage;
    private readonly channels;
    private messageListenerAttached;
    private readonly activeWakers;
    private readonly shutdown;
    private readonly executions;
    private readonly pendingTasks;
    constructor(opts: RedisDistributedCoalescerOptions);
    private canUseEval;
    private canUsePexpire;
    private disableEval;
    private disablePexpire;
    private trackTask;
    /**
     * Deduplicate an async function call across both local callers and remote cluster pods.
     */
    dedupe<T>(key: string, fn: (signal: AbortSignal) => T | Promise<T>, options?: DedupeOptions<T>): Promise<T>;
    /** Remember when the outcome just delivered for `key` was completed (read by local joiners). */
    private noteSettled;
    /** Use the same sequence-first decision for remote waiters and their local joiners. */
    private isFresh;
    /**
     * A SET-NX-only client cannot clear a finished lock early. Use a fixed
     * set of slots so later pods can still find a running successor after
     * any older lock expires. Checks within each phase run in parallel.
     */
    private fallbackSlot;
    /** Level 2: cluster-wide single flight. */
    private runDistributed;
    /** We won the election: run fn, then tell everyone and free the lock. */
    private execute;
    private isOlderThan;
    /**
     * Write only if our lease and the value checked for freshness are unchanged.
     * Returns true on a detected loss of ownership. Reuse is best-effort.
     */
    private writeLatest;
    private renewAt;
    /** Undefined means no atomic extension is available. False means the token did not match. */
    private extendOwnedLease;
    /**
     * Extend the lock lease while fn is running using non-stacking recursive timers,
     * tracking lease loss so a zombie executor cannot poison `:latest`.
     */
    private keepLease;
    /**
     * Make sure the lock can be renewed while fn runs. Only successful probes are
     * cached so transient transport errors or GC pauses do not brick the instance.
     */
    private ensureRenewable;
    private arrivalKey;
    /**
     * Take the next arrival number for a key. Undefined when the client offers
     * no way to count (needs `eval`, or `incr` + `pexpire`) or Redis fails: the
     * time-based check then stands alone.
     */
    private takeArrival;
    private readonly arrivalBatches;
    /**
     * An arrival number for a caller joining a wait on this pod. Joiners that
     * arrive together share one Redis round-trip: the number is always taken
     * AFTER everyone sharing it has arrived (a later number is safe, an earlier
     * one would not be), and at most one request per key is on the wire.
     */
    private sharedArrival;
    /** The number of the latest arrival so far (undefined when not counting or expired). */
    private readArrivals;
    /** Give up an execution without an outcome and wake waiting pods immediately. Never throws. */
    private abandon;
    /** Best effort: store an already-serialized outcome, release the lock, then publish it. Never throws. */
    private announceRaw;
    private releaseWithRetry;
    /** Release the lock if we still own it. Returns false when it could not be released. */
    private release;
    private resultKey;
    private latestKey;
    private doneKey;
    /** Sleep, unless the caller aborts first. */
    private pause;
    private closedError;
    private timeoutError;
    /** Returns undefined for anything that is not one of our payloads. */
    private parse;
    private unwrap;
    private attachMessageListener;
    private detachMessageListener;
    private triggerUnsubscribe;
    /** Bound election, subscription and polling by the same wait deadline. */
    private waitForRedis;
    /**
     * Subscribe to a channel (ref-counted: calls `subRedis.subscribe(channel)`
     * only on `refs: 0 -> 1` and `unsubscribe(channel)` on `1 -> 0`, serializing
     * concurrent subscribe/unsubscribe transitions cleanly).
     */
    private listen;
    /**
     * Cleanly stop active lease renewals, drain pending background announcements,
     * invalidate local cache, unsubscribe active channels, detach Pub/Sub listeners,
     * and close an internally duplicated subscriber connection (never closes a
     * user-supplied `redis` or `subscriberRedis`). Idempotent.
     */
    close(): Promise<void>;
    getLocalCoalescer(): Coalescer;
}
