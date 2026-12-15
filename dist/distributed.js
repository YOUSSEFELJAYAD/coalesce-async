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
import { Coalescer, vetoFlightCache } from "./coalescer.js";
import { runFallback } from "./internal.js";
import { CircuitBreaker } from "./circuit-breaker.js";
import { executeWithRetry } from "./retry.js";
function canSubscribe(client) {
    const sub = client;
    return typeof sub.subscribe === "function" && typeof sub.unsubscribe === "function" &&
        typeof sub.on === "function" && typeof sub.removeListener === "function";
}
/** Delete the lock only if we still own it. */
const RELEASE_SCRIPT = 'if redis.call("get", KEYS[1]) == ARGV[1] then return redis.call("del", KEYS[1]) else return 0 end';
/** Extend the lease only if we still own the lock. */
const RENEW_SCRIPT = 'if redis.call("get", KEYS[1]) == ARGV[1] then return redis.call("pexpire", KEYS[1], ARGV[2]) else return 0 end';
/** Take the next arrival number for a key, keeping the counter alive. */
const ARRIVAL_SCRIPT = 'redis.call("set", KEYS[1], ARGV[2], "PX", ARGV[1], "NX"); ' +
    'local v = redis.call("incr", KEYS[1]); redis.call("pexpire", KEYS[1], ARGV[1]); return v';
/** Publish to :latest only under our lease and only if the value inspected is still current. */
const WRITE_LATEST_SCRIPT = `
  if redis.call("get", KEYS[1]) ~= ARGV[1] then return 0 end
  local current = redis.call("get", KEYS[2])
  if (ARGV[2] == "NX" and current) or (ARGV[2] == "XX" and current ~= ARGV[3]) then return 2 end
  redis.call("set", KEYS[2], ARGV[4], "PX", ARGV[5], ARGV[2])
  return 1
`;
/** Minimum idle arrival-counter TTL; dynamically scaled above maxLockHoldMs + waitTimeoutMs + resultTtlMs. */
const ARRIVAL_COUNTER_TTL_MS = 10 * 60_000;
const MAX_TIMER_MS = 2_147_483_647;
function sanitizePositiveInt(value, fallback, min = 1) {
    if (value === undefined || typeof value !== "number" || !Number.isFinite(value))
        return fallback;
    return Math.max(min, Math.floor(value));
}
function sanitizeNonNegativeInt(value, fallback) {
    if (value === undefined || typeof value !== "number" || !Number.isFinite(value))
        return fallback;
    return Math.max(0, Math.floor(value));
}
function clampTimerMs(ms) {
    if (!Number.isFinite(ms))
        return MAX_TIMER_MS;
    return Math.min(MAX_TIMER_MS, Math.max(0, Math.floor(ms)));
}
// Redis clients send UTF-8. Invalid UTF-16 sequences otherwise collapse
// onto U+FFFD and make distinct JavaScript strings share the same key.
function validateRedisText(value) {
    if (/[\uD800-\uDFFF]/u.test(value))
        throw new TypeError("Redis keys and prefixes require well-formed UTF-16");
}
function safeErrorMessage(err) {
    try {
        return String(err instanceof Error ? err.message : err);
    }
    catch {
        return "Unknown error";
    }
}
function safeErrorName(err) {
    try {
        const name = err instanceof Error ? err.name : undefined;
        return typeof name === "string" ? name : undefined;
    }
    catch {
        return undefined;
    }
}
function abortError() {
    return new DOMException("The operation was aborted.", "AbortError");
}
function newFlightId() {
    const c = globalThis.crypto;
    if (c && typeof c.randomUUID === "function")
        return c.randomUUID();
    return `${Math.random().toString(36).slice(2)}${Math.random().toString(36).slice(2)}-${Date.now()}`;
}
/** Monotonic, sub-millisecond local clock (falls back to wall time). */
function tick() {
    return typeof performance !== "undefined" ? performance.now() : Date.now();
}
/**
 * Recognise Redis errors meaning EVAL is disallowed or unavailable (ACL NOPERM,
 * renamed/disabled/unknown command, or a proxy without Lua scripting).
 * Transient transport/OOM/READONLY/BUSY errors return false.
 */
function isEvalUnsupportedError(err) {
    const msg = safeErrorMessage(err);
    if (/\bNOPERM\b/i.test(msg))
        return true;
    if (/\b(?:unknown|unrecognized|disabled|unsupported)\s+command\b/i.test(msg))
        return true;
    if (!/\bOOM\b/i.test(msg) &&
        /\bcommand\b[^]*?\bnot\s+(?:supported|allowed|permitted|implemented)\b/i.test(msg)) {
        return true;
    }
    if (/\beval\b[^]*?\bnot\s+(?:supported|allowed|permitted|enabled|available)\b/i.test(msg)) {
        return true;
    }
    return false;
}
function isCommandUnsupportedError(err) {
    const msg = safeErrorMessage(err);
    if (/\bNOPERM\b/i.test(msg))
        return true;
    if (/\b(?:unknown|unrecognized|disabled|unsupported)\s+command\b/i.test(msg))
        return true;
    if (!/\bOOM\b/i.test(msg) &&
        /\bcommand\b[^]*?\bnot\s+(?:supported|allowed|permitted|implemented)\b/i.test(msg)) {
        return true;
    }
    return false;
}
/** Redis INCR always yields a positive integer (>= 1). */
function parsePositiveArrival(value) {
    if (value === null || value === undefined)
        return undefined;
    const n = Number(value);
    return Number.isFinite(n) && n > 0 ? n : undefined;
}
/**
 * Build a JSON success payload from a `result` value that was already
 * serialized synchronously when `fn()` resolved.
 */
function encodeSuccessPayload(ctx, at, seq, serializedData, cacheable = true) {
    const header = JSON.stringify({
        type: "success", id: ctx.flightId, at, seq, startSeq: ctx.startSeq,
        cacheable: cacheable ? undefined : false,
    });
    if (serializedData === undefined)
        return header;
    return `${header.slice(0, -1)},"data":${serializedData}}`;
}
export class RedisDistributedCoalescer {
    localCoalescer;
    retryOpts;
    breaker;
    cacheLocally;
    shouldCacheFn;
    cacheRules = new Map();
    redis;
    subRedis;
    ownsSubRedis;
    subErrorHandler = () => { };
    subErrorListenerAttached = false;
    prefix;
    lockTimeoutMs;
    waitTimeoutMs;
    resultTtlMs;
    pollIntervalMs;
    maxLockHoldMs;
    resultReuseMs;
    clockSkewMs;
    arrivalCounterTtlMs;
    allowNonRenewableLocks;
    evalDisabled = false;
    pexpireDisabled = false;
    closed = false;
    closePromise;
    capability;
    lastSettled = new Map();
    /** Keys currently executing `fn` locally on this pod (local joiners skip Redis arrival round-trips). */
    localExecuting = new Map();
    /** One `message` listener on the subscriber connection, fanned out per channel. */
    channelHandlers = new Map();
    onAnyMessage = (ch, message) => {
        const handlers = this.channelHandlers.get(ch);
        if (handlers)
            for (const h of Array.from(handlers))
                h(message);
    };
    channels = new Map();
    messageListenerAttached = false;
    activeWakers = new Set();
    shutdown = new AbortController();
    executions = new Set();
    pendingTasks = new Set();
    constructor(opts) {
        validateRedisText(opts.prefix ?? "");
        this.retryOpts = opts.retry;
        this.shouldCacheFn = opts.shouldCache;
        // Retry runs inside execute() around fn(signal) so retries stay inside the
        // distributed lock rather than broadcasting intermediate errors to waiting pods.
        this.breaker = opts.circuitBreaker && new CircuitBreaker(opts.circuitBreaker);
        this.cacheLocally = Boolean(opts.ttl || opts.swr);
        this.localCoalescer = new Coalescer({ ...opts, retry: undefined, circuitBreaker: undefined });
        this.redis = opts.redis;
        if (opts.subscriberRedis) {
            this.subRedis = opts.subscriberRedis;
            this.ownsSubRedis = false;
        }
        else if (typeof opts.redis.duplicate === "function") {
            const dup = opts.redis.duplicate();
            this.subRedis = dup;
            this.ownsSubRedis = dup !== opts.redis;
            if (this.ownsSubRedis &&
                typeof dup.on === "function" &&
                typeof dup.emit === "function") {
                dup.on("error", this.subErrorHandler);
                this.subErrorListenerAttached = true;
            }
        }
        else if (canSubscribe(opts.redis)) {
            this.subRedis = opts.redis;
            this.ownsSubRedis = false;
        }
        else {
            throw new TypeError("RedisDistributedCoalescer requires subscriberRedis or redis.duplicate() for Pub/Sub");
        }
        this.prefix = opts.prefix ?? "coalesce:";
        this.lockTimeoutMs = sanitizePositiveInt(opts.lockTimeoutMs, 10_000, 1);
        this.waitTimeoutMs = sanitizePositiveInt(opts.waitTimeoutMs, 15_000, 1);
        this.resultTtlMs = sanitizePositiveInt(opts.resultTtlMs, 2_000, 1);
        this.pollIntervalMs = sanitizePositiveInt(opts.pollIntervalMs, 100, 1);
        this.maxLockHoldMs = sanitizePositiveInt(opts.maxLockHoldMs, this.lockTimeoutMs * 30, 1);
        this.resultReuseMs = sanitizeNonNegativeInt(opts.resultReuseMs, 0);
        this.clockSkewMs = sanitizeNonNegativeInt(opts.clockSkewMs, 0);
        this.arrivalCounterTtlMs = Math.max(ARRIVAL_COUNTER_TTL_MS, this.maxLockHoldMs + this.waitTimeoutMs + this.resultTtlMs + 60_000);
        this.allowNonRenewableLocks = opts.allowNonRenewableLocks ?? false;
    }
    canUseEval() {
        return !this.evalDisabled && typeof this.redis.eval === "function";
    }
    canUsePexpire() {
        return !this.pexpireDisabled && typeof this.redis.pexpire === "function";
    }
    disableEval() {
        if (this.evalDisabled)
            return;
        this.evalDisabled = true;
        if (!this.canUsePexpire()) {
            this.capability = undefined;
        }
    }
    disablePexpire() {
        if (this.pexpireDisabled)
            return;
        this.pexpireDisabled = true;
        if (!this.canUseEval()) {
            this.capability = undefined;
        }
    }
    trackTask(task) {
        const tracked = task.catch(() => { });
        this.pendingTasks.add(tracked);
        void tracked.finally(() => {
            this.pendingTasks.delete(tracked);
        });
    }
    /**
     * Deduplicate an async function call across both local callers and remote cluster pods.
     */
    async dedupe(key, fn, options) {
        validateRedisText(key);
        const { fallback, retry: callRetry, ...localOptions } = options ?? {};
        const effectiveRetry = callRetry
            ? { ...(this.retryOpts ?? {}), ...callRetry }
            : this.retryOpts;
        const rule = options?.shouldCache;
        const activeRule = rule && ((value) => options?.signal?.aborted || rule(value));
        for (let attempt = 0;; attempt++) {
            if (this.closed)
                throw this.closedError();
            // Joining an active distributed wait on this pod (skip if L1 cache/SWR will satisfy locally)
            const wasL1Hit = this.localCoalescer.hasCached(key) || this.localCoalescer.hasStale(key);
            const joining = !wasL1Hit && this.localCoalescer.has(key);
            const calledAt = Date.now();
            const calledTick = tick();
            // A joiner takes its own place in the arrival order (the starter does so in runDistributed),
            // unless this pod is already executing fn locally (local followers coalesce on local tick).
            const arrival = joining && !this.localExecuting.has(key)
                ? this.sharedArrival(`${this.prefix}${key}`)
                : undefined;
            // An outcome that was complete before THIS caller asked is not an answer
            // to its call, even if the local wait it joined was started in time.
            let checkedFreshness = false;
            const predatesCall = async (isError) => {
                if (!joining || checkedFreshness || attempt >= 5)
                    return false;
                checkedFreshness = true;
                const settled = this.lastSettled.get(key);
                if (settled === undefined)
                    return false;
                if (!isError && this.resultReuseMs > 0 && settled.cacheable !== false)
                    return false;
                // Finished on this pod: compare on the sub-millisecond local clock, so
                // a joiner that arrived just before the end is not sent round again.
                if (!settled.remote)
                    return settled.tick <= calledTick;
                const channel = `${this.prefix}pub:${key}`;
                const deadline = calledAt + this.waitTimeoutMs;
                const position = arrival && await this.waitForRedis(arrival, channel, options?.signal, deadline);
                return !(await this.waitForRedis(this.isFresh(`${this.prefix}${key}`, calledAt, position, settled), channel, options?.signal, deadline));
            };
            // Apply vetoes from every local participant to result reuse, just as
            // the local coalescer does for TTL/SWR. An aborted waiter no longer votes.
            if (activeRule) {
                let rules = this.cacheRules.get(key);
                if (!rules)
                    this.cacheRules.set(key, (rules = new Set()));
                rules.add(activeRule);
            }
            try {
                // Level 1: Coalesce all callers on THIS node first
                const value = await this.localCoalescer.dedupe(key, async (localSignal, ctx) => {
                    // A direct reentrant read is already running inside this pod's
                    // own origin. Reacquiring the same lease would wait for itself.
                    if (ctx.invalidated && this.localExecuting.has(key)) {
                        const nestedSignal = AbortSignal.any([localSignal, this.shutdown.signal]);
                        return fn(nestedSignal);
                    }
                    const task = this.runDistributed(key, fn, localSignal, effectiveRetry, (value) => {
                        if (ctx.invalidated || (this.shouldCacheFn && !this.shouldCacheFn(value, key)))
                            return false;
                        const rules = this.cacheRules.get(key);
                        // An SWR caller may already have received its stale response.
                        if (ctx.revalidating && rule && !rules?.has(activeRule) && !rule(value))
                            return false;
                        if (rules)
                            for (const accepts of rules)
                                if (!accepts(value))
                                    return false;
                        // A predicate can synchronously invalidate or replace this key.
                        return !ctx.invalidated;
                    });
                    this.executions.add(task);
                    try {
                        return await task;
                    }
                    finally {
                        this.executions.delete(task);
                    }
                }, localOptions);
                if (await predatesCall(false))
                    continue;
                if (joining && this.closed)
                    throw this.closedError();
                if (options?.signal?.aborted)
                    throw abortError();
                return value;
            }
            catch (err) {
                if (!options?.signal?.aborted && !this.closed && (await predatesCall(true)))
                    continue;
                if (fallback && !this.closed && !options?.signal?.aborted) {
                    let normalized;
                    try {
                        normalized = err instanceof Error ? err : new Error(safeErrorMessage(err));
                    }
                    catch {
                        normalized = new Error("Unknown error");
                    }
                    return runFallback(fallback, normalized, options?.signal);
                }
                throw err;
            }
            finally {
                if (activeRule) {
                    const rules = this.cacheRules.get(key);
                    rules?.delete(activeRule);
                    if (!rules?.size)
                        this.cacheRules.delete(key);
                }
            }
        }
    }
    /** Remember when the outcome just delivered for `key` was completed (read by local joiners). */
    noteSettled(key, at, remote, outcome, completed = tick()) {
        const entry = {
            at, remote, tick: completed, seq: outcome?.seq, startSeq: outcome?.startSeq, cacheable: outcome?.cacheable,
        };
        this.lastSettled.set(key, entry);
        // Joiners read it in the same turn of the event loop that delivers the outcome
        const timer = setTimeout(() => {
            if (this.lastSettled.get(key) === entry)
                this.lastSettled.delete(key);
        }, 0);
        if (typeof timer === "object" && timer !== null && "unref" in timer) {
            timer.unref();
        }
    }
    /** Use the same sequence-first decision for remote waiters and their local joiners. */
    async isFresh(fullKey, calledAt, arrival, outcome) {
        const { startSeq, seq, at } = outcome;
        const byClock = () => typeof at !== "number" || at > calledAt + this.clockSkewMs;
        if (arrival === undefined || seq === undefined || !Number.isFinite(seq))
            return byClock();
        // Separate pods cannot receive the same INCR. A repeated number, or a
        // counter below the advertised completion, proves it was reset. Do not
        // trust the timestamp of an old result, even on a fast remote clock.
        if (arrival === startSeq || arrival > seq)
            return false;
        if (seq > arrival) {
            const current = await this.readArrivals(fullKey);
            if (current === undefined)
                return byClock();
            if (current < seq)
                return false;
        }
        return true;
    }
    /**
     * A SET-NX-only client cannot clear a finished lock early. Use a fixed
     * set of slots so later pods can still find a running successor after
     * any older lock expires. Checks within each phase run in parallel.
     */
    async fallbackSlot(fullKey, ownKey) {
        const keys = Array.from({ length: 8 }, (_, i) => i === 0 ? `${fullKey}:lock` : `${fullKey}:next:${i}`);
        const owners = await Promise.all(keys.map((key) => this.redis.get(key)));
        const active = await Promise.all(owners.map(async (owner, i) => keys[i] !== ownKey && owner !== null && (await this.redis.get(this.doneKey(fullKey, owner))) === null));
        // After taking a slot, only an active peer can prevent us from running.
        // Before a slot is taken, prefer joining a peer over electing a new one.
        const busy = keys[active.indexOf(true)];
        return busy ?? (ownKey ? undefined : keys[owners.indexOf(null)]);
    }
    /** Level 2: cluster-wide single flight. */
    async runDistributed(key, fn, signal, retryOpts, callShouldCache) {
        if (this.closed)
            throw this.closedError();
        const fullKey = `${this.prefix}${key}`;
        const channel = `${this.prefix}pub:${key}`;
        const baseLockKey = `${fullKey}:lock`;
        const calledAt = Date.now();
        const deadline = calledAt + this.waitTimeoutMs;
        const get = (k) => this.waitForRedis(this.redis.get(k), channel, signal, deadline);
        await this.waitForRedis(this.ensureRenewable(), channel, signal, deadline);
        if (this.closed)
            throw this.closedError();
        // Our place in the order in which callers asked for this key, as Redis saw it
        const arrival = await this.waitForRedis(this.takeArrival(fullKey), channel, signal, deadline);
        if (this.closed)
            throw this.closedError();
        // If takeArrival discovered EVAL is disallowed, verify renewability via fallback.
        if (this.evalDisabled || this.pexpireDisabled) {
            await this.waitForRedis(this.ensureRenewable(), channel, signal, deadline);
            if (this.closed)
                throw this.closedError();
        }
        const usable = async (raw, holder) => {
            const parsed = typeof raw === "string" ? this.parse(raw) : raw ?? undefined;
            if (!parsed || parsed.id !== holder || parsed.type === "abandoned")
                return undefined;
            const fresh = await this.waitForRedis(this.isFresh(fullKey, calledAt, arrival, parsed), channel, signal, deadline);
            return fresh ? parsed : undefined;
        };
        /** Hand a remote pod's outcome to our local callers. */
        const deliver = (outcome) => {
            if (this.closed)
                throw this.closedError();
            if (signal.aborted)
                throw abortError();
            if (outcome.type === "success" && outcome.cacheable === false) {
                // A veto on the elected pod applies to waiting pods' local caches too.
                vetoFlightCache(signal);
            }
            this.noteSettled(key, outcome.at ?? Date.now(), true, outcome);
            return this.unwrap(outcome);
        };
        const buffered = async (subscription, holder) => {
            for (let msg = subscription.poll(); msg !== undefined; msg = subscription.poll()) {
                const outcome = await usable(msg, holder);
                if (outcome)
                    return outcome;
            }
        };
        let lockKey = baseLockKey;
        // The holder we have seen still running. Only such a holder's outcome may
        // be used: it was produced while we were waiting for it.
        let watching;
        let sub;
        if (this.resultReuseMs > 0) {
            const latest = await get(this.latestKey(fullKey));
            if (this.closed)
                throw this.closedError();
            if (latest) {
                const parsed = this.parse(latest);
                if (parsed?.type === "success")
                    return this.unwrap(parsed);
            }
        }
        try {
            while (true) {
                if (this.closed)
                    throw this.closedError();
                if (signal.aborted)
                    throw abortError();
                if (Date.now() >= deadline)
                    throw this.timeoutError(channel);
                if (this.allowNonRenewableLocks && !watching) {
                    const slot = await this.waitForRedis(this.fallbackSlot(fullKey), channel, signal, deadline);
                    if (!slot) {
                        await this.pause(Math.min(this.pollIntervalMs, 100, deadline - Date.now()), signal);
                        continue;
                    }
                    lockKey = slot;
                }
                // Redis can grant the lease before the reply reaches us. Count
                // command latency and every post-grant read against the lease.
                if (Date.now() >= deadline)
                    throw this.timeoutError(channel);
                const flightId = newFlightId();
                const ctx = { fullKey, channel, lockKey, flightId, startSeq: arrival,
                    leaseUntil: tick() + this.lockTimeoutMs };
                const request = this.redis.set(lockKey, flightId, "PX", this.lockTimeoutMs, "NX");
                let acquired;
                try {
                    acquired = await this.waitForRedis(request, channel, signal, deadline, true);
                }
                catch (err) {
                    // A timed-out command can still succeed. Never dispatch that
                    // grant. Release by token when its reply eventually arrives.
                    void request.then((reply) => {
                        if (reply === "OK")
                            this.trackTask(this.abandon(ctx));
                    }, () => { });
                    throw err;
                }
                if (acquired === "OK") {
                    let executing = false;
                    try {
                        if (this.closed)
                            throw this.closedError();
                        if (signal.aborted)
                            throw abortError();
                        if (Date.now() >= deadline)
                            throw this.timeoutError(channel);
                        if (this.allowNonRenewableLocks &&
                            await this.waitForRedis(this.fallbackSlot(fullKey, lockKey), channel, signal, deadline)) {
                            continue;
                        }
                        if (this.resultReuseMs > 0) {
                            const latest = await get(this.latestKey(fullKey));
                            const parsed = latest && this.parse(latest);
                            if (parsed && parsed.type === "success")
                                return this.unwrap(parsed);
                        }
                        if (watching !== undefined) {
                            // A holder stores its outcome before releasing its lock.
                            const outcome = await usable(await get(this.resultKey(fullKey, watching)), watching);
                            if (outcome)
                                return deliver(outcome);
                            watching = undefined;
                        }
                        // A successful SET reply alone cannot establish current
                        // ownership. Even the verification reply can arrive late.
                        if (tick() >= ctx.leaseUntil || (await get(lockKey)) !== flightId || tick() >= ctx.leaseUntil) {
                            continue;
                        }
                        // If the first renewal is already due, refresh atomically
                        // before starting work. Without a script, elect again instead
                        // of extending a possibly different owner's lease.
                        if (tick() >= this.renewAt(ctx)) {
                            const refreshed = await this.waitForRedis(this.extendOwnedLease(ctx), channel, signal, deadline);
                            if (!refreshed || tick() >= this.renewAt(ctx))
                                continue;
                        }
                        if (Date.now() >= deadline)
                            throw this.timeoutError(channel);
                        executing = true;
                    }
                    finally {
                        if (!executing) {
                            const cleanup = this.abandon(ctx);
                            this.trackTask(cleanup);
                            await this.waitForRedis(cleanup, channel, signal, deadline);
                        }
                    }
                    return await this.execute(key, fn, signal, ctx, retryOpts, callShouldCache);
                }
                // Remember the owner before SUBSCRIBE: it may complete and release
                // during the handshake. Re-check its ID and durable outcome afterwards.
                if (!sub) {
                    const observed = await get(lockKey);
                    if (!observed)
                        continue;
                    watching = observed;
                    sub = await this.listen(channel, signal, deadline);
                    const queued = await buffered(sub, observed);
                    if (queued)
                        return deliver(queued);
                }
                const holder = await get(lockKey);
                if (holder !== watching && watching !== undefined) {
                    // The execution we were waiting for is over (lock released or taken
                    // by someone else). Its outcome is what we waited for: use it rather
                    // than running the work again.
                    const outcome = await usable(await get(this.resultKey(fullKey, watching)), watching);
                    if (outcome)
                        return deliver(outcome);
                    watching = undefined;
                }
                if (!holder)
                    continue; // released: go round and take it
                const finished = (await get(this.doneKey(fullKey, holder))) !== null;
                const stored = await get(this.resultKey(fullKey, holder));
                if (stored) {
                    // A first read can already see the result. Its sequence or time
                    // decides whether this caller arrived early enough.
                    const outcome = await usable(stored, holder);
                    if (outcome)
                        return deliver(outcome);
                    watching = undefined;
                }
                if (finished) {
                    // Recover a stale lock in place. Never fork the election onto a
                    // second key when another caller could still acquire the base lock.
                    watching = undefined;
                    if (!this.allowNonRenewableLocks &&
                        !(await this.waitForRedis(this.releaseWithRetry(lockKey, holder), channel, signal, deadline))) {
                        await this.pause(Math.min(this.pollIntervalMs, 100, deadline - Date.now()), signal);
                    }
                    continue;
                }
                if (stored) {
                    // Completed before we arrived and is about to free its lock. Its
                    // outcome predates our call, so do not reuse it: wait for the lock.
                    await this.pause(Math.min(5, this.pollIntervalMs, deadline - Date.now()), signal);
                    continue;
                }
                watching = holder;
                let msg = await sub.next(Math.max(1, Math.min(this.pollIntervalMs, deadline - Date.now())), signal);
                // Drain all locally buffered Pub/Sub messages before re-polling Redis
                while (msg !== undefined) {
                    const parsed = this.parse(msg);
                    if (parsed) {
                        if (parsed.type === "abandoned" && parsed.id === holder) {
                            watching = undefined;
                            break;
                        }
                        if (parsed.id === holder) {
                            const outcome = await usable(parsed, holder);
                            if (outcome)
                                return deliver(outcome);
                        }
                    }
                    if (this.closed)
                        throw this.closedError();
                    if (signal.aborted)
                        throw abortError();
                    msg = sub.poll();
                }
            }
        }
        finally {
            sub?.close();
        }
    }
    /** We won the election: run fn, then tell everyone and free the lock. */
    async execute(key, fn, callerSignal, ctx, retryOpts, callShouldCache) {
        // Every caller may have left while the lock was being taken
        const signal = AbortSignal.any([callerSignal, this.shutdown.signal]);
        if (signal.aborted) {
            await this.abandon(ctx);
            throw this.closed ? this.closedError() : abortError();
        }
        let trial;
        try {
            trial = this.breaker?.acquire() ?? false;
        }
        catch (err) {
            // A local breaker rejection is not a failed execution on the cluster.
            await this.abandon(ctx);
            throw err;
        }
        this.localExecuting.set(key, (this.localExecuting.get(key) ?? 0) + 1);
        let releasedLocal = false;
        const releaseLocal = () => {
            if (releasedLocal)
                return;
            releasedLocal = true;
            const remaining = (this.localExecuting.get(key) ?? 1) - 1;
            if (remaining <= 0)
                this.localExecuting.delete(key);
            else
                this.localExecuting.set(key, remaining);
        };
        const lease = this.keepLease(ctx);
        const ownsLease = async () => {
            if (signal.aborted || lease.isLost())
                return false;
            try {
                return (await this.redis.get(ctx.lockKey)) === ctx.flightId && !lease.isLost();
            }
            catch {
                return false;
            }
        };
        let rejectAbort;
        const cancelled = new Promise((_, reject) => {
            rejectAbort = reject;
        });
        const onAbort = () => {
            this.breaker?.release(trial);
            releaseLocal();
            rejectAbort(this.closed ? this.closedError() : abortError());
        };
        signal.addEventListener("abort", onAbort, { once: true });
        // Our own callers get the outcome the moment fn settles. Telling the other
        // pods and freeing the lock happens afterwards in the background: if it
        // were part of this call, a local caller arriving during those Redis
        // round-trips would be handed a result that finished before it asked.
        let result;
        let work;
        const leaseLost = new Error("RedisDistributedCoalescer: lost lock lease before retry");
        try {
            try {
                let started = false;
                const runOrigin = async () => {
                    if (started && !(await ownsLease()))
                        throw leaseLost;
                    if (signal.aborted)
                        throw abortError();
                    started = true;
                    return fn(signal);
                };
                if (signal.aborted)
                    onAbort();
                // An origin ignoring abort cannot hold a lease after every caller
                // leaves. A late fulfillment or rejection stays local to this race.
                work = retryOpts ? executeWithRetry(runOrigin, {
                    ...retryOpts,
                    retryIf: (err) => err !== leaseLost && (retryOpts.retryIf?.(err) ?? true),
                }, signal) : runOrigin();
                result = await Promise.race([cancelled, work]);
                if (!signal.aborted)
                    this.breaker?.recordSuccess(trial);
            }
            catch (err) {
                if (signal.aborted || err === leaseLost) {
                    this.breaker?.release(trial);
                    await lease.stop();
                    await this.abandon(ctx);
                    // The caller has already detached, but the local maxInflight
                    // slot belongs to the actual worker until settlement or shutdown.
                    if (signal.aborted && work && !this.closed) {
                        const origin = work;
                        await new Promise((resolve) => {
                            const done = () => {
                                this.activeWakers.delete(done);
                                resolve();
                            };
                            this.activeWakers.add(done);
                            void origin.then(done, done);
                        });
                    }
                    if (signal.aborted)
                        throw this.closed ? this.closedError() : abortError();
                    throw err;
                }
                this.breaker?.recordFailure(trial);
                const failedAt = Date.now();
                const seqAtFailure = this.readArrivals(ctx.fullKey);
                const errMessage = safeErrorMessage(err);
                const errName = safeErrorName(err);
                if (!signal.aborted)
                    this.noteSettled(key, failedAt, false);
                const finalize = Promise.all([seqAtFailure, lease.stop(), ownsLease()])
                    .then(([seq, , held]) => callerSignal.aborted || !held
                    ? // Our own callers all left. That is not an outcome of the work, so do
                        // not broadcast it: free the lock and let waiting pods run it themselves.
                        this.abandon(ctx)
                    : this.announceRaw(ctx, JSON.stringify({
                        type: "error",
                        id: ctx.flightId,
                        at: failedAt,
                        startSeq: ctx.startSeq,
                        seq,
                        message: errMessage,
                        name: errName,
                    })))
                    .catch(() => this.abandon(ctx));
                this.trackTask(finalize);
                throw err;
            }
            // Serialize synchronously right when fn() resolves, BEFORE any await or
            // returning result to the caller, so post-return caller mutations cannot
            // corrupt the payload published or stored in Redis for remote pods.
            let serializedData;
            let serializable = true;
            try {
                serializedData = JSON.stringify(result);
                if (result !== undefined && serializedData === undefined) {
                    serializable = false;
                }
            }
            catch {
                serializable = false;
            }
            const finishedAt = Date.now();
            const completed = tick();
            // Asked for right now (not awaited unless resultReuseMs > 0): everyone
            // who arrived up to this point may share the outcome, everyone after must not.
            const seqAtFinish = this.readArrivals(ctx.fullKey);
            const held = ownsLease();
            let cacheable;
            const mayCommit = () => {
                try {
                    cacheable = !signal.aborted && !lease.isLost() && (callShouldCache?.(result, key) ?? true)
                        && !signal.aborted && !lease.isLost();
                }
                catch {
                    cacheable = false;
                }
                if (!cacheable)
                    vetoFlightCache(callerSignal);
                return cacheable;
            };
            let lostDuringWrite = false;
            if (this.cacheLocally || this.resultReuseMs > 0) {
                if (!(await held))
                    vetoFlightCache(callerSignal);
            }
            if (this.resultReuseMs > 0 && serializable && (await held)) {
                const seq = await seqAtFinish;
                if (!signal.aborted && !lease.isLost()) {
                    const latestRaw = encodeSuccessPayload(ctx, finishedAt, seq, serializedData);
                    lostDuringWrite = await this.writeLatest(ctx, latestRaw, seq, finishedAt, mayCommit);
                    if (lostDuringWrite)
                        vetoFlightCache(callerSignal);
                }
            }
            if (signal.aborted) {
                await lease.stop();
                await this.abandon(ctx);
                throw this.closed ? this.closedError() : abortError();
            }
            // Even without :latest, a waiting pod may have a local TTL cache.
            if (serializable && cacheable === undefined)
                mayCommit();
            // With cluster reuse enabled, callers can still join and veto the
            // pending :latest write. Without reuse the origin tick is final.
            this.noteSettled(key, finishedAt, false, { cacheable }, this.resultReuseMs ? tick() : completed);
            const finalize = Promise.all([seqAtFinish, lease.stop(), held])
                .then(([seq, , held]) => {
                if (callerSignal.aborted || !held || lostDuringWrite || lease.isLost())
                    return this.abandon(ctx);
                const raw = serializable
                    ? encodeSuccessPayload(ctx, finishedAt, seq, serializedData, cacheable)
                    : JSON.stringify({
                        type: "error",
                        id: ctx.flightId,
                        at: finishedAt,
                        startSeq: ctx.startSeq,
                        seq,
                        message: "RedisDistributedCoalescer: result is not JSON-serialisable and cannot be shared across pods",
                    });
                return this.announceRaw(ctx, raw);
            })
                .catch(() => this.abandon(ctx));
            this.trackTask(finalize);
            return result;
        }
        finally {
            signal.removeEventListener("abort", onAbort);
            releaseLocal();
        }
    }
    isOlderThan(seq, at, existing) {
        if (!existing || existing.type === "abandoned")
            return false;
        if (typeof seq === "number" &&
            typeof existing.seq === "number" &&
            Number.isFinite(existing.seq)) {
            if (seq !== existing.seq)
                return seq < existing.seq;
        }
        if (typeof existing.at === "number" && at < existing.at) {
            return true;
        }
        return false;
    }
    /**
     * Write only if our lease and the value checked for freshness are unchanged.
     * Returns true on a detected loss of ownership. Reuse is best-effort.
     */
    async writeLatest(ctx, raw, seq, at, mayCommit) {
        const key = this.latestKey(ctx.fullKey);
        try {
            const previous = await this.redis.get(key);
            if (previous && this.isOlderThan(seq, at, this.parse(previous)))
                return false;
            if (this.canUseEval()) {
                if (!mayCommit())
                    return false;
                try {
                    const outcome = await this.redis.eval(WRITE_LATEST_SCRIPT, 2, ctx.lockKey, key, ctx.flightId, previous === null ? "NX" : "XX", previous ?? "", raw, String(this.resultReuseMs));
                    return Number(outcome) === 0;
                }
                catch (err) {
                    // On a Redis Cluster these keys require the same hash tag to run
                    // atomically. Keep single-key scripts enabled on CROSSSLOT.
                    if (isEvalUnsupportedError(err))
                        this.disableEval();
                    else if (!/\bCROSSSLOT\b/i.test(safeErrorMessage(err)))
                        throw err;
                }
            }
            // Without Lua a compare and set cannot be atomic. Never overwrite a
            // value that won an NX race, and re-check ownership just before SET.
            if (await this.redis.get(ctx.lockKey) !== ctx.flightId)
                return true;
            if (!mayCommit())
                return false;
            if (previous === null)
                await this.redis.set(key, raw, "PX", this.resultReuseMs, "NX");
            else
                await this.redis.set(key, raw, "PX", this.resultReuseMs, "XX");
        }
        catch {
            // Redis unavailable: no reuse.
        }
        return false;
    }
    renewAt(ctx) {
        return ctx.leaseUntil - this.lockTimeoutMs + Math.max(1, Math.floor(this.lockTimeoutMs / 3));
    }
    /** Undefined means no atomic extension is available. False means the token did not match. */
    async extendOwnedLease(ctx) {
        if (!this.canUseEval())
            return undefined;
        const until = tick() + this.lockTimeoutMs;
        try {
            const res = await this.redis.eval(RENEW_SCRIPT, 1, ctx.lockKey, ctx.flightId, String(this.lockTimeoutMs));
            if (Number(res) !== 1)
                return false;
            ctx.leaseUntil = until;
            return true;
        }
        catch (err) {
            if (!isEvalUnsupportedError(err))
                throw err;
            this.disableEval();
            return undefined;
        }
    }
    /**
     * Extend the lock lease while fn is running using non-stacking recursive timers,
     * tracking lease loss so a zombie executor cannot poison `:latest`.
     */
    keepLease(ctx) {
        const { fullKey, lockKey, flightId } = ctx;
        const startedAt = Date.now();
        const intervalMs = clampTimerMs(Math.max(1, Math.floor(this.lockTimeoutMs / 3)));
        let stopped = false;
        let leaseLost = false;
        let timer;
        let inFlight = Promise.resolve();
        const renewSingleLock = async (targetKey) => {
            const extended = await this.extendOwnedLease(ctx);
            if (extended !== undefined)
                return extended;
            if (stopped)
                return true;
            if ((await this.redis.get(targetKey)) !== flightId) {
                return false;
            }
            if (stopped)
                return true;
            if (tick() >= ctx.leaseUntil)
                return false;
            if (this.canUsePexpire()) {
                try {
                    const until = tick() + this.lockTimeoutMs;
                    const res = await this.redis.pexpire(targetKey, this.lockTimeoutMs);
                    if (Number(res) !== 1)
                        return false;
                    ctx.leaseUntil = until;
                    return true;
                }
                catch (err) {
                    if (!isCommandUnsupportedError(err))
                        throw err;
                    this.disablePexpire();
                    // Fall through to SET ... XX
                }
            }
            if (stopped)
                return true;
            if (tick() >= ctx.leaseUntil)
                return false;
            const until = tick() + this.lockTimeoutMs;
            const setRes = await this.redis.set(targetKey, flightId, "PX", this.lockTimeoutMs, "XX");
            if (setRes === "OK")
                ctx.leaseUntil = until;
            // An explicitly nonrenewable lease remains valid until its original
            // expiry. A failed extension alone does not mean ownership changed.
            return setRes === "OK" ||
                (this.allowNonRenewableLocks && (await this.redis.get(targetKey)) === flightId);
        };
        const renew = async () => {
            if (stopped || this.closed)
                return;
            if (Date.now() - startedAt > this.maxLockHoldMs) {
                leaseLost = true;
                stopped = true;
                return;
            }
            try {
                const renewed = await renewSingleLock(lockKey);
                if (!renewed) {
                    leaseLost = true;
                    stopped = true;
                    return;
                }
                // Keep the arrival counter alive across long executions
                if (!stopped && this.canUsePexpire()) {
                    void Promise.resolve(this.redis.pexpire(this.arrivalKey(fullKey), this.arrivalCounterTtlMs)).catch(() => { });
                }
            }
            catch {
                // A missed renewal due to transient error is retried on the next tick
            }
        };
        const schedule = (delay) => {
            if (stopped || this.closed)
                return;
            timer = setTimeout(() => {
                timer = undefined;
                if (stopped || this.closed)
                    return;
                const next = tick() + intervalMs;
                inFlight = renew().finally(() => {
                    if (!stopped && !this.closed)
                        schedule(next - tick());
                });
            }, clampTimerMs(Math.max(1, delay)));
            if (typeof timer === "object" && timer !== null && "unref" in timer) {
                timer.unref();
            }
        };
        const stop = () => {
            stopped = true;
            if (timer !== undefined) {
                clearTimeout(timer);
                timer = undefined;
            }
            return inFlight;
        };
        schedule(this.renewAt(ctx) - tick());
        return { stop, isLost: () => leaseLost || Date.now() - startedAt >= this.maxLockHoldMs };
    }
    /**
     * Make sure the lock can be renewed while fn runs. Only successful probes are
     * cached so transient transport errors or GC pauses do not brick the instance.
     */
    ensureRenewable() {
        if (this.allowNonRenewableLocks)
            return Promise.resolve();
        if (this.canUseEval() || this.canUsePexpire())
            return Promise.resolve();
        if (!this.capability) {
            let check;
            check = (async () => {
                // Publish the shared probe before calling adapters that may throw synchronously.
                await Promise.resolve();
                const probe = `${this.prefix}__probe:${newFlightId()}`;
                let created;
                let replaced;
                try {
                    created = await this.redis.set(probe, "1", "PX", 10_000, "NX");
                    replaced = await this.redis.set(probe, "2", "PX", 1, "XX");
                }
                catch (err) {
                    if (this.capability === check)
                        this.capability = undefined;
                    throw err;
                }
                if (created !== "OK" || replaced !== "OK") {
                    if (this.capability === check)
                        this.capability = undefined;
                    const evalReason = this.evalDisabled ? "eval was disallowed by Redis" : "it has no eval";
                    throw new Error(`RedisDistributedCoalescer: this Redis client cannot renew a lock (${evalReason} or pexpire, ` +
                        'and its set() does not honour "XX"), so a slow fn could be executed by two pods at once. ' +
                        "Provide one of those, or pass allowNonRenewableLocks: true to accept that.");
                }
            })();
            this.capability = check;
            // A failed check is reported to every caller, not once as an unhandled rejection
            check.catch(() => { });
            return check;
        }
        return this.capability;
    }
    arrivalKey(fullKey) {
        return `${fullKey}:seq`;
    }
    /**
     * Take the next arrival number for a key. Undefined when the client offers
     * no way to count (needs `eval`, or `incr` + `pexpire`) or Redis fails: the
     * time-based check then stands alone.
     */
    async takeArrival(fullKey) {
        const counter = this.arrivalKey(fullKey);
        // A reset to zero could reproduce the last flight's entire sequence
        // interval before its announcement arrives. Start new counters in a
        // random range, leaving headroom for exact integer increments in Lua/JS.
        // SET NX preserves existing counters, including those from older clients.
        const seed = String(2 ** 48 + Math.floor(Math.random() * 2 ** 48));
        try {
            if (this.canUseEval()) {
                try {
                    const res = await this.redis.eval(ARRIVAL_SCRIPT, 1, counter, String(this.arrivalCounterTtlMs), seed);
                    return parsePositiveArrival(res);
                }
                catch (err) {
                    if (!isEvalUnsupportedError(err))
                        throw err;
                    this.disableEval();
                    // Fall through in the same call to incr + pexpire
                }
            }
            if (typeof this.redis.incr === "function" && this.canUsePexpire()) {
                // INCR creates a persistent key if absent. Give it a TTL first so
                // even a disconnect between the non-Lua commands normally leaves a
                // bounded key. Only trust the sequence if expiration succeeded.
                await this.redis.set(counter, seed, "PX", this.arrivalCounterTtlMs, "NX");
                const res = await this.redis.incr(counter);
                try {
                    const renewed = await this.redis.pexpire(counter, this.arrivalCounterTtlMs);
                    if (Number(renewed) === 0)
                        return undefined;
                }
                catch (err) {
                    if (isCommandUnsupportedError(err))
                        this.disablePexpire();
                    return undefined;
                }
                return parsePositiveArrival(res);
            }
        }
        catch {
            // fall through
        }
        return undefined;
    }
    arrivalBatches = new Map();
    /**
     * An arrival number for a caller joining a wait on this pod. Joiners that
     * arrive together share one Redis round-trip: the number is always taken
     * AFTER everyone sharing it has arrived (a later number is safe, an earlier
     * one would not be), and at most one request per key is on the wire.
     */
    sharedArrival(fullKey) {
        let batch = this.arrivalBatches.get(fullKey);
        if (!batch)
            this.arrivalBatches.set(fullKey, (batch = {}));
        if (batch.next)
            return batch.next;
        const state = batch;
        const next = (state.busy ?? Promise.resolve()).then(() => {
            state.next = undefined; // whoever arrives from here on needs a later number
            const taken = this.takeArrival(fullKey);
            const busy = taken.then(() => { }, () => { });
            state.busy = busy;
            void busy.then(() => {
                if (state.busy === busy)
                    state.busy = undefined;
                if (!state.next && !state.busy && this.arrivalBatches.get(fullKey) === state) {
                    this.arrivalBatches.delete(fullKey);
                }
            });
            return taken;
        });
        state.next = next;
        return next;
    }
    /** The number of the latest arrival so far (undefined when not counting or expired). */
    async readArrivals(fullKey) {
        const canCount = this.canUseEval() ||
            (typeof this.redis.incr === "function" && this.canUsePexpire());
        if (!canCount)
            return undefined;
        try {
            const raw = await this.redis.get(this.arrivalKey(fullKey));
            if (raw === null)
                return undefined;
            const n = Number(raw);
            return Number.isFinite(n) && n > 0 ? n : undefined;
        }
        catch {
            return undefined;
        }
    }
    /** Give up an execution without an outcome and wake waiting pods immediately. Never throws. */
    async abandon(ctx) {
        if (!(await this.releaseWithRetry(ctx.lockKey, ctx.flightId, ctx.leaseUntil))) {
            try {
                await this.redis.set(this.doneKey(ctx.fullKey, ctx.flightId), "1", "PX", this.lockTimeoutMs, "NX");
            }
            catch {
                // ignore
            }
        }
        if (ctx.channel) {
            try {
                await this.redis.publish(ctx.channel, JSON.stringify({ type: "abandoned", id: ctx.flightId }));
            }
            catch {
                // ignore
            }
        }
    }
    /** Best effort: store an already-serialized outcome, release the lock, then publish it. Never throws. */
    async announceRaw(ctx, raw) {
        try {
            await this.redis.set(this.resultKey(ctx.fullKey, ctx.flightId), raw, "PX", this.resultTtlMs, "NX");
        }
        catch {
            // ignore
        }
        // Free the lock BEFORE telling anyone: a caller arriving from now on
        // starts a fresh execution instead of picking up this finished one.
        // Waiting pods find the stored outcome whether or not they see the publish.
        if (!(await this.releaseWithRetry(ctx.lockKey, ctx.flightId, ctx.leaseUntil))) {
            // Could not delete the lock: leave a marker for as long as the lock can
            // live, so waiting pods can tell "still running" from "finished".
            try {
                await this.redis.set(this.doneKey(ctx.fullKey, ctx.flightId), "1", "PX", this.lockTimeoutMs, "NX");
            }
            catch {
                // ignore
            }
        }
        try {
            await this.redis.publish(ctx.channel, raw);
        }
        catch {
            // ignore
        }
    }
    async releaseWithRetry(lockKey, flightId, leaseUntil) {
        if (await this.release(lockKey, flightId, leaseUntil))
            return true;
        if (this.closed)
            return false;
        return this.release(lockKey, flightId, leaseUntil);
    }
    /** Release the lock if we still own it. Returns false when it could not be released. */
    async release(lockKey, flightId, leaseUntil = Infinity) {
        try {
            if (this.canUseEval()) {
                try {
                    await this.redis.eval(RELEASE_SCRIPT, 1, lockKey, flightId);
                    return true;
                }
                catch (err) {
                    if (!isEvalUnsupportedError(err))
                        throw err;
                    this.disableEval();
                    // Fall through in the same call to get + del / SET ... XX
                }
            }
            // Discard stale reads before any non-atomic write. A peer cleaning
            // up a done marker knows no grant time, so bound the GET age too.
            // Ownership can still change between this check and the write.
            const validUntil = Math.min(leaseUntil, tick() + this.lockTimeoutMs / 3);
            if ((await this.redis.get(lockKey)) !== flightId) {
                return true; // no longer ours: nothing to release
            }
            if (tick() >= validUntil)
                return false;
            if (typeof this.redis.del === "function") {
                try {
                    await this.redis.del(lockKey);
                    return true;
                }
                catch (err) {
                    if (!isCommandUnsupportedError(err))
                        throw err;
                    if (await this.redis.get(lockKey) !== flightId)
                        return true;
                }
            }
            // Plain SET can release too: overwrite our own lock with a 1 ms expiry.
            if (tick() >= validUntil)
                return false;
            if ((await this.redis.set(lockKey, flightId, "PX", 1, "XX")) === "OK")
                return true;
            if (this.canUsePexpire() && (await this.redis.get(lockKey)) === flightId) {
                if (tick() >= validUntil)
                    return false;
                await this.redis.pexpire(lockKey, 1);
                return true;
            }
        }
        catch {
            // fall through
        }
        return false;
    }
    resultKey(fullKey, flightId) {
        return `${fullKey}:result:${flightId}`;
    }
    latestKey(fullKey) {
        return `${fullKey}:latest`;
    }
    doneKey(fullKey, flightId) {
        return `${fullKey}:done:${flightId}`;
    }
    /** Sleep, unless the caller aborts first. */
    pause(ms, signal) {
        return new Promise((resolve, reject) => {
            if (signal.aborted)
                return reject(abortError());
            const onAbort = () => {
                clearTimeout(timer);
                reject(abortError());
            };
            const timer = setTimeout(() => {
                signal.removeEventListener("abort", onAbort);
                resolve();
            }, clampTimerMs(ms));
            signal.addEventListener("abort", onAbort, { once: true });
        });
    }
    closedError() {
        return new Error("RedisDistributedCoalescer: coalescer has been closed");
    }
    timeoutError(channel) {
        return new Error(`RedisDistributedCoalescer: timed out after ${this.waitTimeoutMs}ms waiting for remote pod on "${channel}"`);
    }
    /** Returns undefined for anything that is not one of our payloads. */
    parse(raw) {
        try {
            const parsed = JSON.parse(raw);
            if (parsed &&
                (parsed.type === "success" ||
                    parsed.type === "error" ||
                    (parsed.type === "abandoned" && typeof parsed.id === "string"))) {
                return parsed;
            }
        }
        catch {
            // not ours
        }
        return undefined;
    }
    unwrap(parsed) {
        if (parsed.type === "success") {
            return parsed.data;
        }
        const err = new Error(parsed.message);
        if (parsed.name)
            err.name = parsed.name;
        throw err;
    }
    attachMessageListener() {
        if (this.messageListenerAttached)
            return;
        this.messageListenerAttached = true;
        this.subRedis.on("message", this.onAnyMessage);
    }
    detachMessageListener() {
        if (!this.messageListenerAttached)
            return;
        this.messageListenerAttached = false;
        try {
            this.subRedis.removeListener("message", this.onAnyMessage);
        }
        catch {
            // ignore
        }
    }
    triggerUnsubscribe(channel, state) {
        if (!state.subscribed || state.unsubscribing)
            return;
        state.subscribed = false;
        let rawPromise;
        try {
            rawPromise = Promise.resolve(this.subRedis.unsubscribe(channel));
        }
        catch {
            rawPromise = Promise.resolve();
        }
        const unsub = rawPromise
            .then(() => { }, () => { })
            .finally(() => {
            if (state.unsubscribing === unsub)
                state.unsubscribing = undefined;
            if (state.refs <= 0 &&
                !state.subscribed &&
                !state.subscribing &&
                !state.unsubscribing &&
                this.channels.get(channel) === state) {
                this.channels.delete(channel);
            }
        });
        state.unsubscribing = unsub;
    }
    /** Bound election, subscription and polling by the same wait deadline. */
    waitForRedis(request, channel, signal, deadline, drainOnClose = false) {
        if (!signal && deadline === undefined)
            return request;
        return new Promise((resolve, reject) => {
            let settled = false;
            let timer;
            const finish = (cb) => {
                if (settled)
                    return;
                settled = true;
                if (timer !== undefined)
                    clearTimeout(timer);
                signal?.removeEventListener("abort", onAbort);
                this.activeWakers.delete(onClose);
                cb();
            };
            const onAbort = () => finish(() => reject(abortError()));
            const onClose = () => finish(() => reject(this.closedError()));
            const onTimeout = () => finish(() => reject(this.timeoutError(channel)));
            request.then((value) => finish(() => resolve(value)), (err) => finish(() => reject(err)));
            if (signal?.aborted)
                return onAbort();
            if (this.closed)
                return onClose();
            // Drain a pending SET until its deadline on shutdown so close()
            // can release an acknowledged grant before returning.
            if (!drainOnClose)
                this.activeWakers.add(onClose);
            signal?.addEventListener("abort", onAbort, { once: true });
            if (deadline !== undefined) {
                const remaining = deadline - Date.now();
                if (remaining <= 0)
                    return onTimeout();
                timer = setTimeout(onTimeout, clampTimerMs(remaining));
            }
        });
    }
    /**
     * Subscribe to a channel (ref-counted: calls `subRedis.subscribe(channel)`
     * only on `refs: 0 -> 1` and `unsubscribe(channel)` on `1 -> 0`, serializing
     * concurrent subscribe/unsubscribe transitions cleanly).
     */
    async listen(channel, signal, deadline) {
        if (this.closed) {
            throw this.closedError();
        }
        if (signal?.aborted) {
            throw abortError();
        }
        if (deadline !== undefined && Date.now() > deadline) {
            throw this.timeoutError(channel);
        }
        const queue = [];
        let wake = null;
        let closed = false;
        const onMessage = (message) => {
            queue.push(message);
            wake?.();
        };
        const close = () => {
            if (closed)
                return;
            closed = true;
            const handlers = this.channelHandlers.get(channel);
            handlers?.delete(onMessage);
            if (handlers?.size === 0)
                this.channelHandlers.delete(channel);
            if (this.channelHandlers.size === 0)
                this.detachMessageListener();
            const state = this.channels.get(channel);
            if (!state)
                return;
            state.refs = Math.max(0, state.refs - 1);
            if (state.refs === 0) {
                if (state.subscribed && !state.subscribing) {
                    this.triggerUnsubscribe(channel, state);
                }
                else if (!state.subscribed &&
                    !state.subscribing &&
                    !state.unsubscribing &&
                    this.channels.get(channel) === state) {
                    this.channels.delete(channel);
                }
            }
        };
        if (this.channelHandlers.size === 0)
            this.attachMessageListener();
        let handlers = this.channelHandlers.get(channel);
        if (!handlers)
            this.channelHandlers.set(channel, (handlers = new Set()));
        handlers.add(onMessage);
        let state = this.channels.get(channel);
        if (!state) {
            state = { refs: 0, subscribed: false };
            this.channels.set(channel, state);
        }
        state.refs++;
        let subPromise;
        if (state.subscribed && !state.unsubscribing) {
            subPromise = Promise.resolve();
        }
        else if (state.subscribing) {
            subPromise = state.subscribing;
        }
        else {
            const target = state;
            const prevUnsub = target.unsubscribing;
            let attemptDone = false;
            let attempt;
            attempt = (async () => {
                if (prevUnsub) {
                    await prevUnsub;
                    if (target.refs <= 0 || this.closed) {
                        attemptDone = true;
                        if (target.subscribing === attempt)
                            target.subscribing = undefined;
                        if (target.refs <= 0 &&
                            !target.subscribed &&
                            !target.unsubscribing &&
                            this.channels.get(channel) === target) {
                            this.channels.delete(channel);
                        }
                        return;
                    }
                }
                try {
                    await this.subRedis.subscribe(channel);
                    target.subscribed = true;
                }
                finally {
                    attemptDone = true;
                    if (target.subscribing === attempt)
                        target.subscribing = undefined;
                    if (!target.subscribed && !target.refs && !target.unsubscribing && this.channels.get(channel) === target) {
                        this.channels.delete(channel);
                    }
                }
                if (target.refs <= 0 || this.closed) {
                    this.triggerUnsubscribe(channel, target);
                }
            })();
            attempt.catch(() => { });
            if (!attemptDone)
                target.subscribing = attempt;
            subPromise = attempt;
        }
        try {
            await this.waitForRedis(subPromise, channel, signal, deadline);
        }
        catch (err) {
            close();
            throw err;
        }
        if (this.closed) {
            close();
            throw this.closedError();
        }
        return {
            close,
            poll: () => (queue.length > 0 ? queue.shift() : undefined),
            next: (ms, sig) => new Promise((resolve, reject) => {
                if (sig?.aborted)
                    return reject(abortError());
                if (this.closed)
                    return reject(this.closedError());
                if (queue.length > 0)
                    return resolve(queue.shift());
                const finish = (settle) => {
                    clearTimeout(timer);
                    sig?.removeEventListener("abort", onAbort);
                    this.activeWakers.delete(onClose);
                    wake = null;
                    settle();
                };
                const timer = setTimeout(() => finish(() => resolve(undefined)), clampTimerMs(ms));
                const onAbort = () => finish(() => reject(abortError()));
                const onClose = () => finish(() => reject(this.closedError()));
                wake = () => finish(() => resolve(queue.shift()));
                this.activeWakers.add(onClose);
                sig?.addEventListener("abort", onAbort, { once: true });
            }),
        };
    }
    /**
     * Cleanly stop active lease renewals, drain pending background announcements,
     * invalidate local cache, unsubscribe active channels, detach Pub/Sub listeners,
     * and close an internally duplicated subscriber connection (never closes a
     * user-supplied `redis` or `subscriberRedis`). Idempotent.
     */
    async close() {
        if (this.closePromise)
            return this.closePromise;
        this.closePromise = (async () => {
            this.closed = true;
            this.channelHandlers.clear();
            this.detachMessageListener();
            for (const wake of Array.from(this.activeWakers))
                wake();
            this.activeWakers.clear();
            this.shutdown.abort();
            await Promise.allSettled(this.executions);
            if (this.pendingTasks.size > 0) {
                await Promise.all(Array.from(this.pendingTasks));
            }
            this.localCoalescer.invalidate();
            const pendingSubs = [];
            for (const state of this.channels.values()) {
                // A timed-out listener has already detached. Its late SUBSCRIBE
                // acknowledgement will triggerUnsubscribe without blocking close.
                if (state.refs && state.subscribing)
                    pendingSubs.push(state.subscribing.catch(() => { }));
                state.refs = 0;
            }
            if (pendingSubs.length > 0)
                await Promise.all(pendingSubs);
            const pendingUnsubs = [];
            for (const [channel, state] of Array.from(this.channels.entries())) {
                state.refs = 0;
                if (state.subscribed)
                    this.triggerUnsubscribe(channel, state);
                if (state.unsubscribing)
                    pendingUnsubs.push(state.unsubscribing.catch(() => { }));
            }
            if (pendingUnsubs.length > 0)
                await Promise.all(pendingUnsubs);
            this.channels.clear();
            this.lastSettled.clear();
            this.detachMessageListener();
            if (this.ownsSubRedis) {
                const safeCall = async (fn) => {
                    try {
                        await fn();
                    }
                    catch {
                        // ignore close/disconnect errors
                    }
                };
                if (typeof this.subRedis.quit === "function") {
                    try {
                        await this.subRedis.quit();
                    }
                    catch {
                        if (typeof this.subRedis.close === "function") {
                            await safeCall(() => this.subRedis.close());
                        }
                        else if (typeof this.subRedis.disconnect === "function") {
                            await safeCall(() => this.subRedis.disconnect());
                        }
                    }
                }
                else if (typeof this.subRedis.close === "function") {
                    await safeCall(() => this.subRedis.close());
                }
                else if (typeof this.subRedis.disconnect === "function") {
                    await safeCall(() => this.subRedis.disconnect());
                }
                if (this.subErrorListenerAttached && typeof this.subRedis.removeListener === "function") {
                    this.subErrorListenerAttached = false;
                    try {
                        this.subRedis.removeListener("error", this.subErrorHandler);
                    }
                    catch {
                        // ignore
                    }
                }
            }
        })();
        return this.closePromise;
    }
    getLocalCoalescer() {
        return this.localCoalescer;
    }
}
