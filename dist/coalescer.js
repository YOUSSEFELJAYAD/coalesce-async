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
import { CircuitBreaker } from "./circuit-breaker.js";
import { executeWithRetry } from "./retry.js";
import { MetricsCollector } from "./metrics.js";
import { notifyObserver, runFallback } from "./internal.js";
import { Batcher } from "./batcher.js";
import { LruCache } from "./lru.js";
import { StreamFlight, validateStreamOptions } from "./stream-multiplexer.js";
// A rejection can propagate through an enclosing flight on the same coalescer.
// Classify it only at the key where admission failed, without retaining the owner.
const localRejections = new WeakMap();
export function isLocalRejectionFor(err, owner, key) {
    if (err === null || typeof err !== "object")
        return false;
    const tag = localRejections.get(err);
    return tag?.key === key && tag.owner.deref() === owner;
}
// A distributed executor may learn that its result must not enter the local
// cache. Scope that veto to the execution, so it cannot evict another value
// primed under the same key while Redis was responding.
const cacheVetoes = new WeakSet();
/** @internal The signal must be the one supplied to the shared origin. */
export function vetoFlightCache(signal) {
    cacheVetoes.add(signal);
}
/** setTimeout fires immediately for delays above 2^31-1 ms. */
const MAX_TIMER_MS = 2 ** 31 - 1;
function abortError() {
    return new DOMException("The operation was aborted.", "AbortError");
}
/** Match anchored literal parts from left to right without backtracking. */
function compileGlob(pattern) {
    if (!pattern.includes("*"))
        return (key) => key === pattern;
    const parts = pattern.split("*");
    const prefix = parts.shift();
    const suffix = parts.pop();
    const middle = parts.filter(Boolean);
    return (key) => {
        if (!key.startsWith(prefix) || !key.endsWith(suffix))
            return false;
        let cursor = prefix.length;
        const end = key.length - suffix.length;
        for (const part of middle) {
            const index = key.indexOf(part, cursor);
            if (index < 0)
                return false;
            cursor = index + part.length;
        }
        return cursor <= end;
    };
}
/**
 * Without any async context: the execution whose function is being called
 * right now. It covers nested calls made before that function first awaits.
 */
let syncFrame;
/**
 * Async call-chain tracking, used to recognise re-entrant calls (a read or
 * mutation of a key started from inside a read or mutation of the same key)
 * that would otherwise wait on themselves forever. Uses `AsyncLocalStorage`
 * (when `process.getBuiltinModule("node:async_hooks")` is available) or
 * TC39 `AsyncContext.Variable` where present; elsewhere pass `asyncContext`
 * to the Coalescer, or use the handle given to your function.
 */
const asyncContext = (() => {
    try {
        const proc = globalThis.process;
        const hooks = proc?.getBuiltinModule?.("node:async_hooks");
        if (hooks)
            return new hooks.AsyncLocalStorage();
        // The TC39 AsyncContext proposal, where a runtime ships it
        const Variable = globalThis.AsyncContext?.Variable;
        if (Variable) {
            const variable = new Variable();
            return { getStore: () => variable.get(), run: (store, fn) => variable.run(store, fn) };
        }
        return undefined;
    }
    catch {
        return undefined;
    }
})();
/**
 * Waits that should look at the wait graph again. Most cycles are noticed by
 * the call that would close them, before it starts waiting. An edge that
 * appears later (a call that is only awaited some time after it was made, a
 * caller leaving the queue) can close a cycle among calls that are ALREADY
 * waiting: those are woken to re-examine, and step out if they are now part
 * of a circle.
 */
function wakeWaiters(root) {
    // A cycle created by an edge from root can only contain nodes reachable
    // from it. The graph can cross coalescers, but independent calls stay asleep.
    const seen = new Set();
    const stack = [root];
    while (stack.length) {
        const frame = stack.pop();
        if (seen.has(frame))
            continue;
        seen.add(frame);
        if (frame.rechecks)
            for (const wake of frame.rechecks)
                wake();
        if (frame.waits)
            for (const next of frame.waits.keys())
                stack.push(next);
    }
}
const targetListeners = new WeakMap();
function listenersFor(target) {
    const known = targetListeners.get(target);
    if (known !== undefined)
        return known;
    const listeners = new Set();
    targetListeners.set(target, listeners);
    const notify = () => {
        targetListeners.set(target, null);
        for (const wake of listeners)
            wake();
        listeners.clear();
    };
    target.then(notify, notify);
    return listeners;
}
/**
 * Wait for settlement (regardless of outcome), or return false if a new
 * dependency requires a cycle check. Only nested calls can close cycles.
 * joinFlight reads the actual result from the original promise afterwards.
 */
function settledOrRecheck(target, from, signal) {
    if (signal?.aborted)
        return Promise.reject(abortError());
    const pending = (Array.isArray(target) ? target : [target])
        .map(listenersFor)
        .filter((set) => set !== null);
    if (pending.length === 0)
        return Promise.resolve(true);
    return new Promise((resolve, reject) => {
        let remaining = pending.length;
        const cleanup = () => {
            for (const listeners of pending)
                listeners.delete(onDone);
            from?.rechecks?.delete(onRecheck);
            signal?.removeEventListener("abort", onAbort);
        };
        const onDone = () => {
            if (--remaining === 0) {
                cleanup();
                resolve(true);
            }
        };
        const onRecheck = () => {
            cleanup();
            resolve(false);
        };
        const onAbort = () => {
            cleanup();
            reject(abortError());
        };
        for (const listeners of pending)
            listeners.add(onDone);
        if (from)
            (from.rechecks ??= new Set()).add(onRecheck);
        signal?.addEventListener("abort", onAbort, { once: true });
    });
}
/**
 * Mutations are the last to step out of a circle: when woken, they first let
 * the reads involved re-examine and leave (which usually dissolves it), and
 * only then look for themselves.
 */
function afterOthersRechecked() {
    return new Promise((resolve) => setTimeout(resolve, 0));
}
/** Still running: its function is, or (for a mutation) nested mutations it started are. */
function isLive(f) {
    return (f.active ?? 0) > 0 || (f.children !== undefined && f.children.size > 0);
}
/** Marks the node that stands for one nested call (never matches a real execution). */
const CALL = {};
/**
 * A promise that reports when somebody starts waiting for it (`await`,
 * `.then`, `Promise.all`, returning it from an async function, ...).
 */
class ObservedPromise extends Promise {
    // Promises derived from this one are ordinary promises
    static get [Symbol.species]() {
        return Promise;
    }
    onObserve;
    then(onFulfilled, onRejected) {
        const derived = super.then(onFulfilled, onRejected);
        if (typeof onFulfilled === "function") {
            // Someone wants the result: `await`, `.then(f)`, `Promise.all`, ...
            this.onObserve?.();
            return derived;
        }
        // Only an error handler (`.catch(h)`). That alone is not waiting, but the
        // promise it returns may be awaited (`await call().catch(h)`): watch that
        // one instead.
        const watched = new ObservedPromise((resolve, reject) => {
            derived.then(resolve, reject);
        });
        watched.onObserve = () => this.onObserve?.();
        return watched;
    }
}
const OBSERVE_TURNS = 4;
function toError(err) {
    try {
        if (err instanceof Error)
            return err;
        return new Error(String(err));
    }
    catch {
        return new Error("Unknown error");
    }
}
function mergeTags(a, b) {
    if (!b || b.length === 0)
        return a;
    if (!a || a.length === 0)
        return b.slice();
    return Array.from(new Set([...a, ...b]));
}
export class Coalescer {
    inflight = new Map();
    /** Abandoned flights leave the joinable map immediately but still occupy capacity. */
    activeExecutions = 0;
    cache;
    queue = [];
    queuedByKey = new Map();
    queuedCount = 0;
    streamInflight = new Map();
    mutationBarriers = new Map();
    /** The mutation behind each barrier, and the execution behind each running read. */
    barrierFrames = new WeakMap();
    /** The barrier each barrier was queued behind, and which barriers are down again. */
    barrierBefore = new WeakMap();
    releasedBarriers = new WeakSet();
    /** Per key: the last mutation that ran ahead of a queued one (they still take turns). */
    runAhead = new Map();
    readFrames = new WeakMap();
    context;
    /** Every execution still running per key, including ones whose callers all left. */
    running = new Map();
    tagToKeys = new Map();
    keyToTags = new Map();
    metrics = new MetricsCollector();
    circuitBreaker;
    maxInflight;
    overflow;
    maxQueueSize;
    queueTimeoutMs;
    ttl;
    swr;
    cacheDisabled;
    retryOpts;
    shouldCache;
    onCoalesce;
    onSettle;
    onExpire;
    onRevalidate;
    constructor(opts = {}) {
        this.context = opts.asyncContext ?? asyncContext;
        const rawMaxInflight = opts.maxInflight ?? Infinity;
        this.maxInflight = Number.isNaN(rawMaxInflight) ? Infinity : Math.max(0, Math.floor(rawMaxInflight));
        this.overflow = opts.overflow ?? "reject";
        const rawMaxQueue = opts.maxQueueSize ?? 100;
        this.maxQueueSize = Number.isNaN(rawMaxQueue) ? 100 : Math.max(0, Math.floor(rawMaxQueue));
        const rawQueueTimeout = opts.queueTimeoutMs ?? 10_000;
        this.queueTimeoutMs = Number.isNaN(rawQueueTimeout) ? 10_000 : Math.max(0, rawQueueTimeout);
        const rawTtl = opts.ttl ?? 0;
        this.ttl = Number.isNaN(rawTtl) || rawTtl < 0 ? 0 : rawTtl;
        const rawSwr = opts.swr ?? 0;
        this.swr = Number.isNaN(rawSwr) || rawSwr < 0 ? 0 : rawSwr;
        this.retryOpts = opts.retry;
        this.shouldCache = opts.shouldCache;
        this.cacheDisabled =
            opts.maxEntries !== undefined && (Number.isNaN(opts.maxEntries) || Math.floor(opts.maxEntries) <= 0);
        if (!this.cacheDisabled && opts.maxEntries !== undefined && Number.isFinite(opts.maxEntries)) {
            this.cache = new LruCache(opts.maxEntries, (key, entry) => {
                this.cleanUpCacheEntry(key, entry);
            });
        }
        else {
            this.cache = new Map();
        }
        if (opts.circuitBreaker) {
            this.circuitBreaker = new CircuitBreaker(opts.circuitBreaker);
        }
        this.onCoalesce = opts.onCoalesce;
        this.onSettle = opts.onSettle;
        this.onExpire = opts.onExpire;
        this.onRevalidate = opts.onRevalidate;
    }
    // ─── Public API: Request Coalescing ───────────────────────────────
    /**
     * Deduplicate any async function call.
     */
    dedupe(key, fn, options) {
        return this.nestedCall(undefined, (call) => this.dedupeFrom(call, key, fn, options));
    }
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
    nestedCall(parent, start) {
        const caller = parent ?? this.current();
        if (!caller)
            return start(undefined);
        const call = { owner: CALL, key: "", kind: "read", parent: caller, background: caller.background };
        const inner = start(call);
        // A cross-key read launched during a write must not let another
        // execution see the write until the mutation actually awaits that read.
        let unlink = call.detached ? undefined : this.link(caller, call);
        // A mutation may just have joined a caller waiting in a blocked group.
        if (this.queue.length)
            this.processQueue();
        let observed = false;
        let settled = false;
        const drop = () => {
            if (!observed)
                call.detached = true;
            unlink?.();
            unlink = undefined;
        };
        const done = () => {
            settled = true;
            drop();
        };
        inner.then(done, done);
        const outer = new ObservedPromise((resolve, reject) => {
            inner.then(resolve, reject);
        });
        outer.onObserve = () => {
            observed = true;
            const callerAlive = isLive(caller);
            call.detached = !callerAlive;
            // Picked up later after all: the caller is waiting from now on
            if (!settled && (!unlink || call.tentativeJoin) && callerAlive) {
                call.tentativeJoin = false;
                unlink ??= this.link(caller, call);
                // What the call is waiting for may by now be waiting for the caller
                wakeWaiters(caller);
                if (this.queue.length)
                    this.processQueue();
            }
        };
        let turns = OBSERVE_TURNS;
        const check = () => {
            if (observed || settled)
                return;
            if (--turns > 0)
                queueMicrotask(check);
            else
                drop();
        };
        queueMicrotask(check);
        return outer;
    }
    /** dedupe(), called from inside the execution `parent` (undefined: from the outside). */
    async dedupeFrom(parent, key, fn, options) {
        this.metrics.incRequest();
        // ⓪ Check caller signal upfront
        if (options?.signal?.aborted) {
            throw abortError();
        }
        // Re-entrant call: we are already inside a read or a mutation of this very
        // key. Waiting for it (or joining it) would mean waiting for ourselves, so
        // run directly, uncoalesced and uncached.
        const caller = parent ?? this.current();
        const enclosing = this.enclosing(key, parent);
        if (enclosing.length > 0) {
            const scopeOwner = enclosing.find((f) => f.kind === "mutate") ?? enclosing[0];
            // ...after any mutation of the key that the same execution started
            // earlier and that is still writing (a sibling, not one we are inside of).
            const earlier = this.scopeEarlier(scopeOwner);
            // From this moment the read counts as under way inside that execution:
            // a sibling mutation called after it takes its turn after it.
            const frame = { owner: this, key, kind: "read", background: Boolean(caller?.background) };
            let markOver;
            const over = new Promise((resolve) => (markOver = resolve));
            const entry = { frame, done: over };
            const siblings = (scopeOwner.scopeReads ??= new Set());
            siblings.add(entry);
            const unlinkCall = this.link(caller, frame);
            void over.then(() => {
                siblings.delete(entry);
                unlinkCall();
            });
            try {
                if (earlier.length > 0)
                    await this.afterScope(earlier, enclosing, caller, undefined, options?.signal);
            }
            catch (err) {
                markOver();
                throw err;
            }
            // ...and after a mutation that holds the key without waiting for us.
            // (The usual case is the opposite: the mutation is waiting for the
            // execution we are inside of, and then we must not wait for it.)
            // Never from inside a mutation of the key: a queued mutation takes its
            // turn after the one we are part of, not the other way round.
            const insideMutation = enclosing.some((f) => f.kind === "mutate");
            if (!insideMutation) {
                const earlierFrames = new Set(earlier.map((m) => m.frame));
                const isLaterSibling = (f) => {
                    if (!scopeOwner.scope || earlierFrames.has(f))
                        return false;
                    for (const m of scopeOwner.scope) {
                        if (m.frame === f)
                            return true;
                    }
                    return false;
                };
                const self = new Set([frame]);
                try {
                    for (;;) {
                        const barrier = this.mutationBarriers.get(key);
                        const owner = barrier && this.barrierFrames.get(barrier);
                        if (barrier &&
                            owner &&
                            !enclosing.includes(owner) &&
                            !isLaterSibling(owner) &&
                            !this.reaches(owner, self) &&
                            !this.dependsOn(owner, caller)) {
                            const unlink = this.link(caller, owner);
                            const unlinkOwn = this.link(frame, owner);
                            try {
                                await settledOrRecheck(barrier, frame, options?.signal);
                            }
                            finally {
                                unlink();
                                unlinkOwn();
                            }
                            continue;
                        }
                        const ahead = this.aheadOf(key).find((a) => !enclosing.includes(a.frame) &&
                            !isLaterSibling(a.frame) &&
                            !this.reaches(a.frame, self) &&
                            !this.dependsOn(a.frame, caller));
                        if (ahead) {
                            const unlink = this.link(caller, ahead.frame);
                            const unlinkOwn = this.link(frame, ahead.frame);
                            try {
                                await settledOrRecheck(ahead.done, frame, options?.signal);
                            }
                            finally {
                                unlink();
                                unlinkOwn();
                            }
                            continue;
                        }
                        break;
                    }
                }
                catch (err) {
                    markOver(); // aborted while waiting: it never ran
                    throw err;
                }
            }
            return this.withFallback(this.runInFrameWithSignal(key, frame, caller, fn, options, markOver), options);
        }
        if (parent?.owner === CALL && parent.parent?.kind === "mutate") {
            if (this.inflight.has(key))
                parent.tentativeJoin = true;
            else
                parent.detached = true;
        }
        return this.dispatchAfterMutations(key, fn, options, caller);
    }
    /** Run `fn` right here: not coalesced, not cached, not waiting for anything. */
    runDirect(key, fn, options, caller) {
        return this.withFallback(this.direct(key, fn, options, caller), options);
    }
    /** runDirect() without the caller's fallback applied. */
    direct(key, fn, options, caller) {
        const frame = { owner: this, key, kind: "read", background: Boolean(caller?.background) };
        return this.linked(caller, frame, this.runInFrameWithSignal(key, frame, caller, fn, options));
    }
    mergeRetry(callRetry) {
        if (!callRetry)
            return this.retryOpts;
        if (!this.retryOpts)
            return callRetry;
        return { ...this.retryOpts, ...callRetry };
    }
    tagLocalRejection(key, err) {
        if (err !== null && typeof err === "object") {
            localRejections.set(err, { owner: new WeakRef(this), key });
        }
        return err;
    }
    /** Shared and direct reads follow the same retry, breaker, and metrics policy. */
    async executeOrigin(frame, signal, trial, retry, call) {
        this.metrics.incOriginExecution();
        // A child can call back into this frame between two attempts.
        frame.active = (frame.active ?? 0) + 1;
        try {
            let value;
            if (retry && (retry.attempts ?? 1) > 1) {
                value = await executeWithRetry(call, {
                    ...retry,
                    onRetry: (attempt, err, delay) => {
                        this.metrics.incRetry();
                        notifyObserver(() => retry.onRetry?.(attempt, err, delay));
                    },
                }, signal);
            }
            else {
                value = await call();
            }
            if (signal.aborted)
                throw abortError();
            this.circuitBreaker?.recordSuccess(trial);
            return value;
        }
        catch (err) {
            if (signal.aborted) {
                this.circuitBreaker?.release(trial);
            }
            else {
                this.metrics.incOriginError();
                this.circuitBreaker?.recordFailure(trial);
            }
            throw err;
        }
        finally {
            frame.active--;
        }
    }
    /** Execute `fn` directly inside `frame`, honoring retry, circuit breaker, metrics, onSettle, and signal. */
    runInFrameWithSignal(key, frame, caller, fn, options, onFinally) {
        const signal = options?.signal;
        if (signal?.aborted) {
            onFinally?.();
            return Promise.reject(abortError());
        }
        let trial = false;
        if (this.circuitBreaker) {
            try {
                trial = this.circuitBreaker.acquire();
            }
            catch (cbErr) {
                onFinally?.();
                this.metrics.incCircuitBreakerRejection();
                return Promise.reject(this.tagLocalRejection(key, cbErr));
            }
        }
        const startedAt = Date.now();
        const effectiveSignal = signal ?? new AbortController().signal;
        const call = () => Promise.resolve().then(() => {
            if (effectiveSignal.aborted)
                throw abortError();
            const context = this.contextFor(frame, frame.background, false, () => true);
            return this.inFrame(frame, caller, () => fn(effectiveSignal, context));
        });
        const exec = this.executeOrigin(frame, effectiveSignal, trial, this.mergeRetry(options?.retry), call);
        exec.then(() => notifyObserver(() => this.onSettle?.(key, Date.now() - startedAt)), (err) => notifyObserver(() => this.onSettle?.(key, Date.now() - startedAt, toError(err))));
        const tracked = onFinally ? exec.finally(onFinally) : exec;
        if (!signal)
            return tracked;
        tracked.catch(() => { });
        return new Promise((resolve, reject) => {
            if (signal.aborted) {
                this.circuitBreaker?.release(trial);
                reject(abortError());
                return;
            }
            const onAbort = () => {
                this.circuitBreaker?.release(trial);
                reject(abortError());
            };
            signal.addEventListener("abort", onAbort, { once: true });
            tracked.then((value) => {
                signal.removeEventListener("abort", onAbort);
                resolve(value);
            }, (err) => {
                signal.removeEventListener("abort", onAbort);
                reject(err);
            });
        });
    }
    /** Same-key mutations already under way inside `scope` (the caller's innermost execution of the key). */
    scopeEarlier(scope) {
        return scope.scope ? Array.from(scope.scope) : [];
    }
    joinScope(scope, frame, done) {
        const entry = { frame, done };
        const set = (scope.scope ??= new Set());
        set.add(entry);
        void done.then(() => set.delete(entry));
    }
    /**
     * Wait for the same-key mutations that were already under way inside the
     * caller's own execution (`earlier`), except ones the caller is inside of
     * and ones that are waiting for the caller.
     */
    async afterScope(earlier, enclosing, caller, from, signal) {
        for (const m of earlier) {
            for (;;) {
                if (enclosing.includes(m.frame) || this.dependsOn(m.frame, caller))
                    break;
                // ...or (for a mutation) one that has itself come to wait for us
                if (from && this.reaches(m.frame, new Set([from])))
                    break;
                const unlink = this.link(from ?? caller, m.frame);
                // A new dependence between calls that may already be waiting on each other
                if (from)
                    wakeWaiters(from);
                let settled;
                try {
                    settled = await settledOrRecheck(m.done, from ?? caller, signal);
                }
                finally {
                    unlink();
                }
                if (settled)
                    break;
                if (from)
                    await afterOthersRechecked(); // a mutation steps out last
            }
        }
    }
    /** Mutations of `key` that went ahead of a queued one and are not over yet, oldest first. */
    aheadOf(key) {
        const set = this.runAhead.get(key);
        return set ? Array.from(set) : [];
    }
    /** Record that a mutation of `key` runs ahead of a queued one, until `done`. */
    goAhead(key, entry) {
        let set = this.runAhead.get(key);
        if (!set)
            this.runAhead.set(key, (set = new Set()));
        set.add(entry);
        const all = set;
        const remove = () => {
            all.delete(entry);
            if (all.size === 0 && this.runAhead.get(key) === all)
                this.runAhead.delete(key);
        };
        void entry.done.then(remove);
        return remove;
    }
    /** Resolves once every nested mutation running as part of `frame` is over. */
    async leftovers(frame) {
        while (frame.children && frame.children.size > 0) {
            await Promise.allSettled(Array.from(frame.children));
        }
    }
    /**
     * Run `finish` when the mutation `frame` is completely over: at once, or
     * (if nested mutations it started are still writing, because nobody awaited
     * them) after those. Until then the mutation still counts as running.
     */
    whenOver(frame, finish) {
        if (!frame.children || frame.children.size === 0) {
            finish();
            return;
        }
        frame.active = (frame.active ?? 0) + 1;
        void this.leftovers(frame).then(() => {
            frame.active = (frame.active ?? 1) - 1;
            finish();
        });
    }
    /** The execution the current code is running inside of, if any. */
    current() {
        return this.context ? this.context.getStore() : syncFrame;
    }
    /** Record that `from` waits for `to` until the returned function is called. */
    link(from, to) {
        if (!from || !to || from === to)
            return () => { };
        // Counted: the same execution may be waited for by several calls at once,
        // and one of them ending must not hide the others.
        const waits = (from.waits ??= new Map());
        waits.set(to, (waits.get(to) ?? 0) + 1);
        let done = false;
        return () => {
            if (done)
                return;
            done = true;
            const left = (waits.get(to) ?? 1) - 1;
            if (left > 0)
                waits.set(to, left);
            else
                waits.delete(to);
        };
    }
    /** `promise`, with `from` recorded as waiting for `to` until it settles. */
    linked(from, to, promise) {
        const unlink = this.link(from, to);
        promise.then(unlink, unlink);
        return promise;
    }
    /**
     * True when `target` is (directly or through others) waiting for an
     * execution the caller is running inside of. Waiting for `target` would
     * then close a circle that can never resolve.
     */
    dependsOn(target, caller, observedOnly = false) {
        if (!target || !caller)
            return false;
        const mine = new Set();
        for (let f = caller; f; f = f.parent) {
            if (f.owner === CALL && f.detached)
                break;
            if (isLive(f))
                mine.add(f);
        }
        return this.reaches(target, mine, observedOnly);
    }
    /** True when following "waits for" from `target` leads to one of `goals`. */
    reaches(target, goals, observedOnly = false) {
        if (!target || goals.size === 0)
            return false;
        const mine = goals;
        const visited = new Set();
        const todo = [target];
        while (todo.length > 0) {
            const f = todo.pop();
            if (mine.has(f))
                return true;
            if (visited.has(f))
                continue;
            visited.add(f);
            if (!f.waits)
                continue;
            // An execution waits for a call it made only while it is running: once
            // it is over, a call it left behind (and that someone picks up later)
            // is not something it is waiting for.
            const over = f.owner !== CALL && !isLive(f);
            for (const next of f.waits.keys()) {
                if ((over && next.owner === CALL) || (observedOnly && next.tentativeJoin))
                    continue;
                todo.push(next);
            }
        }
        return false;
    }
    // ─── Public API: Streaming Deduplication ──────────────────────────
    /**
     * Deduplicate a real-time streaming AsyncIterable (e.g. LLM token stream, SSE).
     * Multiple concurrent callers consume the exact same stream chunks in real-time.
     *
     * Every caller receives the stream from its first chunk. A caller arriving
     * after the replay buffer has overflowed gets a fresh upstream rather than
     * a stream with a hole in it.
     */
    dedupeStream(key, sourceFactory, options) {
        return this.dedupeStreamFrom(undefined, key, sourceFactory, options);
    }
    dedupeStreamFrom(parent, key, sourceFactory, options) {
        if (options?.signal?.aborted) {
            return (async function* () {
                throw abortError();
            })();
        }
        validateStreamOptions(options);
        // A stream opened while a mutation holds the key starts after it (unless
        // it is opened from inside that very mutation, in which case run directly
        // without joining pre-mutation streams or exposing mid-write streams).
        const caller = parent ?? this.current();
        const enclosing = this.enclosing(key, parent);
        const insideMutation = enclosing.some((f) => f.kind === "mutate");
        if (insideMutation) {
            const ctrl = new AbortController();
            const flight = new StreamFlight(options?.replayBuffer ?? 1000, () => { }, () => ctrl.abort());
            const sub = flight.reserve(options?.signal, options?.maxPendingChunks);
            flight.start(sourceFactory, ctrl.signal);
            flight.cancelIfEmpty();
            return sub;
        }
        const nextBlocker = () => {
            const barrier = this.mutationBarriers.get(key);
            const owner = barrier && this.barrierFrames.get(barrier);
            if (barrier && owner && !enclosing.includes(owner) && !this.dependsOn(owner, caller, true)) {
                return { target: barrier, frame: owner };
            }
            const ahead = this.aheadOf(key).find((a) => !enclosing.includes(a.frame) && !this.dependsOn(a.frame, caller, true));
            if (ahead) {
                return { target: ahead.done, frame: ahead.frame };
            }
            return undefined;
        };
        if (nextBlocker()) {
            const self = this;
            return (async function* () {
                let blocker;
                while ((blocker = nextBlocker())) {
                    const unlink = self.link(caller, blocker.frame);
                    try {
                        await settledOrRecheck(blocker.target, caller, options?.signal);
                    }
                    finally {
                        unlink();
                    }
                }
                yield* self.openStream(key, sourceFactory, options);
            })();
        }
        return this.openStream(key, sourceFactory, options);
    }
    /** Join or start the stream for `key`, without regard to mutations. */
    openStream(key, sourceFactory, options) {
        if (options?.signal?.aborted) {
            return (async function* () {
                throw abortError();
            })();
        }
        let flight = this.streamInflight.get(key);
        let created;
        if (!flight || !flight.joinable) {
            const ctrl = new AbortController();
            created = new StreamFlight(options?.replayBuffer ?? 1000, () => {
                // Only remove our own registration: a newer flight may own the key now.
                if (this.streamInflight.get(key) === created) {
                    this.streamInflight.delete(key);
                }
            }, 
            // Every subscriber left: actually cancel the upstream work.
            () => ctrl.abort());
            const sub = created.reserve(options?.signal, options?.maxPendingChunks);
            this.streamInflight.set(key, created);
            try {
                created.start(sourceFactory, ctrl.signal);
            }
            catch (err) {
                // A factory that throws must not leave a dead flight registered.
                if (this.streamInflight.get(key) === created) {
                    this.streamInflight.delete(key);
                }
                throw err;
            }
            return sub;
        }
        return flight.reserve(options?.signal, options?.maxPendingChunks);
    }
    // ─── Public API: Write Barrier Mutation Lock ──────────────────────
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
    mutate(key, fn) {
        return this.nestedCall(undefined, (call) => this.mutateFrom(call, key, fn));
    }
    /** mutate(), called from inside the execution `parent` (undefined: from the outside). */
    async mutateFrom(parent, key, fn) {
        const enclosing = this.enclosing(key, parent);
        const caller = parent ?? this.current();
        const scopeOwner = enclosing.find((f) => f.kind === "mutate") ?? enclosing[0];
        if (scopeOwner?.kind === "mutate") {
            // Already holding this key's barrier further up the call chain: run as
            // part of that mutation, which is not over before this is.
            // Sibling mutations started from the same execution take turns.
            const frame = { owner: this, key, kind: "mutate", background: Boolean(caller?.background) };
            const earlier = [...this.scopeEarlier(scopeOwner), ...Array.from(scopeOwner.scopeReads ?? [])];
            let markOver;
            const over = new Promise((resolve) => (markOver = resolve));
            this.joinScope(scopeOwner, frame, over);
            // Whoever waits for this call waits for this mutation
            const unlinkCall = this.link(caller, frame);
            void over.then(unlinkCall);
            const run = (async () => {
                try {
                    if (earlier.length > 0)
                        await this.afterScope(earlier, enclosing, caller, frame);
                    // The enclosing mutation already drained reads before it entered its body.
                    return await this.inFrame(frame, caller, () => fn(this.contextFor(frame)));
                }
                finally {
                    this.invalidate(key);
                    this.whenOver(frame, () => {
                        this.invalidate(key);
                        markOver();
                    });
                }
            })();
            for (const outer of enclosing) {
                if (outer.kind !== "mutate")
                    continue;
                const children = (outer.children ??= new Set());
                children.add(over);
                // The outer mutation cannot end before this one, whether or not its
                // function awaits it: that dependence belongs in the wait graph.
                const unlinkChild = this.link(outer, caller);
                void over.then(() => {
                    children.delete(over);
                    unlinkChild();
                });
            }
            return run;
        }
        // Reads of this key that we are running inside of: they cannot finish before we do
        const ownReads = new Set(enclosing.map((f) => f.promise));
        const siblingReads = scopeOwner ? Array.from(scopeOwner.scopeReads ?? []) : [];
        const previous = this.mutationBarriers.get(key);
        const previousOwner = previous && this.barrierFrames.get(previous);
        if (previous && this.dependsOn(previousOwner, caller)) {
            // A mutation is already lined up for the key, and it is waiting for an
            // execution we are part of (a read of this key we are inside of, or
            // something that mutation called into). Waiting for it in turn would
            // never finish. Its barrier already keeps new reads out: run now,
            // ahead of it. (A sibling mutation started from the same read is not
            // waiting for us, so that one is queued behind as usual.)
            const frame = { owner: this, key, kind: "mutate", background: Boolean(caller?.background) };
            const unlink = this.link(caller, frame);
            let markDone;
            const done = new Promise((resolve) => (markDone = resolve));
            const mine = { frame, done };
            const removeAhead = this.goAhead(key, mine);
            if (scopeOwner)
                this.joinScope(scopeOwner, frame, done);
            try {
                // Serialize across all earlier/live run-ahead mutations for this key
                // (while breaking wait cycles via dependsOn / reaches).
                const self = new Set([frame]);
                let readsRemaining = siblingReads;
                for (;;) {
                    const allAhead = this.aheadOf(key);
                    const myIdx = allAhead.indexOf(mine);
                    const ahead = allAhead.find((a, i) => a.frame !== frame &&
                        (myIdx === -1 || i < myIdx || isLive(a.frame)) &&
                        !this.dependsOn(a.frame, caller) &&
                        !this.reaches(a.frame, self));
                    if (!ahead) {
                        if (readsRemaining.length > 0) {
                            const toWait = readsRemaining;
                            readsRemaining = [];
                            await this.afterScope(toWait, enclosing, caller, frame);
                            continue;
                        }
                        break;
                    }
                    const unlinkAhead = this.link(frame, ahead.frame);
                    wakeWaiters(frame);
                    try {
                        if (!(await settledOrRecheck(ahead.done, frame)))
                            await afterOthersRechecked();
                    }
                    finally {
                        unlinkAhead();
                    }
                }
                if (this.running.has(key))
                    await this.drainReads(frame, caller, ownReads);
                return await this.inFrame(frame, caller, () => fn(this.contextFor(frame)));
            }
            finally {
                unlink();
                this.whenOver(frame, () => {
                    this.invalidate(key);
                    removeAhead();
                    markDone();
                    this.processQueue();
                });
            }
        }
        // Raise the barrier FIRST so no new read can slip in while we drain.
        let release;
        const barrier = new Promise((r) => (release = r));
        this.mutationBarriers.set(key, barrier);
        const frame = { owner: this, key, kind: "mutate", background: Boolean(caller?.background) };
        this.barrierFrames.set(barrier, frame);
        if (previous)
            this.barrierBefore.set(barrier, previous);
        if (scopeOwner)
            this.joinScope(scopeOwner, frame, barrier);
        const unlinkCaller = this.link(caller, frame);
        let removeSteppedAhead;
        try {
            // Serialize behind any earlier mutation on this key. If the one we were
            // queued behind finished AHEAD of mutations it was queued behind itself
            // (it stepped out of a circle), those are still to come: we follow them.
            let steppedAhead = false;
            for (let waitFor = previous; waitFor && !steppedAhead;) {
                const owner = this.barrierFrames.get(waitFor);
                // The immediate predecessor was checked before registration. Only
                // earlier owners can have acquired a dependency on this new frame.
                if (waitFor !== previous && owner &&
                    (this.dependsOn(owner, caller) || this.reaches(owner, new Set([frame])))) {
                    steppedAhead = true;
                    break;
                }
                const unlink = this.link(frame, owner);
                if (waitFor !== previous)
                    wakeWaiters(frame);
                try {
                    // (Woken early: stop waiting only if that mutation has come to wait for us.)
                    while (!(await settledOrRecheck(waitFor, frame))) {
                        // First the case where we are the inner party (nested in something
                        // that mutation waits for); only after everyone else had that
                        // chance, the case where it has simply come to wait for us.
                        await afterOthersRechecked();
                        if (this.dependsOn(owner, caller)) {
                            steppedAhead = true;
                            break;
                        }
                        await afterOthersRechecked();
                        if (this.reaches(owner, new Set([frame]))) {
                            steppedAhead = true;
                            break;
                        }
                    }
                }
                finally {
                    unlink();
                }
                if (!steppedAhead)
                    waitFor = this.previousBarrier(barrier);
            }
            // No longer behind those mutations: they have to take their turn after us
            if (steppedAhead)
                removeSteppedAhead = this.goAhead(key, { frame, done: barrier });
            if (this.running.has(key))
                await this.drainReads(frame, caller, ownReads);
            const self = new Set([frame]);
            // A mutation that ran ahead of us may still be writing if the read it
            // was started from stopped waiting for it. It goes first, unless it is
            // (through others) waiting for us.
            for (;;) {
                const ahead = this.aheadOf(key).find((a) => a.frame !== frame && !this.dependsOn(a.frame, caller) && !this.reaches(a.frame, self));
                if (!ahead)
                    break;
                const unlink = this.link(frame, ahead.frame);
                try {
                    if (!(await settledOrRecheck(ahead.done, frame)))
                        await afterOthersRechecked();
                }
                finally {
                    unlink();
                }
            }
            // Reads of the key that the same execution started before us and that
            // run directly inside it (they are not flights, so not drained above)
            if (siblingReads.length > 0)
                await this.afterScope(siblingReads, enclosing, caller, frame);
            return await this.inFrame(frame, caller, () => fn(this.contextFor(frame)));
        }
        finally {
            unlinkCaller();
            this.whenOver(frame, () => {
                this.invalidate(key);
                removeSteppedAhead?.();
                // A later mutation may have replaced our barrier: only remove our own.
                // If we finished AHEAD of a mutation we were queued behind, that one
                // is still to come: its barrier becomes the key's barrier again.
                this.releasedBarriers.add(barrier);
                if (this.mutationBarriers.get(key) === barrier) {
                    const earlier = this.previousBarrier(barrier);
                    this.barrierBefore.delete(barrier);
                    if (earlier)
                        this.mutationBarriers.set(key, earlier);
                    else
                        this.mutationBarriers.delete(key);
                }
                release();
                // Queued callers of this key were held back while the barrier was up
                this.processQueue();
            });
        }
    }
    /** Compress only our own chain. Other waiters may still be following a released barrier. */
    previousBarrier(barrier) {
        let earlier = this.barrierBefore.get(barrier);
        while (earlier && this.releasedBarriers.has(earlier))
            earlier = this.barrierBefore.get(earlier);
        if (earlier)
            this.barrierBefore.set(barrier, earlier);
        else
            this.barrierBefore.delete(barrier);
        return earlier;
    }
    /** Both queued and run-ahead mutations drain unrelated reads, including
     * abandoned work. A read waiting on this mutation cannot finish before it. */
    async drainReads(frame, caller, ownReads) {
        const self = new Set([frame]);
        for (;;) {
            const executing = Array.from(this.running.get(frame.key) ?? []).filter((promise) => {
                const read = this.readFrames.get(promise);
                return !ownReads.has(promise) && !this.dependsOn(read, caller) && !this.reaches(read, self);
            });
            if (!executing.length)
                return;
            const unlinks = executing.map((promise) => this.link(frame, this.readFrames.get(promise)));
            try {
                if (!(await settledOrRecheck(executing, frame))) {
                    await afterOthersRechecked();
                    await afterOthersRechecked();
                }
            }
            finally {
                for (const unlink of unlinks)
                    unlink();
            }
        }
    }
    // ─── Public API: Cache Tagging & Invalidation ─────────────────────
    /**
     * Invalidate a single key, or all keys if no key provided.
     *
     * A read that is in flight at the time of invalidation still resolves for
     * its callers, but its result is NOT written to the cache (it may predate
     * whatever change triggered the invalidation).
     */
    invalidate(key) {
        if (key !== undefined) {
            const flight = this.inflight.get(key);
            if (flight)
                flight.noCache = true;
            // A stream already running keeps serving its subscribers; later callers get a new one
            this.streamInflight.delete(key);
            const cached = this.peekCache(key);
            if (cached) {
                this.cache.delete(key);
                this.cleanUpCacheEntry(key, cached);
            }
        }
        else {
            for (const flight of this.inflight.values()) {
                flight.noCache = true;
            }
            this.streamInflight.clear();
            const removed = Array.from(this.cache.entries());
            this.cache.clear();
            this.tagToKeys.clear();
            this.keyToTags.clear();
            for (const [key, entry] of removed) {
                clearTimeout(entry.timer);
                notifyObserver(() => this.onCacheRemoved(key, entry.value));
            }
        }
    }
    /**
     * Drop cached entries and prevent active reads bearing this tag from caching their results.
     */
    invalidateTag(tag) {
        for (const flight of this.inflight.values()) {
            if (flight.tags?.includes(tag))
                flight.noCache = true;
        }
        const keys = this.tagToKeys.get(tag);
        if (!keys)
            return;
        for (const key of Array.from(keys)) {
            this.invalidate(key);
        }
    }
    /**
     * Invalidate cached entries, in-flight reads (preventing caching), and
     * in-flight streams matching a wildcard pattern (e.g. "user:*:profile") or RegExp.
     */
    invalidatePattern(pattern) {
        const keys = new Set([
            ...this.cache.keys(),
            ...this.inflight.keys(),
            ...this.streamInflight.keys(),
        ]);
        if (typeof pattern === "string") {
            const matches = compileGlob(pattern);
            for (const key of keys) {
                if (matches(key)) {
                    this.invalidate(key);
                }
            }
            return;
        }
        const prevLastIndex = pattern.lastIndex;
        try {
            for (const key of keys) {
                // Global / sticky regexes keep state between test() calls
                pattern.lastIndex = 0;
                if (pattern.test(key)) {
                    this.invalidate(key);
                }
            }
        }
        finally {
            pattern.lastIndex = prevLastIndex;
        }
    }
    /**
     * Put a value into the TTL/SWR cache directly, as if `dedupe(key, ...)` had
     * just produced it. Subject to the same rules as any cached result
     * (`ttl`/`swr` enabled, `shouldCache`, `maxEntries`). Returns true if stored.
     * With `onlyIfIdle`, skip a key with an active read or mutation.
     */
    prime(key, value, options) {
        if (this.cacheDisabled)
            return false;
        const idle = () => !options?.source?.invalidated && !this.inflight.has(key) && !this.running.has(key) && !this.mutationBarriers.has(key) && !this.runAhead.has(key);
        if (options?.onlyIfIdle && !idle())
            return false;
        const before = this.peekCache(key);
        this.maybeCache(key, value, options?.tags, () => !options?.source?.invalidated && (!options?.onlyIfIdle || idle()) && this.peekCache(key) === before);
        const entry = this.peekCache(key);
        const stored = entry !== undefined && entry !== before && Object.is(entry.value, value);
        if (stored) {
            // A read still in flight started before this value was supplied: its
            // (older) result must not replace it.
            const flight = this.inflight.get(key);
            if (flight)
                flight.noCache = true;
        }
        return stored;
    }
    // ─── Batcher Factory ──────────────────────────────────────────────
    createBatcher(opts) {
        return new Batcher(opts);
    }
    // ─── Metrics & Introspection ──────────────────────────────────────
    getMetrics() {
        return this.metrics.getMetrics(this.inflight.size, this.queuedCount, this.cache.size);
    }
    toPrometheusMetrics() {
        return this.metrics.toPrometheus(this.inflight.size, this.queuedCount, this.cache.size);
    }
    get size() {
        return this.inflight.size;
    }
    /** Number of callers currently waiting in the overflow queue. */
    get queueSize() {
        return this.queuedCount;
    }
    get cacheSize() {
        return this.cache.size;
    }
    has(key) {
        return this.inflight.has(key);
    }
    hasStream(key) {
        return this.streamInflight.has(key);
    }
    hasCached(key) {
        const c = this.peekCache(key);
        return c !== undefined && Date.now() < c.ttlExpiresAt;
    }
    hasStale(key) {
        const c = this.peekCache(key);
        const now = Date.now();
        return c !== undefined && now >= c.ttlExpiresAt && now < c.swrExpiresAt;
    }
    entries() {
        const now = Date.now();
        return [...this.inflight.entries()].map(([key, e]) => ({
            key,
            waiters: e.waiters,
            elapsedMs: now - e.startedAt,
        }));
    }
    // ─── Internal Implementation ──────────────────────────────────────
    /** Read the cache without disturbing LRU recency. */
    peekCache(key) {
        return this.cache instanceof LruCache ? this.cache.peek(key) : this.cache.get(key);
    }
    /**
     * Enclosing executions of `key` on this instance: those named explicitly by
     * the caller's context handle, plus those found in the async call chain.
     */
    enclosing(key, explicit) {
        const found = [];
        for (const start of [explicit, this.current()]) {
            for (let f = start; f; f = f.parent) {
                if (f.owner === CALL && f.detached)
                    break;
                if (f.owner === this && f.key === key && isLive(f) && !found.includes(f))
                    found.push(f);
            }
        }
        return found;
    }
    inFrame(frame, parent, fn) {
        // `parent` is the execution the CALLER was in (resolved when the call was
        // made). Never fall back to the current context here: a queued call is
        // started from inside whichever execution happened to free its slot.
        frame.parent = parent;
        frame.active = (frame.active ?? 0) + 1;
        const leave = () => {
            frame.active = (frame.active ?? 1) - 1;
        };
        let out;
        try {
            if (this.context) {
                // A thenable can itself make nested calls during assimilation.
                out = this.context.run(frame, () => {
                    const result = fn();
                    return result !== null && (typeof result === "object" || typeof result === "function")
                        ? Promise.resolve(result) : result;
                });
            }
            else {
                // No async context: at least cover what `fn` calls before it first awaits
                const outer = syncFrame;
                syncFrame = frame;
                try {
                    out = fn();
                }
                finally {
                    syncFrame = outer;
                }
            }
            if (out !== null && (typeof out === "object" || typeof out === "function")) {
                // Share the same adoption with the caller. Calling .then() ourselves
                // and returning the original thenable could execute its work twice.
                const promise = Promise.resolve(out);
                promise.then(leave, leave);
                return promise;
            }
            leave();
            return out;
        }
        catch (err) {
            leave();
            throw err;
        }
    }
    /** Tags named by a caller that was served from the cache also apply to the entry. */
    indexTags(key, tags) {
        let keyTagSet = this.keyToTags.get(key);
        if (!keyTagSet) {
            keyTagSet = new Set();
            this.keyToTags.set(key, keyTagSet);
        }
        for (const t of tags) {
            keyTagSet.add(t);
            let tagKeySet = this.tagToKeys.get(t);
            if (!tagKeySet) {
                tagKeySet = new Set();
                this.tagToKeys.set(t, tagKeySet);
            }
            tagKeySet.add(key);
        }
    }
    /** The handle given to a function running inside `frame`. */
    contextFor(frame, background = Boolean(frame?.background), revalidating = false, isInvalidated) {
        return {
            background,
            revalidating,
            get invalidated() {
                return isInvalidated ? isInvalidated() : false;
            },
            dedupe: (key, fn, options) => this.nestedCall(frame, (call) => this.dedupeFrom(call ?? frame, key, fn, options)),
            mutate: (key, fn) => this.nestedCall(frame, (call) => this.mutateFrom(call ?? frame, key, fn)),
            dedupeStream: (key, sourceFactory, options) => this.dedupeStreamFrom(frame, key, sourceFactory, options),
        };
    }
    /** Dispatch once no mutation holds the key; check and dispatch share one tick. */
    async dispatchAfterMutations(key, fn, options, parent) {
        // A mutation's new join can be transient. Give the nested promise
        // its observation window before allowing a read through a write.
        let checkedBarrier;
        // The loop condition and the dispatch below run in the same tick, so no
        // mutation can start in between.
        for (;;) {
            const barrier = this.mutationBarriers.get(key);
            if (barrier) {
                const owner = this.barrierFrames.get(barrier);
                // That mutation is itself waiting for the execution we are part of
                // (it called into something that led here): it cannot finish before us.
                if (this.dependsOn(owner, parent)) {
                    if (checkedBarrier !== barrier) {
                        checkedBarrier = barrier;
                        for (let i = 0; i < OBSERVE_TURNS; i++)
                            await Promise.resolve();
                        continue;
                    }
                    const ahead = this.aheadOf(key).find((a) => !this.dependsOn(a.frame, parent));
                    if (ahead) {
                        const unlink = this.link(parent, ahead.frame);
                        try {
                            await settledOrRecheck(ahead.done, parent, options?.signal);
                        }
                        finally {
                            unlink();
                        }
                        continue;
                    }
                    return this.runDirect(key, fn, options, parent);
                }
                const unlink = this.link(parent, owner);
                try {
                    // Settled or woken early: the loop looks again either way
                    await settledOrRecheck(barrier, parent, options?.signal);
                }
                finally {
                    unlink();
                }
                continue;
            }
            const aheadList = this.aheadOf(key);
            if (aheadList.length > 0) {
                const ahead = aheadList.find((a) => !this.dependsOn(a.frame, parent));
                if (ahead) {
                    const unlink = this.link(parent, ahead.frame);
                    try {
                        await settledOrRecheck(ahead.done, parent, options?.signal);
                    }
                    finally {
                        unlink();
                    }
                    continue;
                }
                // Every active run-ahead mutation on `key` is waiting on us: run directly
                // rather than reading/populating the shared cache mid-mutation.
                return this.runDirect(key, fn, options, parent);
            }
            break;
        }
        return this.dispatch(key, fn, options, parent);
    }
    /** Apply THIS caller's fallback to a failed shared execution. */
    withFallback(promise, options) {
        const fallback = options?.fallback;
        if (!fallback)
            return promise;
        return promise.catch((err) => {
            // The caller cancelling is not an origin failure
            if (options?.signal?.aborted)
                throw err;
            return runFallback(fallback, toError(err), options?.signal);
        });
    }
    /**
     * Route a call: cache → in-flight → back-pressure → circuit breaker → origin.
     * Registers a new flight synchronously so callers and the queue see its slot immediately.
     */
    dispatch(key, fn, options, parent, group, initialShouldCaches) {
        if (options?.signal?.aborted) {
            return Promise.reject(abortError());
        }
        // ① Check TTL / SWR Cache
        const cached = this.cache.get(key);
        if (cached) {
            const now = Date.now();
            if (now < cached.ttlExpiresAt) {
                if (options?.tags?.length)
                    this.indexTags(key, options.tags);
                this.metrics.incCacheHit();
                return Promise.resolve(cached.value);
            }
            if (now < cached.swrExpiresAt) {
                if (options?.tags?.length) {
                    this.indexTags(key, options.tags);
                    const refresh = this.inflight.get(key);
                    if (refresh?.revalidating)
                        refresh.tags = mergeTags(refresh.tags, options.tags);
                }
                this.metrics.incSwrHit();
                // Refresh in the background, within the same limits as any other
                // execution: skip it when there is no capacity or the breaker says no.
                if (!this.inflight.has(key) && this.activeExecutions < this.maxInflight) {
                    let admitted = true;
                    let trial = false;
                    if (this.circuitBreaker) {
                        try {
                            trial = this.circuitBreaker.acquire();
                        }
                        catch {
                            admitted = false;
                        }
                    }
                    if (trial && (this.mutationBarriers.has(key) || this.aheadOf(key).length)) {
                        this.circuitBreaker?.release(trial);
                        admitted = false;
                    }
                    if (admitted) {
                        this.metrics.incSwrRevalidation();
                        const existingTags = this.keyToTags.get(key);
                        const mergedTags = mergeTags(existingTags ? Array.from(existingTags) : undefined, options?.tags);
                        // Register the in-flight refresh BEFORE invoking onRevalidate so
                        // callbacks observing has(key), calling dedupe(key), or invalidating
                        // see the active revalidation flight.
                        // The refresh belongs to no caller: it must not be cancelled by the
                        // signal of whoever happened to trigger it, nor use their fallback.
                        this.startInflight(key, fn, { ...options, tags: mergedTags, signal: undefined, fallback: undefined }, trial, undefined, true, true).catch(() => { });
                        notifyObserver(() => this.onRevalidate?.(key));
                    }
                }
                return Promise.resolve(cached.value);
            }
        }
        // ② Already in-flight? Piggyback!
        const existing = this.inflight.get(key);
        if (existing && this.dependsOn(existing.frame, parent)) {
            // The flight for this key is waiting for the execution we are part of:
            // joining it would wait for ourselves.
            return this.runDirect(key, fn, options, parent);
        }
        if (existing?.noCache) {
            // That flight was invalidated while running: it may have read what the
            // invalidation was about. Its own callers still get it, but a caller
            // arriving now asked AFTER the invalidation and must get a fresh read.
            return (async () => {
                const unlink = this.link(parent, existing.frame);
                let stepOut = false;
                try {
                    while (!(await settledOrRecheck(existing.promise, parent, options?.signal))) {
                        if (this.dependsOn(existing.frame, parent)) {
                            stepOut = true;
                            break;
                        }
                    }
                }
                finally {
                    unlink();
                }
                if (stepOut)
                    return this.runDirect(key, fn, options, parent);
                return this.dispatchAfterMutations(key, fn, options, parent);
            })();
        }
        if (existing) {
            existing.waiters += group?.active ?? 1;
            // A synchronous onCoalesce callback can abort individual waiters.
            // Their handlers must already point at the flight they joined.
            if (group)
                group.entry = existing;
            existing.tags = mergeTags(existing.tags, options?.tags);
            const addedRules = initialShouldCaches ?? (options?.shouldCache ? [{ fn: options.shouldCache }] : []);
            for (const rule of addedRules)
                existing.shouldCaches.add(rule);
            this.metrics.incCoalesced();
            notifyObserver(() => this.onCoalesce?.(key, existing.waiters));
            return this.withFallback(this.joinFlight(key, existing, fn, options, parent, addedRules), options);
        }
        // ③ Back-pressure guard: maxInflight check
        if (this.activeExecutions >= this.maxInflight) {
            if (this.overflow === "queue" && this.maxInflight > 0) {
                return this.enqueue(key, fn, options, parent);
            }
            return Promise.reject(this.tagLocalRejection(key, new Error(`coalesce-async: maxInflight (${this.maxInflight}) reached. Request rejected.`)));
        }
        // ④ Circuit Breaker Check (after back-pressure, so an admitted trial always runs)
        let trial = false;
        if (this.circuitBreaker) {
            try {
                trial = this.circuitBreaker.acquire();
            }
            catch (cbErr) {
                this.metrics.incCircuitBreakerRejection();
                this.tagLocalRejection(key, cbErr);
                const fallback = options?.fallback;
                if (fallback) {
                    return Promise.resolve().then(() => {
                        if (options?.signal?.aborted)
                            throw abortError();
                        return runFallback(fallback, cbErr, options?.signal);
                    });
                }
                return Promise.reject(cbErr);
            }
        }
        // A HALF_OPEN observer may have started a mutation during acquire().
        if (trial && (this.mutationBarriers.has(key) || this.aheadOf(key).length)) {
            this.circuitBreaker?.release(trial);
            return this.dispatchAfterMutations(key, fn, options, parent);
        }
        // ⑤ Start a new shared flight
        const started = this.startInflight(key, fn, options, trial, parent, Boolean(parent?.background), false, group, initialShouldCaches);
        return this.withFallback(this.linked(parent, this.inflight.get(key)?.frame, started), options);
    }
    /** Background is inherited by children. Only the refresh itself has revalidating=true and no initial waiters. */
    startInflight(key, fn, options, trial = false, parent, background = Boolean(parent?.background), revalidating = false, group, initialShouldCaches) {
        const startedAt = Date.now();
        const controller = new AbortController();
        const retryConfig = this.mergeRetry(options?.retry);
        const frame = { owner: this, key, kind: "read", background };
        const ownRules = initialShouldCaches ?? (options?.shouldCache ? [{ fn: options.shouldCache }] : []);
        const shouldCaches = new Set(ownRules);
        let entry;
        const isInvalidated = () => entry.noCache || this.inflight.get(key) !== entry ||
            this.mutationBarriers.has(key) || this.runAhead.has(key);
        const callOrigin = () => Promise.resolve().then(() => {
            // Every caller may already have left before the origin was reached
            if (controller.signal.aborted)
                throw abortError();
            return this.inFrame(frame, parent, () => fn(controller.signal, this.contextFor(frame, background, revalidating, isInvalidated)));
        });
        this.activeExecutions++;
        const promise = this.executeOrigin(frame, controller.signal, trial, retryConfig, callOrigin);
        frame.promise = promise;
        this.readFrames.set(promise, frame);
        let executing = this.running.get(key);
        if (!executing) {
            executing = new Set();
            this.running.set(key, executing);
        }
        executing.add(promise);
        const stopTracking = () => {
            this.activeExecutions--;
            const set = this.running.get(key);
            if (set) {
                set.delete(promise);
                if (set.size === 0)
                    this.running.delete(key);
            }
        };
        entry = {
            promise,
            waiters: revalidating ? 0 : group?.active ?? 1,
            startedAt,
            controller,
            tags: options?.tags,
            shouldCaches,
            trial,
            revalidating,
            noCache: false,
            frame,
        };
        this.inflight.set(key, entry);
        if (group)
            group.entry = entry;
        /** Remove our registration, unless a newer flight already owns the key. */
        const unregister = () => {
            if (this.inflight.get(key) === entry)
                this.inflight.delete(key);
        };
        const allowCache = (value) => {
            for (const rule of entry.shouldCaches) {
                if (!rule.fn(value))
                    return false;
            }
            // Predicates can invalidate or supersede a flight synchronously.
            return !isInvalidated();
        };
        promise.then((value) => {
            stopTracking();
            // Keep the flight visible during cache predicates. Unregister before
            // onSettle so an observer can invalidate, replace, or reread the result.
            if (!isInvalidated() && !cacheVetoes.has(controller.signal)) {
                notifyObserver(() => this.maybeCache(key, value, () => entry.tags, allowCache));
            }
            unregister();
            notifyObserver(() => this.onSettle?.(key, Date.now() - startedAt));
            this.processQueue();
        }, (err) => {
            stopTracking();
            unregister();
            notifyObserver(() => this.onSettle?.(key, Date.now() - startedAt, toError(err)));
            this.processQueue();
        });
        return this.waitWithSignal(key, entry, options?.signal, ownRules);
    }
    /**
     * Wait for a flight as one of its callers. If, while waiting, that flight
     * comes to wait for the execution we are part of, leave it and run `fn`
     * directly instead.
     */
    async joinFlight(key, entry, fn, options, parent, callerRules) {
        const signal = options?.signal;
        if (!parent) {
            return this.waitWithSignal(key, entry, signal, callerRules);
        }
        const unlink = this.link(parent, entry.frame);
        const detach = () => this.detachWaiter(key, entry, callerRules);
        if (signal?.aborted) {
            unlink();
            detach();
            throw abortError();
        }
        // Release the last waiter during abort(), before a same-tick successor joins.
        signal?.addEventListener("abort", detach, { once: true });
        try {
            for (;;) {
                const settled = await settledOrRecheck(entry.promise, parent, signal);
                // A newly observed writer join also woke readers waiting on
                // that writer. Let them drop their barrier edges before deciding
                // whether we still need to leave this flight and run twice.
                if (!settled && parent.owner === CALL && parent.parent?.kind === "mutate") {
                    await Promise.resolve();
                }
                if (signal?.aborted)
                    throw abortError();
                if (settled)
                    return await entry.promise;
                if (this.dependsOn(entry.frame, parent)) {
                    signal?.removeEventListener("abort", detach);
                    detach();
                    break;
                }
            }
        }
        finally {
            signal?.removeEventListener("abort", detach);
            unlink();
        }
        return this.direct(key, fn, options, parent);
    }
    waitWithSignal(key, entry, signal, callerRules) {
        if (!signal) {
            return entry.promise;
        }
        return new Promise((resolve, reject) => {
            if (signal.aborted) {
                this.detachWaiter(key, entry, callerRules);
                reject(abortError());
                return;
            }
            const listeners = listenersFor(entry.promise);
            const settled = () => {
                signal.removeEventListener("abort", onAbort);
                entry.promise.then(resolve, reject);
            };
            const onAbort = () => {
                listeners?.delete(settled);
                this.detachWaiter(key, entry, callerRules);
                reject(abortError());
            };
            if (!listeners)
                return settled();
            signal.addEventListener("abort", onAbort, { once: true });
            listeners.add(settled);
        });
    }
    detachWaiter(key, entry, callerRules) {
        if (callerRules) {
            for (const r of callerRules)
                entry.shouldCaches.delete(r);
        }
        entry.waiters--;
        if (!entry.revalidating && entry.waiters <= 0 && this.inflight.get(key) === entry) {
            // An abort listener can call back into the coalescer synchronously.
            this.inflight.delete(key);
            this.circuitBreaker?.release(entry.trial);
            entry.controller.abort();
            // The worker's settlement releases capacity and drains the queue.
        }
    }
    /**
     * Park a caller until capacity frees up. Callers queued for the same key
     * share one group, so they are served by a single execution.
     */
    enqueue(key, fn, options, parent) {
        if (options?.signal?.aborted) {
            return Promise.reject(abortError());
        }
        if (this.queuedCount >= this.maxQueueSize) {
            this.metrics.incQueueRejection();
            return Promise.reject(this.tagLocalRejection(key, new Error(`coalesce-async: queue is full (${this.maxQueueSize}). Request rejected.`)));
        }
        this.metrics.incQueued();
        let group = this.queuedByKey.get(key);
        if (!group) {
            group = { key, waiters: new Set(), controller: new AbortController(), active: 0 };
            this.queue.push(group);
            this.queuedByKey.set(key, group);
        }
        const ownGroup = group;
        const signal = options?.signal;
        return new Promise((resolve, reject) => {
            /** Leave the queue. Returns false if the group was already dispatched. */
            const leave = () => {
                if (!ownGroup.waiters.delete(waiter))
                    return false;
                this.queuedCount--;
                if (waiter.timer !== undefined)
                    clearTimeout(waiter.timer);
                if (ownGroup.waiters.size === 0 && this.queuedByKey.get(key) === ownGroup) {
                    this.queuedByKey.delete(key);
                    const idx = this.queue.indexOf(ownGroup);
                    if (idx !== -1)
                        this.queue.splice(idx, 1);
                }
                return true;
            };
            const onAbort = () => {
                waiter.aborted = true;
                if (!waiter.direct && !leave()) {
                    // Already dispatched: remove our shouldCache rule and cancel once nobody is left
                    if (waiter.shouldCacheRule && ownGroup.entry) {
                        ownGroup.entry.shouldCaches.delete(waiter.shouldCacheRule);
                    }
                    ownGroup.active--;
                    if (ownGroup.active > 0) {
                        if (ownGroup.entry)
                            ownGroup.entry.waiters--;
                    }
                    else {
                        ownGroup.controller.abort();
                    }
                }
                reject(abortError());
            };
            const waiter = {
                fn: fn,
                options: options && { ...options },
                parent,
                fallback: options?.fallback,
                shouldCacheRule: options?.shouldCache ? { fn: options.shouldCache } : undefined,
                aborted: false,
                resolve: (value) => {
                    signal?.removeEventListener("abort", onAbort);
                    resolve(value);
                },
                reject: (err) => {
                    signal?.removeEventListener("abort", onAbort);
                    reject(err);
                },
            };
            if (Number.isFinite(this.queueTimeoutMs)) {
                const deadline = Date.now() + this.queueTimeoutMs;
                const expireIfDue = () => {
                    if (Date.now() < deadline || !leave())
                        return;
                    this.metrics.incQueueRejection();
                    waiter.reject(this.tagLocalRejection(key, new Error(`coalesce-async: queue timeout (${this.queueTimeoutMs}ms) exceeded.`)));
                };
                const armQueueTimeout = () => {
                    waiter.timer = setTimeout(() => {
                        if (Date.now() < deadline && ownGroup.waiters.has(waiter))
                            armQueueTimeout();
                        else
                            expireIfDue();
                    }, Math.max(0, Math.min(deadline - Date.now(), MAX_TIMER_MS)));
                };
                waiter.expireIfDue = expireIfDue;
                armQueueTimeout();
            }
            signal?.addEventListener("abort", onAbort, { once: true });
            ownGroup.waiters.add(waiter);
            this.queuedCount++;
        });
    }
    /**
     * Drain the queue while there is capacity. A group that is satisfied
     * without occupying a slot (cache hit, piggyback, breaker rejection) does
     * not stop the loop, so later groups are never stranded.
     */
    processQueue() {
        let at = 0;
        while (at < this.queue.length && this.activeExecutions < this.maxInflight) {
            const group = this.queue[at];
            // A slot may open in a microtask before the timeout callback runs.
            for (const waiter of group.waiters)
                waiter.expireIfDue?.();
            if (this.queue[at] !== group)
                continue;
            // A key that cannot start yet (a mutation holds it, or its current
            // flight was invalidated and must end first) keeps its place in the
            // queue instead of taking a slot it cannot use — EXCEPT any waiter whose
            // enclosing execution is depended on by that barrier/flight, which must
            // break the cycle directly.
            const barrier = this.mutationBarriers.get(group.key);
            const barrierOwner = barrier && this.barrierFrames.get(barrier);
            const aheadList = this.aheadOf(group.key);
            const invalidatedFlight = this.inflight.get(group.key)?.noCache ? this.inflight.get(group.key) : undefined;
            if (group.waiters.size > 0 && (barrier || aheadList.length > 0 || invalidatedFlight)) {
                const cyclic = [];
                for (const w of group.waiters) {
                    if (!w.parent)
                        continue;
                    const blocksBarrier = barrierOwner ? this.dependsOn(barrierOwner, w.parent, true) : false;
                    const blocksAhead = aheadList.length > 0 && aheadList.every((a) => this.dependsOn(a.frame, w.parent, true));
                    const blocksFlight = invalidatedFlight ? this.dependsOn(invalidatedFlight.frame, w.parent) : false;
                    if (blocksBarrier || blocksAhead || blocksFlight)
                        cyclic.push(w);
                }
                if (cyclic.length > 0) {
                    for (const w of cyclic) {
                        group.waiters.delete(w);
                        w.direct = true;
                        this.queuedCount--;
                        if (w.timer !== undefined)
                            clearTimeout(w.timer);
                        this.runDirect(group.key, w.fn, w.options, w.parent).then((val) => {
                            if (!w.aborted)
                                w.resolve(val);
                        }, (err) => {
                            if (!w.aborted)
                                w.reject(err);
                        });
                    }
                    if (group.waiters.size === 0) {
                        this.queue.splice(at, 1);
                        if (this.queuedByKey.get(group.key) === group)
                            this.queuedByKey.delete(group.key);
                        continue;
                    }
                }
                at++;
                continue;
            }
            // A HALF_OPEN observer can synchronously start a write, cancel a
            // waiter or even drain the queue. Keep the live group and deadlines
            // intact until admission is stable. Hits and joins need no trial.
            let rejected;
            if (this.circuitBreaker && !this.inflight.has(group.key) &&
                !this.hasCached(group.key) && !this.hasStale(group.key)) {
                try {
                    // Run the state transition before picking the leader. Dispatch
                    // alone acquires the trial, after rechecking cache and joins.
                    this.circuitBreaker.check();
                }
                catch (err) {
                    this.metrics.incCircuitBreakerRejection();
                    rejected = Promise.reject(this.tagLocalRejection(group.key, err));
                }
                if (!rejected) {
                    for (const waiter of group.waiters)
                        waiter.expireIfDue?.();
                    const current = this.inflight.get(group.key);
                    if (this.queue[at] !== group || this.mutationBarriers.has(group.key) ||
                        this.aheadOf(group.key).length || current?.noCache ||
                        (!current && this.activeExecutions >= this.maxInflight))
                        continue;
                }
            }
            this.queue.splice(at, 1);
            if (this.queuedByKey.get(group.key) === group) {
                this.queuedByKey.delete(group.key);
            }
            const waiters = Array.from(group.waiters);
            group.waiters.clear();
            this.queuedCount -= waiters.length;
            for (const w of waiters) {
                if (w.timer !== undefined)
                    clearTimeout(w.timer);
            }
            if (waiters.length === 0)
                continue;
            group.active = waiters.length;
            // Pick the oldest surviving caller at dispatch. Departed callers
            // cannot contribute their origin, tags, cache rules, or parent frame.
            const leader = waiters[0];
            const groupRules = [];
            const tags = new Set();
            for (const w of waiters) {
                if (w.shouldCacheRule)
                    groupRules.push(w.shouldCacheRule);
                for (const tag of w.options?.tags ?? [])
                    tags.add(tag);
            }
            let result;
            try {
                result = rejected ?? this.dispatch(group.key, leader.fn, {
                    ...leader.options,
                    tags: Array.from(tags),
                    signal: group.controller.signal,
                    fallback: undefined,
                }, leader.parent, group, groupRules);
            }
            catch (err) {
                result = Promise.reject(err);
            }
            // From here on each queued caller is waiting for a real execution
            // (while queued there was none to point at).
            const flight = group.entry?.frame;
            let lateEdge = false;
            for (const w of waiters) {
                const fallback = w.fallback;
                if (!w.aborted && w.parent && flight) {
                    this.linked(w.parent, flight, result);
                    lateEdge = true;
                }
                result.then((val) => {
                    if (!w.aborted)
                        w.resolve(val);
                }, (err) => {
                    if (w.aborted)
                        return;
                    if (!fallback) {
                        w.reject(err);
                        return;
                    }
                    Promise.resolve()
                        .then(() => {
                        if (w.aborted)
                            throw err;
                        return fallback(toError(err));
                    })
                        .then((val) => {
                        if (!w.aborted)
                            w.resolve(val);
                    }, (fErr) => {
                        if (!w.aborted)
                            w.reject(fErr);
                    });
                });
            }
            if (lateEdge && flight)
                wakeWaiters(flight);
        }
    }
    maybeCache(key, value, tags, callShouldCache) {
        if (this.cacheDisabled)
            return;
        if (this.ttl <= 0 && this.swr <= 0)
            return;
        try {
            if (this.shouldCache && !this.shouldCache(value, key))
                return;
            if (callShouldCache && !callShouldCache(value))
                return;
        }
        catch {
            // An unusable predicate vetoes caching without failing the caller.
            return;
        }
        const existing = this.peekCache(key);
        if (existing) {
            this.cache.delete(key);
            this.cleanUpCacheEntry(key, existing);
        }
        const now = Date.now();
        const ttlExpiresAt = now + this.ttl;
        const entry = {
            key,
            value,
            ttlExpiresAt,
            swrExpiresAt: ttlExpiresAt + this.swr,
        };
        this.cache.set(key, entry);
        const currentTags = typeof tags === "function" ? tags() : tags;
        if (currentTags?.length)
            this.indexTags(key, currentTags);
        if (Number.isFinite(entry.swrExpiresAt))
            this.armExpiry(entry);
        notifyObserver(() => this.onCacheStored(key, value));
    }
    /** Drop only this stored value. A concurrent replacement may still be valid. */
    removeCachedValue(key, value) {
        const entry = this.peekCache(key);
        if (entry && Object.is(entry.value, value)) {
            this.cache.delete(key);
            this.cleanUpCacheEntry(key, entry);
        }
    }
    /** Subclasses can watch resources owned by an admitted cache entry. */
    onCacheStored(_key, _value) { }
    /** Called when that value expires, is replaced, evicted, or invalidated. */
    onCacheRemoved(_key, _value) { }
    cleanUpCacheEntry(key, entry) {
        clearTimeout(entry.timer);
        this.removeKeyTags(key);
        notifyObserver(() => this.onCacheRemoved(key, entry.value));
    }
    armExpiry(entry) {
        const delay = Math.max(0, Math.min(entry.swrExpiresAt - Date.now(), MAX_TIMER_MS));
        // Even a weak callback can inherit an active frame through async storage.
        // Clear both stores while scheduling when a custom context nests in the default.
        const schedule = () => setTimeout(Coalescer.expire, delay, new WeakRef(this), new WeakRef(entry));
        const outsideDefault = () => asyncContext?.getStore() ? asyncContext.run(undefined, schedule) : schedule();
        const timer = this.context !== asyncContext && this.context?.getStore()
            ? this.context.run(undefined, outsideDefault)
            : outsideDefault();
        entry.timer = timer;
        if (typeof timer === "object" && timer !== null && "unref" in timer) {
            timer.unref();
        }
    }
    static expire(owner, ref) {
        const c = owner.deref();
        const entry = ref.deref();
        if (!c || !entry || c.peekCache(entry.key) !== entry)
            return;
        const { key } = entry;
        if (Date.now() < entry.swrExpiresAt) {
            // Long lifetimes require multiple hops to stay within setTimeout's range.
            c.armExpiry(entry);
            return;
        }
        c.cache.delete(key);
        c.cleanUpCacheEntry(key, entry);
        notifyObserver(() => c.onExpire?.(key));
    }
    removeKeyTags(key) {
        const tags = this.keyToTags.get(key);
        if (tags) {
            for (const t of tags) {
                const keySet = this.tagToKeys.get(t);
                if (keySet) {
                    keySet.delete(key);
                    if (keySet.size === 0)
                        this.tagToKeys.delete(t);
                }
            }
            this.keyToTags.delete(key);
        }
    }
}
