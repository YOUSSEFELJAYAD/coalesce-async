/**
 * DataLoader-style Batching engine for micro-aggregating individual calls
 * into single bulk queries (e.g. SELECT WHERE id IN (...)).
 */
import { stringifyRequest } from "./key.js";
const isError = Error.isError;
const MAX_TIMER_MS = 2 ** 31 - 1;
export class Batcher {
    /** Pending unique keys in insertion order, keyed by their serialized form. */
    pending = new Map();
    scheduled = false;
    timer;
    batchFn;
    maxBatchSize;
    delayMs;
    keySerializer;
    constructor(opts) {
        this.batchFn = opts.batchFn;
        const size = Math.floor(opts.maxBatchSize ?? 100);
        // A size below 1 (or NaN) could never drain the queue.
        this.maxBatchSize = size >= 1 ? size : 100;
        const rawDelay = opts.delayMs ?? 0;
        this.delayMs = Number.isNaN(rawDelay) || rawDelay <= 0 ? 0 : Math.min(rawDelay, MAX_TIMER_MS);
        this.keySerializer = opts.keySerializer;
    }
    serialize(waiter) {
        return this.keySerializer ? this.keySerializer(waiter.key) : stringifyRequest(waiter.key, Infinity, waiter);
    }
    /**
     * Load an individual item. Coalesces with other `load()` calls in the same microtask/tick.
     */
    load(key) {
        return new Promise((resolve, reject) => {
            // Serialise here: a key that cannot be serialised rejects its own
            // caller only, instead of failing (and hanging) a whole batch.
            const waiter = { key, resolve, reject };
            const serialized = this.serialize(waiter);
            if (typeof serialized !== "string") {
                throw new TypeError("Batcher keySerializer must return a string.");
            }
            const existing = this.pending.get(serialized);
            if (existing) {
                existing.waiters.push(waiter);
                return;
            }
            this.pending.set(serialized, { serialized, waiters: [waiter] });
            if (this.pending.size >= this.maxBatchSize) {
                this.dispatch();
            }
            else {
                this.schedule();
            }
        });
    }
    /**
     * Load multiple items in parallel.
     */
    async loadMany(keys) {
        return Promise.all(keys.map((k) => this.load(k)));
    }
    schedule() {
        if (this.scheduled)
            return;
        this.scheduled = true;
        if (this.delayMs <= 0) {
            queueMicrotask(() => {
                this.scheduled = false;
                this.dispatch();
            });
        }
        else {
            this.timer = setTimeout(() => {
                this.timer = undefined;
                this.scheduled = false;
                this.dispatch();
            }, this.delayMs);
        }
    }
    /** Dispatch queued items */
    dispatch() {
        if (this.pending.size === 0)
            return;
        const batch = [];
        for (const [serialized, group] of this.pending) {
            batch.push(group);
            this.pending.delete(serialized);
            if (batch.length >= this.maxBatchSize)
                break;
        }
        if (this.timer !== undefined) {
            // Nothing is left for the pending timer; a later load() must get its
            // own full delay rather than inherit the remainder of this one.
            clearTimeout(this.timer);
            this.timer = undefined;
            this.scheduled = false;
        }
        // Keep valid duplicates even when the original caller changed its
        // object while the batch was buffered. Preserve native key instances.
        const ready = batch.filter(group => {
            group.waiters = group.waiters.filter(waiter => {
                const key = waiter.key;
                if (key === null || (typeof key !== "object" && typeof key !== "function"))
                    return true;
                try {
                    if (this.serialize(waiter) === group.serialized)
                        return true;
                    throw new TypeError("Batcher key changed before dispatch");
                }
                catch (err) {
                    waiter.reject(err);
                    return false;
                }
            });
            return group.waiters.length > 0;
        });
        if (ready.length)
            void this.run(ready);
    }
    async run(batch) {
        const expectedCount = batch.length;
        const uniqueKeys = batch.map((group) => group.waiters[0].key);
        try {
            const results = await this.batchFn(uniqueKeys);
            if (!Array.isArray(results)) {
                throw new Error(`Batcher batchFn returned a non-array (${results === null ? "null" : typeof results}) for ${expectedCount} keys. Arrays must match in size.`);
            }
            if (results.length !== expectedCount) {
                throw new Error(`Batcher batchFn returned ${results.length} items for ${expectedCount} keys. Arrays must match in size.`);
            }
            for (let i = 0; i < batch.length; i++) {
                const res = results[i];
                for (const waiter of batch[i].waiters) {
                    if (res instanceof Error || isError?.(res)) {
                        waiter.reject(res);
                    }
                    else {
                        waiter.resolve(res);
                    }
                }
            }
        }
        catch (batchError) {
            // If the entire batch call throws, reject all waiters in this batch
            for (const group of batch) {
                for (const waiter of group.waiters) {
                    waiter.reject(batchError);
                }
            }
        }
    }
}
