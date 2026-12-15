/**
 * DataLoader-style Batching engine for micro-aggregating individual calls
 * into single bulk queries (e.g. SELECT WHERE id IN (...)).
 */

import { stringifyRequest } from "./key.js";

export interface BatcherOptions<K, V> {
  /**
   * Batch execution function. Receives an array of unique keys and must return
   * an array of results of the same length and matching order.
   * Elements can be values or Error instances.
   */
  batchFn: (keys: K[]) => Promise<(V | Error)[]>;

  /** Maximum keys to package into a single batch execution. Default: 100 */
  maxBatchSize?: number;

  /** Milliseconds to buffer keys in the tick before dispatching. Default: 0 (next microtask tick) */
  delayMs?: number;

  /**
   * Custom function to serialize key K to string for internal map deduplication.
   * Default: order-independent request keys that include own fields even with toJSON.
   */
  keySerializer?: (key: K) => string;
}

interface Waiter<K, V> {
  key: K;
  resolve: (value: V) => void;
  reject: (reason?: unknown) => void;
}

interface PendingGroup<K, V> {
  serialized: string;
  waiters: Waiter<K, V>[];
}

const isError = (Error as ErrorConstructor & { isError?: (value: unknown) => boolean }).isError;
const MAX_TIMER_MS = 2 ** 31 - 1;

export class Batcher<K, V> {
  /** Pending unique keys in insertion order, keyed by their serialized form. */
  private pending = new Map<string, PendingGroup<K, V>>();
  private scheduled = false;
  private timer?: ReturnType<typeof setTimeout>;
  private readonly batchFn: (keys: K[]) => Promise<(V | Error)[]>;
  private readonly maxBatchSize: number;
  private readonly delayMs: number;
  private readonly keySerializer?: (key: K) => string;

  constructor(opts: BatcherOptions<K, V>) {
    this.batchFn = opts.batchFn;
    const size = Math.floor(opts.maxBatchSize ?? 100);
    // A size below 1 (or NaN) could never drain the queue.
    this.maxBatchSize = size >= 1 ? size : 100;
    const rawDelay = opts.delayMs ?? 0;
    this.delayMs = Number.isNaN(rawDelay) || rawDelay <= 0 ? 0 : Math.min(rawDelay, MAX_TIMER_MS);
    this.keySerializer = opts.keySerializer;
  }

  private serialize(waiter: Waiter<K, V>): string {
    return this.keySerializer ? this.keySerializer(waiter.key) : stringifyRequest(waiter.key, Infinity, waiter);
  }

  /**
   * Load an individual item. Coalesces with other `load()` calls in the same microtask/tick.
   */
  load(key: K): Promise<V> {
    return new Promise<V>((resolve, reject) => {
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
      } else {
        this.schedule();
      }
    });
  }

  /**
   * Load multiple items in parallel.
   */
  async loadMany(keys: K[]): Promise<V[]> {
    return Promise.all(keys.map((k) => this.load(k)));
  }

  private schedule(): void {
    if (this.scheduled) return;
    this.scheduled = true;
    if (this.delayMs <= 0) {
      queueMicrotask(() => {
        this.scheduled = false;
        this.dispatch();
      });
    } else {
      this.timer = setTimeout(() => {
        this.timer = undefined;
        this.scheduled = false;
        this.dispatch();
      }, this.delayMs);
    }
  }

  /** Dispatch queued items */
  private dispatch(): void {
    if (this.pending.size === 0) return;

    const batch: PendingGroup<K, V>[] = [];
    for (const [serialized, group] of this.pending) {
      batch.push(group);
      this.pending.delete(serialized);
      if (batch.length >= this.maxBatchSize) break;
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
        if (key === null || (typeof key !== "object" && typeof key !== "function")) return true;
        try {
          if (this.serialize(waiter) === group.serialized) return true;
          throw new TypeError("Batcher key changed before dispatch");
        } catch (err) {
          waiter.reject(err);
          return false;
        }
      });
      return group.waiters.length > 0;
    });
    if (ready.length) void this.run(ready);
  }

  private async run(batch: PendingGroup<K, V>[]): Promise<void> {
    const expectedCount = batch.length;
    const uniqueKeys = batch.map((group) => group.waiters[0].key);

    try {
      const results = await this.batchFn(uniqueKeys);

      if (!Array.isArray(results)) {
        throw new Error(
          `Batcher batchFn returned a non-array (${results === null ? "null" : typeof results}) for ${expectedCount} keys. Arrays must match in size.`
        );
      }
      if (results.length !== expectedCount) {
        throw new Error(
          `Batcher batchFn returned ${results.length} items for ${expectedCount} keys. Arrays must match in size.`
        );
      }

      for (let i = 0; i < batch.length; i++) {
        const res = results[i];
        for (const waiter of batch[i].waiters) {
          if (res instanceof Error || isError?.(res)) {
            waiter.reject(res);
          } else {
            waiter.resolve(res);
          }
        }
      }
    } catch (batchError) {
      // If the entire batch call throws, reject all waiters in this batch
      for (const group of batch) {
        for (const waiter of group.waiters) {
          waiter.reject(batchError);
        }
      }
    }
  }
}
