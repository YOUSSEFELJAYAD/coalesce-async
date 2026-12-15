/**
 * DataLoader-style Batching engine for micro-aggregating individual calls
 * into single bulk queries (e.g. SELECT WHERE id IN (...)).
 */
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
export declare class Batcher<K, V> {
    /** Pending unique keys in insertion order, keyed by their serialized form. */
    private pending;
    private scheduled;
    private timer?;
    private readonly batchFn;
    private readonly maxBatchSize;
    private readonly delayMs;
    private readonly keySerializer?;
    constructor(opts: BatcherOptions<K, V>);
    private serialize;
    /**
     * Load an individual item. Coalesces with other `load()` calls in the same microtask/tick.
     */
    load(key: K): Promise<V>;
    /**
     * Load multiple items in parallel.
     */
    loadMany(keys: K[]): Promise<V[]>;
    private schedule;
    /** Dispatch queued items */
    private dispatch;
    private run;
}
