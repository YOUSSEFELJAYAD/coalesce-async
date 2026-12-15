/**
 * Zero-dependency Bounded LRU Cache Map.
 *
 * Implements Least Recently Used eviction with O(1) get, set, delete.
 * Uses JavaScript's built-in Map insertion-order guarantee to maintain recency.
 */
export declare class LruCache<K, V> {
    private readonly capacity;
    private readonly items;
    private readonly onEvict?;
    constructor(capacity: number, onEvict?: (key: K, value: V) => void);
    get(key: K): V | undefined;
    /** Read without refreshing recency (for introspection). */
    peek(key: K): V | undefined;
    set(key: K, value: V): void;
    has(key: K): boolean;
    delete(key: K): boolean;
    clear(): void;
    get size(): number;
    keys(): IterableIterator<K>;
    values(): IterableIterator<V>;
    entries(): IterableIterator<[K, V]>;
    [Symbol.iterator](): IterableIterator<[K, V]>;
}
