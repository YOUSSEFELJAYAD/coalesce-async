/**
 * Zero-dependency Bounded LRU Cache Map.
 *
 * Implements Least Recently Used eviction with O(1) get, set, delete.
 * Uses JavaScript's built-in Map insertion-order guarantee to maintain recency.
 */

export class LruCache<K, V> {
  private readonly capacity: number;
  private readonly items = new Map<K, V>();
  private readonly onEvict?: (key: K, value: V) => void;

  constructor(capacity: number, onEvict?: (key: K, value: V) => void) {
    this.capacity = Number.isNaN(capacity) || capacity <= 0 ? 0 : Math.floor(capacity);
    this.onEvict = onEvict;
  }

  get(key: K): V | undefined {
    if (!this.items.has(key)) return undefined;
    const val = this.items.get(key)!;

    // Refresh recency: delete and re-insert at end
    this.items.delete(key);
    this.items.set(key, val);
    return val;
  }

  /** Read without refreshing recency (for introspection). */
  peek(key: K): V | undefined {
    return this.items.get(key);
  }

  set(key: K, value: V): void {
    if (this.capacity <= 0) return;

    const evicted: Array<[K, V]> = [];
    if (this.items.has(key)) {
      this.items.delete(key);
    }
    while (this.items.size >= this.capacity) {
      // Evict oldest (first item in Map iterator)
      const oldest = this.items.keys().next();
      if (oldest.done) break;
      const oldestKey = oldest.value;
      const oldestVal = this.items.get(oldestKey)!;
      this.items.delete(oldestKey);
      evicted.push([oldestKey, oldestVal]);
    }

    this.items.set(key, value);
    if (this.onEvict) {
      for (const [k, v] of evicted) {
        this.onEvict(k, v);
      }
    }
  }

  has(key: K): boolean {
    return this.items.has(key);
  }

  delete(key: K): boolean {
    return this.items.delete(key);
  }

  clear(): void {
    this.items.clear();
  }

  get size(): number {
    return this.items.size;
  }

  keys(): IterableIterator<K> {
    return this.items.keys();
  }

  values(): IterableIterator<V> {
    return this.items.values();
  }

  entries(): IterableIterator<[K, V]> {
    return this.items.entries();
  }

  [Symbol.iterator](): IterableIterator<[K, V]> {
    return this.items.entries();
  }
}
