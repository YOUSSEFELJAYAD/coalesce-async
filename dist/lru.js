/**
 * Zero-dependency Bounded LRU Cache Map.
 *
 * Implements Least Recently Used eviction with O(1) get, set, delete.
 * Uses JavaScript's built-in Map insertion-order guarantee to maintain recency.
 */
export class LruCache {
    capacity;
    items = new Map();
    onEvict;
    constructor(capacity, onEvict) {
        this.capacity = Number.isNaN(capacity) || capacity <= 0 ? 0 : Math.floor(capacity);
        this.onEvict = onEvict;
    }
    get(key) {
        if (!this.items.has(key))
            return undefined;
        const val = this.items.get(key);
        // Refresh recency: delete and re-insert at end
        this.items.delete(key);
        this.items.set(key, val);
        return val;
    }
    /** Read without refreshing recency (for introspection). */
    peek(key) {
        return this.items.get(key);
    }
    set(key, value) {
        if (this.capacity <= 0)
            return;
        const evicted = [];
        if (this.items.has(key)) {
            this.items.delete(key);
        }
        while (this.items.size >= this.capacity) {
            // Evict oldest (first item in Map iterator)
            const oldest = this.items.keys().next();
            if (oldest.done)
                break;
            const oldestKey = oldest.value;
            const oldestVal = this.items.get(oldestKey);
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
    has(key) {
        return this.items.has(key);
    }
    delete(key) {
        return this.items.delete(key);
    }
    clear() {
        this.items.clear();
    }
    get size() {
        return this.items.size;
    }
    keys() {
        return this.items.keys();
    }
    values() {
        return this.items.values();
    }
    entries() {
        return this.items.entries();
    }
    [Symbol.iterator]() {
        return this.items.entries();
    }
}
