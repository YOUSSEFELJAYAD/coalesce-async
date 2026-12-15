/**
 * HTTP convenience wrapper — deduplicates fetch() calls automatically.
 *
 * Uses the core Coalescer under the hood, generating keys from the request
 * method + URL + caller identity. Supports AbortSignal pass-through.
 *
 * Safety defaults:
 * - Only GET and HEAD are coalesced. Other methods go straight to fetch().
 * - Every request header is part of the key (credentials, tenant headers,
 *   Accept, Range, conditional headers, ...), except pure tracing headers.
 *   Two calls are only coalesced when they would send the same request.
 * - Response-shaping options (`redirect`, `credentials`, `mode`, `cache`, a
 *   custom `dispatcher`, ...) are part of the key too.
 * - Followers fetch their own private, no-store, Set-Cookie or unsafe Vary
 *   responses. TTL storage is bounded by maxEntries (default 500).
 */
import { Coalescer, type CoalescerOptions } from "./coalescer.js";
type FetchInput = string | Request | URL;
export interface FetchWrapperOptions extends CoalescerOptions {
    /**
     * Custom key function. Receives the same args as fetch().
     * Return a string key; requests with the same key are coalesced.
     * When provided, YOU are responsible for separating callers with
     * different credentials.
     */
    keyFn?: (input: FetchInput, init?: RequestInit) => string;
    /**
     * HTTP methods to coalesce. Default: ['GET', 'HEAD'].
     * Adding non-idempotent methods means two identical concurrent writes
     * are sent only once; requests whose body is not a string are never
     * coalesced because they cannot be keyed.
     */
    methods?: string[];
    /**
     * Request headers to leave out of the key, in addition to the built-in
     * tracing headers. Only list headers that never change the response.
     */
    ignoreHeaders?: string[];
    /** Headers that must be part of the key even if they are tracing headers or listed in `ignoreHeaders`. */
    includeHeaders?: string[];
    /**
     * Largest response body kept for the TTL. A cached response holds its whole
     * body in memory, so bigger ones are passed on but not cached.
     * Default: 5 MiB
     */
    maxCachedBodyBytes?: number;
}
/**
 * Creates a deduplicating `fetch` function.
 *
 * @example
 * ```ts
 * import { coalescedFetch } from "coalesce-async";
 *
 * const fetch = coalescedFetch();
 *
 * // These two fire only ONE network request:
 * const [a, b] = await Promise.all([
 *   fetch("https://api.example.com/users/1"),
 *   fetch("https://api.example.com/users/1"),
 * ]);
 *
 * // With per-caller abort:
 * const ctrl = new AbortController();
 * fetch("https://api.example.com/users/1", { signal: ctrl.signal });
 * ctrl.abort(); // only THIS caller aborts
 * ```
 */
export declare function coalescedFetch(opts?: FetchWrapperOptions, baseFetch?: typeof globalThis.fetch): {
    (input: FetchInput, init?: RequestInit): Promise<Response>;
    coalescer: Coalescer;
};
export {};
