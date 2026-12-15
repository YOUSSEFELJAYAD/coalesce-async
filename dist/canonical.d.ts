/**
 * Canonical URL query normalizer and HTTP request key generator.
 *
 * Normalizes query string parameter ordering and strips cache-busting
 * parameters, WITHOUT changing which resource the path refers to.
 */
export interface CanonicalHttpKeyOptions {
    /** Headers to include in key (all others ignored). If omitted, headers are ignored. */
    includeHeaders?: string[];
    /**
     * Query parameters to strip before keying. Replaces the default list
     * (`_t`, `_`, `nocache`); pass `[]` to strip nothing.
     */
    stripQueryParams?: string[];
}
/**
 * Parameters that only ever exist to defeat caches. Names that commonly carry
 * meaning (`timestamp`, `cb`, ...) are deliberately NOT stripped by default:
 * removing them would make different requests share one response.
 */
export declare const DEFAULT_STRIP_QUERY: Set<string>;
/**
 * Request headers that identify the caller. Responses must never be shared
 * between requests whose values for these headers differ.
 */
export declare const IDENTITY_HEADERS: readonly string[];
/**
 * Request headers that change WHICH response is sent for the same URL:
 * a `Range` request gets a 206 with part of the body, a conditional request
 * may get an empty 304. Such a response must never be handed to a request
 * that did not ask for it, so these are always part of HTTP keys.
 */
export declare const VARIANT_HEADERS: readonly string[];
/**
 * Request headers a server commonly uses to decide which site / tenant /
 * scheme a request is for, or to build absolute links in the response.
 * A server-side key that left them out would let a request for one host
 * receive (or poison the cache with) a response built for another.
 */
export declare const ROUTING_HEADERS: readonly string[];
/**
 * Normalizes a URL for keying: sorts query parameters by name and strips
 * cache-busting parameters.
 *
 * Absolute HTTP(S) URLs use lowercase scheme and host and default to a
 * slash for an empty path. Empty query pairs are removed, whitespace is
 * percent-encoded and fragments are preserved. Paths keep their case,
 * slashes and dot segments. Equal and bracket-related query names retain
 * their relative order and the original encoding of each pair.
 */
export declare function normalizeUrlQuery(rawUrl: string, stripParams?: string[]): string;
/**
 * Hash of the selected request headers, or "" when none of them is present.
 * Values are hashed so credentials never appear inside keys (which end up in
 * logs, metrics callbacks and trace attributes).
 */
export declare function headerKeyPart(headers: Record<string, string | string[] | undefined> | undefined, names: readonly string[]): string;
/**
 * Generates a canonical deduplication key for an HTTP request.
 *
 * Ensures:
 * - `GET /items?b=2&a=1` and `GET /items?a=1&b=2` produce the exact same key.
 * - Headers are allowlisted via `opts.includeHeaders` (omitting `includeHeaders`
 *   ignores ALL headers, including `Authorization` and `Cookie`; pass
 *   `IDENTITY_HEADERS`, `ROUTING_HEADERS`, and `VARIANT_HEADERS` when keying
 *   caller requests).
 * - Non-GET/HEAD bodies are hashed, including the empty string.
 *
 * Shape: `METHOD:url[ h:<hash>][ b:<hash>]`. Parts after the URL are separated
 * by a space, which the normalized URL can never contain, so no URL text can
 * imitate another request's header or body part.
 */
export declare function canonicalHttpKey(method: string, url: string, body?: string | null, headers?: Record<string, string | string[] | undefined>, opts?: CanonicalHttpKeyOptions): string;
