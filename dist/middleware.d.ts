/**
 * HTTP Web Framework Middlewares (Express/Connect and Web Standard Request/Response).
 *
 * Intercepts incoming GET/HEAD requests, canonicalizes the URL, and coalesces
 * concurrent identical requests across multiple clients.
 *
 * Safety model:
 * - Caller identity is part of the key. Requests whose Authorization, Cookie,
 *   Proxy-Authorization or X-Api-Key headers differ never share a response,
 *   so a coalesced request cannot skip authentication or read another user's
 *   data. A TLS client certificate (mTLS) is part of the key automatically.
 *   For any other scheme (client IP, session object, AsyncLocalStorage/WeakMap
 *   side tables, ...) return a caller id from the `identity` option.
 * - Host / forwarding headers are part of the key, so one host or tenant never
 *   receives (or poisons the cache with) a response built for another.
 * - Range and conditional headers are part of the key: a 206 or 304 is only
 *   ever given to a request that asked for it.
 * - The response's `Vary` header is honoured: a response is only given to a
 *   request whose values for the listed request headers match the request
 *   that produced it (`Vary: *` is never shared). The middleware remembers
 *   each route's `Vary` and keys later requests on those headers, so every
 *   variant is coalesced and cached on its own.
 * - A response that sets a cookie, or is marked `private` / `no-store`, was
 *   made for one request only: it is neither shared with requests waiting
 *   behind it nor cached. Those requests run their own handler.
 * - Only successful (2xx/3xx), cacheable responses are kept for the TTL (no
 *   1xx/4xx/5xx, nothing marked `no-cache` / `max-age=0` / already expired).
 *   Per-response cacheability checks apply whether the middleware creates the
 *   Coalescer or you pass your own instance; the default `maxEntries: 500`
 *   bound applies when the middleware creates the Coalescer (configure
 *   `maxEntries` directly on a passed-in `Coalescer`).
 *
 * - Request headers the handler READS are tracked (`headerMode: "auto"`, the
 *   Express default): whatever a handler looks at while producing a response
 *   becomes part of that response's identity, exactly as if it had been
 *   announced in `Vary`, with no configuration. A handler that enumerates all
 *   headers is keyed on all of them (preserving any explicitly read headers).
 *   The Web-standard middleware cannot observe the handler, so it keys on
 *   every request header except noise/client-IP headers (`headerMode: "all"`).
 * - In the Express/Connect middleware, anything earlier middleware attached to
 *   the request (`req.user`, `req.ctx`, `req.account`, `req.session`,
 *   `res.locals`, ...) is part of the key: every property that is not a
 *   standard Node / Express request field is treated as state the response may
 *   depend on. (State kept outside `req`/`res.locals`, such as in a `WeakMap`
 *   or `AsyncLocalStorage`, must be surfaced through `identity`.)
 */
import { Coalescer, type CoalescerOptions } from "./coalescer.js";
import { type CanonicalHttpKeyOptions } from "./canonical.js";
/**
 * HTTP handlers are single-use. Retry downstream calls inside the handler
 * instead of setting `retry` here. A `shouldCache` callback receives the
 * captured status, headers and body (or a passthrough marker).
 */
export interface MiddlewareOptions extends CoalescerOptions, CanonicalHttpKeyOptions {
    /** HTTP methods to coalesce. Default: ['GET', 'HEAD'] */
    methods?: string[];
    /** Replaces built-in keying. Separate callers with different credentials.
     * `identity`, an explicit `headerMode` and response `Vary` still apply. */
    keyGenerator?: (req: any) => string;
    /**
     * Set to true ONLY for fully public endpoints where credentials do not
     * influence the response: identity headers are then left out of the key.
     * Default: false
     */
    ignoreIdentityHeaders?: boolean;
    /**
     * Return a value identifying the caller when it is not carried by a header
     * (client IP, `req.user.id`, tenant, ...). Requests are only grouped with
     * requests returning the same identity. The value is hashed into the key.
     */
    identity?: (req: any) => unknown;
    /**
     * Largest response body (bytes) that is captured and shared. Bigger or
     * streamed responses are not shared: waiting requests run their own handler.
     * Default: 1 MiB
     */
    maxBodyBytes?: number;
    /**
     * Largest response body (bytes) that is kept in the TTL cache.
     * Default: 256 KiB
     */
    maxCachedBodyBytes?: number;
    /**
     * Milliseconds before followers run their own handler (default 30000).
     * A slow Web body continues streaming to the foreground leader. Only
     * a detached background refresh cancels the upstream body on timeout.
     */
    handlerTimeoutMs?: number;
    /**
     * Which request headers decide whether two requests may share a response.
     * - "auto"   (Express default): the built-in lists, `includeHeaders`, the
     *            response's `Vary`, plus every header the handler actually reads.
     * - "all"    (Web default): every request header except `ignoreHeaders`,
     *            connection/tracing noise, and client-IP proxy headers
     *            (`x-forwarded-for`, `x-real-ip`, `x-client-ip`, `true-client-ip`,
     *            `cf-connecting-ip`). Pass `includeHeaders` or `identity` if a
     *            handler varies on client IP. Safest, least sharing.
     * - "listed": only the built-in lists, `includeHeaders` and `Vary`. Use it
     *            when you know your handlers depend on nothing else.
     */
    headerMode?: "auto" | "all" | "listed";
    /**
     * Headers that never influence your responses (for "auto" and "all"), in
     * addition to connection-level and tracing headers.
     */
    ignoreHeaders?: string[];
    /**
     * Express/Connect request properties set by earlier middleware that never influence your
     * responses (e.g. a per-request timer), in addition to the built-in list
     * of request ids and loggers. Every other non-standard property on the
     * request is part of the key.
     */
    ignoreRequestProps?: string[];
}
export type ExpressCoalesceMiddleware = ((req: any, res: any, next: (err?: any) => void) => void) & {
    readonly coalescer: Coalescer;
};
/**
 * Express / Connect compatible middleware.
 *
 * Deduplicates concurrent incoming HTTP requests matching configured methods.
 * Request headers, TLS certificates, and non-standard properties attached to
 * `req`/`res.locals` are included in the key; state kept outside `req`/`res.locals`
 * (e.g. in a `WeakMap` or `AsyncLocalStorage`) must be passed via `identity`.
 */
export declare function createExpressMiddleware(coalescerOrOpts?: Coalescer | MiddlewareOptions, maybeOpts?: MiddlewareOptions): ExpressCoalesceMiddleware;
export type WebCoalesceMiddleware = ((req: {
    method: string;
    url: string;
    headers: Headers;
}, next: () => Promise<Response>) => Promise<Response>) & {
    readonly coalescer: Coalescer;
};
/**
 * Web Standard middleware: `(req, next) => Promise<Response>`
 * (adapt for Hono, Remix, Next.js, or Workers route handlers).
 */
export declare function createWebMiddleware(coalescerOrOpts?: Coalescer | MiddlewareOptions, maybeOpts?: MiddlewareOptions): WebCoalesceMiddleware;
