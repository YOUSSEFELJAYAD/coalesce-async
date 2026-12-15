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
import { Coalescer } from "./coalescer.js";
import { headerKeyPart } from "./canonical.js";
import { httpKey, strongHash, stableStringify, identityOf } from "./key.js";
/**
 * Headers that differ on every call without changing the response.
 * Keying on them would defeat coalescing entirely.
 */
const TRACING_HEADERS = new Set([
    "traceparent",
    "tracestate",
    "b3",
    "x-b3-traceid",
    "x-b3-spanid",
    "x-b3-parentspanid",
    "x-b3-sampled",
    "x-b3-flags",
    "x-request-id",
    "x-correlation-id",
    "request-id",
    "x-amzn-trace-id",
    "x-cloud-trace-context",
    "x-datadog-trace-id",
    "x-datadog-parent-id",
    "x-datadog-sampling-priority",
    "sentry-trace",
    "uber-trace-id",
]);
/** fetch() options that change what comes back, with their default values. */
const RESPONSE_SHAPING_OPTIONS = {
    redirect: "follow",
    credentials: "same-origin",
    mode: "cors",
    cache: "default",
    integrity: "",
    referrer: "about:client",
    referrerPolicy: "",
};
/**
 * The URL as fetch() will actually request it. fetch() drops tabs and line
 * breaks, trims the ends and resolves the path, so "/a\tb" is "/ab" and not
 * "/a%09b"; the key has to make the same distinction.
 */
function sentUrl(url) {
    try {
        return new URL(url, globalThis.document?.baseURI ?? globalThis.location?.href);
    }
    catch {
        return undefined;
    }
}
/** Fetch reads dictionary members even when inherited or non-enumerable.
 * Read each option once, before keying or asynchronous dispatch. */
function snapshotInit(init) {
    if (!init)
        return {};
    const snapshot = { ...init };
    for (const name of [
        "method", "headers", "body", "signal", "dispatcher", "agent", "keepalive", "duplex",
        ...Object.keys(RESPONSE_SHAPING_OPTIONS),
    ]) {
        if (!Object.hasOwn(snapshot, name) && name in init)
            snapshot[name] = Reflect.get(init, name);
    }
    return snapshot;
}
function describeRequest(input, init) {
    // Cross-realm Request/URL objects need not share our constructors.
    const req = typeof input === "object" && "url" in input ? input : undefined;
    const raw = typeof input === "string" ? input : "href" in input ? input.href : input.url;
    const parsed = sentUrl(raw);
    const href = parsed?.href ?? raw.replace(/[\t\n\r]/g, "").trim();
    // URL.href can retain literal spaces in an opaque path. Escape them
    // without confusing literal spaces with an existing %20 in that path.
    const url = href.replace(/\s/g, c => encodeURIComponent(c));
    const rawMethod = init?.method ?? req?.method ?? "GET";
    const method = rawMethod.toUpperCase();
    // As in fetch(): `init.headers`, when given, REPLACES the Request's headers
    const merged = new Headers(init?.headers ?? req?.headers);
    const headers = Object.create(null);
    merged.forEach((value, name) => {
        headers[name] = value;
    });
    const rawBody = init?.body;
    const requestHasBody = req?.body != null && rawBody == null;
    const body = typeof rawBody === "string" ? rawBody : null;
    const keyable = !parsed?.username && !parsed?.password && !req?.bodyUsed && !req?.body?.locked &&
        !requestHasBody && (rawBody == null || typeof rawBody === "string") &&
        !(body !== null && (method === "GET" || method === "HEAD")) && req?.mode !== "navigate";
    const options = {};
    for (const [name, defaultValue] of Object.entries(RESPONSE_SHAPING_OPTIONS)) {
        const value = init?.[name] ?? req?.[name];
        if (value !== undefined && value !== null && String(value) !== defaultValue) {
            options[name] = String(value);
        }
    }
    // Fetch normalizes only the six standard methods. Extension verbs are case sensitive.
    if (!/^(DELETE|GET|HEAD|OPTIONS|POST|PUT)$/.test(method) && rawMethod !== method) {
        options.method = rawMethod;
    }
    if (url !== href)
        options.opaquePath = strongHash(href);
    // A custom connection pool / proxy / agent decides where the request goes.
    // It cannot be compared by value, so calls only coalesce on the same instance.
    for (const name of ["dispatcher", "agent"]) {
        const value = init?.[name];
        if (value !== undefined && value !== null) {
            options[name] = typeof value === "object" || typeof value === "function" ? identityOf(value) : String(value);
        }
    }
    // Snapshot what we keyed before the async dispatch. Adding a group
    // signal alone would otherwise reset a Request's referrer policy.
    const snapshot = { ...init, headers: merged };
    if (req) {
        snapshot.referrer = init?.referrer ?? req.referrer;
        snapshot.referrerPolicy = init?.referrerPolicy ?? req.referrerPolicy;
    }
    return {
        url, input: req ?? (parsed?.href ?? raw), init: snapshot, method, headers, body, keyable, options,
        signal: init?.signal === null ? undefined : init?.signal ?? req?.signal,
    };
}
// A long-lived caller signal must not keep an abandoned Response alive.
// Keep the abort handler outside the stream closure so it only holds a
// weak reference to the downstream controller. Release unused tee branches.
const abandonedBodies = new FinalizationRegistry(dispose => dispose());
function followBodyAbort(signal, reader, downstream) {
    const abort = () => {
        downstream.deref()?.error(signal.reason);
        void reader.cancel(signal.reason).catch(() => { });
    };
    if (signal.aborted)
        abort();
    else
        signal.addEventListener("abort", abort, { once: true });
    return () => signal.removeEventListener("abort", abort);
}
function discardBody(reader, detach) {
    return () => {
        detach();
        void reader.cancel().catch(() => { });
    };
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
export function coalescedFetch(opts = {}, baseFetch = (input, init) => globalThis.fetch(input, init)) {
    // Keys contain caller-chosen URLs: never let the cache grow without bound
    class FetchCoalescer extends Coalescer {
        onCacheStored(key, value) {
            const response = value;
            if (response?.body && !complete.has(response))
                void watchCachedBody(key, response);
        }
        onCacheRemoved(_key, value) {
            stopWatching(value);
        }
        discard(key, response) {
            this.removeCachedValue(key, response);
        }
        invalidate(key) {
            super.invalidate(key);
            // Expiring the previous value must not cancel a healthy refresh.
            // An explicit invalidation also applies to work still in progress.
            if (key === undefined) {
                for (const response of refreshing.values())
                    stopWatching(response);
            }
            else {
                const refresh = refreshing.get(key);
                if (refresh)
                    stopWatching(refresh);
            }
        }
    }
    const coalescer = new FetchCoalescer({
        ...opts,
        maxEntries: opts.maxEntries ?? 500,
        shouldCache(value, key) {
            const response = value;
            return !incomplete.has(response) && (complete.has(response) || eligible(response, key));
        },
    });
    const ignored = new Set([...TRACING_HEADERS, ...(opts.ignoreHeaders ?? []).map((h) => h.toLowerCase())]);
    for (const forced of opts.includeHeaders ?? [])
        ignored.delete(forced.toLowerCase());
    const methods = new Set((opts.methods ?? ["GET", "HEAD"]).map((m) => m.toUpperCase()));
    async function deduplicatedFetch(input, init) {
        if (init) {
            init = snapshotInit(init);
            // Inspecting a generator consumes it. Give the key function and
            // passthrough requests the same reusable headers as dispatch.
            const headers = init.headers;
            if (headers && !Array.isArray(headers) && !(headers instanceof Headers) && Symbol.iterator in headers) {
                init.headers = new Headers(headers);
            }
        }
        const request = describeRequest(input, init);
        // Not a coalescable request: behave exactly like fetch()
        if (!methods.has(request.method) || !request.keyable ||
            ["no-store", "reload", "no-cache"].includes(request.options.cache) ||
            /(?:^|[,\s])(no-store|no-cache)(?=$|[,\s=])/i.test(request.headers["cache-control"] ?? "")) {
            return baseFetch(input, init);
        }
        let key;
        if (opts.keyFn) {
            key = opts.keyFn(input, init);
        }
        else {
            // A URL string may contain whitespace; the key uses a space to separate
            // its parts, so encode it or URL text could imitate a header part.
            key = httpKey(request.method, request.url, request.body);
            const keyHeaders = Object.keys(request.headers).filter((name) => !ignored.has(name.toLowerCase()));
            const headerPart = headerKeyPart(request.headers, keyHeaders);
            // Space-separated: a URL (which httpKey embeds verbatim) may contain ':'
            if (headerPart)
                key += ` h:${headerPart}`;
            if (Object.keys(request.options).length > 0) {
                key += ` o:${strongHash(stableStringify(request.options))}`;
            }
        }
        let ownResponse;
        const send = (signal) => baseFetch(request.input, { ...request.init, signal: signal ?? null });
        const original = await coalescer.dedupe(key, async (signal, ctx) => {
            const response = await send(signal);
            ownResponse = response;
            try {
                // A successful refresh can withdraw permission to share even
                // without a body (e.g. Set-Cookie on a 204). Retire only the
                // representation that this refresh is still responsible for.
                if (ctx.revalidating && !signal.aborted && !ctx.invalidated &&
                    response.status >= 200 && response.status < 400 && !shareable(response)) {
                    coalescer.invalidate(key);
                    return response;
                }
                // Never replace good stale bytes with a partial refresh. For a
                // foreground read, keep streaming to the first callers immediately.
                if (ctx.revalidating && response.body) {
                    const admitted = !signal.aborted && !ctx.invalidated && eligible(response, key);
                    // shouldCache can invalidate the key before a reader exists.
                    if (!admitted || signal.aborted || ctx.invalidated) {
                        incomplete.add(response);
                        return response;
                    }
                    refreshing.set(key, response);
                    try {
                        await watchCachedBody(key, response);
                    }
                    finally {
                        refreshing.delete(key);
                    }
                }
                return response;
            }
            finally {
                releaseSoon(response);
            }
        }, { signal: request.signal });
        if (original !== ownResponse && !shareable(original)) {
            request.signal?.throwIfAborted();
            return send(request.signal);
        }
        const copy = copyOf(original);
        if (!request.signal && (complete.has(original) || !copy.body))
            return copy;
        return isolateBody(copy, request.signal);
    }
    const maxCachedBodyBytes = opts.maxCachedBodyBytes === undefined || Number.isNaN(opts.maxCachedBodyBytes)
        ? 5 * 1024 * 1024
        : Math.max(0, opts.maxCachedBodyBytes);
    const shareable = (response) => {
        if (response.headers.has("set-cookie") ||
            /(?:^|[,\s])(private|no-store)(?=$|[,\s=])/i.test(response.headers.get("cache-control") ?? ""))
            return false;
        return !response.headers.get("vary")?.split(",").some(field => field.trim() === "*" || ignored.has(field.trim().toLowerCase()));
    };
    function eligible(response, key) {
        try {
            return cacheable(response) && (!opts.shouldCache || opts.shouldCache(response, key));
        }
        catch {
            return false;
        }
    }
    /** Never keep errors, cookie-setting, explicitly uncacheable or oversized responses for the TTL. */
    const cacheable = (response) => {
        if (!(response.status >= 200 && response.status < 400) || !shareable(response))
            return false;
        const cacheControl = response.headers.get("cache-control") ?? "";
        if (/(?:^|[,\s])(no-store|no-cache)(?=$|[,\s=])/i.test(cacheControl))
            return false;
        const minDirective = (pattern) => {
            let min;
            for (const match of cacheControl.matchAll(pattern)) {
                const value = Number(match[1] ?? match[2]);
                if (min === undefined || value < min)
                    min = value;
            }
            return min;
        };
        const sMaxAge = minDirective(/(?:^|[,\s])s-maxage\s*=\s*(?:"(-?\d+)"|(-?\d+))(?=$|[,\s])/gi);
        const maxAge = minDirective(/(?:^|[,\s])max-age\s*=\s*(?:"(-?\d+)"|(-?\d+))(?=$|[,\s])/gi);
        if (sMaxAge !== undefined && sMaxAge <= 0)
            return false;
        if (maxAge !== undefined && maxAge <= 0 && !(sMaxAge !== undefined && sMaxAge > 0))
            return false;
        if (/(?:^|[,\s])no-cache(?=$|[,\s=])/i.test(response.headers.get("pragma") ?? ""))
            return false;
        // Expires only applies when Cache-Control gives no max-age / s-maxage lifetime
        const expires = response.headers.get("expires");
        if (expires !== null && sMaxAge === undefined && maxAge === undefined) {
            const at = Date.parse(expires);
            if (Number.isNaN(at) || at <= Date.now())
                return false;
        }
        const declared = Number(response.headers.get("content-length"));
        // (A compressed response declares its encoded size; the watcher below counts the real one.)
        return !(declared > maxCachedBodyBytes);
    };
    const released = new WeakSet();
    /** Complete bodies of cached responses, once they have been read to the end. */
    const complete = new WeakMap();
    const watching = new WeakMap();
    const refreshing = new Map();
    const incomplete = new WeakSet();
    const isValidResponseStatus = (status) => status >= 200 && status <= 599;
    /**
     * Every clone() leaves a branch on the shared response that buffers the
     * whole body until someone reads it, and nobody reads the shared one.
     * Once the callers of a flight have taken their copies, drop that branch.
     */
    function releaseSoon(response) {
        if (released.has(response))
            return;
        released.add(response);
        // After the current burst of microtasks: every caller of the flight has cloned by then
        setTimeout(() => {
            if (watching.has(response))
                released.delete(response);
            else
                void response.body?.cancel().catch(() => { });
        }, 0);
    }
    /** A response that reports the same `url` / `redirected` / `type` as `source`, also after clone(). */
    function like(source, made) {
        for (const name of ["url", "redirected", "type"]) {
            Object.defineProperty(made, name, { value: source[name], configurable: true });
        }
        Object.defineProperty(made, "clone", {
            configurable: true,
            value: () => like(source, Response.prototype.clone.call(made)),
        });
        return made;
    }
    /** One caller's own copy of the shared response. */
    function copyOf(shared) {
        const bytes = complete.get(shared);
        if (bytes === undefined || !isValidResponseStatus(shared.status))
            return shared.clone();
        // Fully read already: build the copy from the bytes. Cloning the cached
        // response again and again would chain up state for every hit.
        const body = bytes.byteLength === 0 && (shared.status === 204 || shared.status === 205 || shared.status === 304)
            ? null
            : bytes.slice();
        return like(shared, new Response(body, { status: shared.status, statusText: shared.statusText, headers: shared.headers }));
    }
    function stopWatching(response) {
        const reader = watching.get(response);
        if (!reader)
            return;
        watching.delete(response);
        void reader.cancel().catch(() => { });
        releaseSoon(response);
    }
    /**
     * A response kept for the TTL must have a complete body of bounded size.
     * Follow one copy of it to the end: a body that fails mid-transfer or
     * outgrows the limit takes the entry back out of the cache; a complete one
     * is kept as bytes and the stream is let go.
     */
    async function watchCachedBody(key, response) {
        incomplete.add(response);
        try {
            const reader = response.clone().body.getReader();
            watching.set(response, reader);
            const chunks = [];
            let bytes = 0;
            for (;;) {
                const { done, value } = await reader.read();
                if (!watching.has(response))
                    return;
                if (done)
                    break;
                bytes += value.byteLength;
                if (bytes > maxCachedBodyBytes)
                    throw new RangeError("Response exceeds cache limit");
                chunks.push(Uint8Array.from(value));
            }
            const all = new Uint8Array(bytes);
            let at = 0;
            for (const chunk of chunks) {
                all.set(chunk, at);
                at += chunk.byteLength;
            }
            complete.set(response, all);
            incomplete.delete(response);
        }
        catch {
            // Eviction detaches the reader first. A superseded transfer can
            // never invalidate its successor, including a newer bodyless entry.
            if (watching.has(response))
                coalescer.discard(key, response);
            stopWatching(response);
        }
        finally {
            watching.delete(response);
            releaseSoon(response);
        }
    }
    /** The caller's copy stops (and errors) when the caller's own signal aborts. */
    function isolateBody(copy, signal) {
        if (!copy.body ||
            !isValidResponseStatus(copy.status) ||
            copy.status === 204 ||
            copy.status === 205 ||
            copy.status === 304) {
            return copy;
        }
        // Native byte streams already isolate tee branches and support BYOB.
        // A default stream tees the same mutable object to each consumer.
        if (!signal) {
            try {
                copy.body.getReader({ mode: "byob" }).releaseLock();
                return copy;
            }
            catch {
                // Default stream. Copy each chunk when this consumer pulls it.
            }
        }
        const reader = copy.body.getReader();
        const local = signal && (AbortSignal.any?.([signal]) ?? signal);
        let detach;
        const finish = () => {
            abandonedBodies.unregister(reader);
            detach();
        };
        const body = new ReadableStream({
            start(controller) {
                detach = local ? followBodyAbort(local, reader, new WeakRef(controller)) : () => { };
                abandonedBodies.register(controller, discardBody(reader, detach), reader);
            },
            async pull(controller) {
                try {
                    const next = await reader.read();
                    // The upstream reader can close and detach the listener as it
                    // yields the last chunk. A later abort must still settle this read.
                    if (local?.aborted)
                        controller.error(local.reason);
                    else if (next.done)
                        controller.close();
                    else
                        controller.enqueue(Uint8Array.from(next.value));
                }
                catch (error) {
                    controller.error(error);
                }
            },
            cancel(reason) {
                finish();
                return reader.cancel(reason);
            },
        }, { highWaterMark: 0 });
        void reader.closed.then(finish, finish);
        return like(copy, new Response(body, { status: copy.status, statusText: copy.statusText, headers: copy.headers }));
    }
    // Expose the underlying coalescer for introspection
    deduplicatedFetch.coalescer = coalescer;
    return deduplicatedFetch;
}
