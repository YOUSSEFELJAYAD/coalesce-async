/**
 * OpenTelemetry (OTel) Tracing Integration for Coalescer.
 *
 * Records one span per dedupe() call:
 * - named `<prefix>.flight` or `<prefix>.waiter` from the state at call time
 *   (an estimate: see `coalesce.is_origin_executor` for who really ran it)
 * - attributes: key, piggybacking, cache hit, origin executor
 */
import { isLocalRejectionFor } from "./coalescer.js";
function isAbortError(err) {
    return ((err instanceof DOMException && err.name === "AbortError") ||
        (err instanceof Error && err.name === "AbortError"));
}
function safeErrorMessage(err) {
    try {
        return String(err instanceof Error ? err.message : err);
    }
    catch {
        return "Unknown error";
    }
}
export class TracedCoalescer {
    coalescer;
    tracer;
    prefix;
    constructor(coalescer, opts) {
        this.coalescer = coalescer;
        this.tracer = opts.tracer;
        this.prefix = opts.spanNamePrefix ?? "coalesce";
    }
    async dedupe(key, fn, options) {
        const isAlreadyInflight = this.coalescer.has(key);
        const isCached = this.coalescer.hasCached(key) || this.coalescer.hasStale(key);
        let span;
        try {
            span = this.tracer.startSpan(`${this.prefix}.${isAlreadyInflight ? "waiter" : "flight"}`, {
                attributes: {
                    "coalesce.key": key,
                    "coalesce.is_piggybacking": isAlreadyInflight,
                    "coalesce.is_cache_hit": isCached,
                },
            });
        }
        catch {
            return this.coalescer.dedupe(key, fn, options);
        }
        // Known for certain only once the call is over
        let executed = false;
        let fnSettled = false;
        let fallbackUsed = false;
        let localRejection = false;
        let ended = false;
        const wrappedOptions = options?.fallback
            ? {
                ...options,
                fallback: (err) => {
                    fallbackUsed = true;
                    return options.fallback(err);
                },
            }
            : options;
        try {
            const result = await this.coalescer.dedupe(key, async (signal, ctx) => {
                const isSwrBackground = Boolean(ctx.revalidating);
                if (!isSwrBackground && !ended) {
                    executed = true;
                    try {
                        span.setAttribute("coalesce.is_origin_executor", true);
                    }
                    catch {
                        // telemetry must not break caller execution
                    }
                }
                try {
                    return await fn(signal, ctx);
                }
                finally {
                    if (!isSwrBackground)
                        fnSettled = true;
                }
            }, wrappedOptions);
            try {
                span.setStatus({ code: 1 }); // OK
            }
            catch {
                // telemetry must not replace a successful result
            }
            return result;
        }
        catch (err) {
            try {
                localRejection = isLocalRejectionFor(err, this.coalescer, key) ||
                    (!!options?.signal?.aborted && isAbortError(err));
                const msg = safeErrorMessage(err);
                span.recordException(err instanceof Error ? err : msg);
                span.setStatus({ code: 2, message: msg }); // Error
            }
            catch {
                // telemetry must never replace the caller's real error
            }
            throw err;
        }
        finally {
            // Exact, unlike the name and the call-time attributes: did this caller's
            // function run (or its own fallback/local rejection handle the call), or
            // was it handed an outcome produced for someone else (a flight it joined,
            // or the TTL/SWR cache)?
            ended = true;
            const executedForCaller = executed && fnSettled;
            try {
                span.setAttribute("coalesce.is_shared_result", !executedForCaller && !fallbackUsed && !localRejection);
            }
            catch {
                // ensure span.end() still runs
            }
            try {
                span.end();
            }
            catch {
                // Ending a broken span must not mask the application outcome.
            }
        }
    }
    getCoalescer() {
        return this.coalescer;
    }
}
