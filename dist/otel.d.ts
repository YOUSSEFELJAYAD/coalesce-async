/**
 * OpenTelemetry (OTel) Tracing Integration for Coalescer.
 *
 * Records one span per dedupe() call:
 * - named `<prefix>.flight` or `<prefix>.waiter` from the state at call time
 *   (an estimate: see `coalesce.is_origin_executor` for who really ran it)
 * - attributes: key, piggybacking, cache hit, origin executor
 */
import { Coalescer, type CoalescerContext, type DedupeOptions } from "./coalescer.js";
export interface SpanLike {
    setAttribute(key: string, value: string | number | boolean): this;
    recordException(exception: Error | string): void;
    setStatus(status: {
        code: number;
        message?: string;
    }): this;
    end(): void;
    spanContext?(): {
        traceId: string;
        spanId: string;
    };
}
export interface TracerLike {
    startSpan(name: string, options?: {
        attributes?: Record<string, string | number | boolean>;
    }): SpanLike;
}
export interface TracingOptions {
    tracer: TracerLike;
    spanNamePrefix?: string;
}
export declare class TracedCoalescer {
    private readonly coalescer;
    private readonly tracer;
    private readonly prefix;
    constructor(coalescer: Coalescer, opts: TracingOptions);
    dedupe<T>(key: string, fn: (signal: AbortSignal, ctx: CoalescerContext) => T | Promise<T>, options?: DedupeOptions<T>): Promise<T>;
    getCoalescer(): Coalescer;
}
