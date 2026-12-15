/**
 * OpenTelemetry (OTel) Tracing Integration for Coalescer.
 *
 * Records one span per dedupe() call:
 * - named `<prefix>.flight` or `<prefix>.waiter` from the state at call time
 *   (an estimate: see `coalesce.is_origin_executor` for who really ran it)
 * - attributes: key, piggybacking, cache hit, origin executor
 */

import { Coalescer, isLocalRejectionFor, type CoalescerContext, type DedupeOptions } from "./coalescer.js";

function isAbortError(err: unknown): boolean {
  return (
    (err instanceof DOMException && err.name === "AbortError") ||
    (err instanceof Error && err.name === "AbortError")
  );
}

function safeErrorMessage(err: unknown): string {
  try {
    return String(err instanceof Error ? err.message : err);
  } catch {
    return "Unknown error";
  }
}

export interface SpanLike {
  setAttribute(key: string, value: string | number | boolean): this;
  recordException(exception: Error | string): void;
  setStatus(status: { code: number; message?: string }): this;
  end(): void;
  spanContext?(): { traceId: string; spanId: string };
}

export interface TracerLike {
  startSpan(
    name: string,
    options?: {
      attributes?: Record<string, string | number | boolean>;
    }
  ): SpanLike;
}

export interface TracingOptions {
  tracer: TracerLike;
  spanNamePrefix?: string;
}

export class TracedCoalescer {
  private readonly coalescer: Coalescer;
  private readonly tracer: TracerLike;
  private readonly prefix: string;

  constructor(coalescer: Coalescer, opts: TracingOptions) {
    this.coalescer = coalescer;
    this.tracer = opts.tracer;
    this.prefix = opts.spanNamePrefix ?? "coalesce";
  }

  async dedupe<T>(
    key: string,
    fn: (signal: AbortSignal, ctx: CoalescerContext) => T | Promise<T>,
    options?: DedupeOptions<T>
  ): Promise<T> {
    const isAlreadyInflight = this.coalescer.has(key);
    const isCached = this.coalescer.hasCached(key) || this.coalescer.hasStale(key);

    let span: SpanLike;
    try {
      span = this.tracer.startSpan(`${this.prefix}.${isAlreadyInflight ? "waiter" : "flight"}`, {
        attributes: {
          "coalesce.key": key,
          "coalesce.is_piggybacking": isAlreadyInflight,
          "coalesce.is_cache_hit": isCached,
        },
      });
    } catch {
      return this.coalescer.dedupe(key, fn, options);
    }

    // Known for certain only once the call is over
    let executed = false;
    let fnSettled = false;
    let fallbackUsed = false;
    let localRejection = false;
    let ended = false;

    const wrappedOptions: DedupeOptions<T> | undefined = options?.fallback
      ? {
          ...options,
          fallback: (err) => {
            fallbackUsed = true;
            return options.fallback!(err);
          },
        }
      : options;

    try {
      const result = await this.coalescer.dedupe(
        key,
        async (signal, ctx) => {
          const isSwrBackground = Boolean(ctx.revalidating);
          if (!isSwrBackground && !ended) {
            executed = true;
            try {
              span.setAttribute("coalesce.is_origin_executor", true);
            } catch {
              // telemetry must not break caller execution
            }
          }
          try {
            return await fn(signal, ctx);
          } finally {
            if (!isSwrBackground) fnSettled = true;
          }
        },
        wrappedOptions
      );

      try {
        span.setStatus({ code: 1 }); // OK
      } catch {
        // telemetry must not replace a successful result
      }
      return result;
    } catch (err) {
      try {
        localRejection = isLocalRejectionFor(err, this.coalescer, key) ||
          (!!options?.signal?.aborted && isAbortError(err));
        const msg = safeErrorMessage(err);
        span.recordException(err instanceof Error ? err : msg);
        span.setStatus({ code: 2, message: msg }); // Error
      } catch {
        // telemetry must never replace the caller's real error
      }
      throw err;
    } finally {
      // Exact, unlike the name and the call-time attributes: did this caller's
      // function run (or its own fallback/local rejection handle the call), or
      // was it handed an outcome produced for someone else (a flight it joined,
      // or the TTL/SWR cache)?
      ended = true;
      const executedForCaller = executed && fnSettled;
      try {
        span.setAttribute(
          "coalesce.is_shared_result",
          !executedForCaller && !fallbackUsed && !localRejection
        );
      } catch {
        // ensure span.end() still runs
      }
      try {
        span.end();
      } catch {
        // Ending a broken span must not mask the application outcome.
      }
    }
  }

  getCoalescer(): Coalescer {
    return this.coalescer;
  }
}
