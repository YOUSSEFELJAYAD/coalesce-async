import { describe, it, expect, vi } from "vitest";
import { Coalescer, TracedCoalescer, type TracerLike, type SpanLike } from "../src/index.js";

function delay(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

class MockSpan implements SpanLike {
  public attributes: Record<string, unknown> = {};
  public status: { code: number; message?: string } = { code: 0 };
  public ended = false;
  public exceptions: unknown[] = [];

  constructor(public name: string, attributes?: Record<string, unknown>) {
    if (attributes) this.attributes = { ...attributes };
  }

  setAttribute(key: string, value: string | number | boolean): this {
    this.attributes[key] = value;
    return this;
  }

  recordException(exception: unknown): void {
    this.exceptions.push(exception);
  }

  setStatus(status: { code: number; message?: string }): this {
    this.status = status;
    return this;
  }

  end(): void {
    this.ended = true;
  }

  spanContext() {
    return { traceId: "mock-trace-id", spanId: "mock-span-id" };
  }
}

class MockTracer implements TracerLike {
  public spans: MockSpan[] = [];

  startSpan(name: string, options?: { attributes?: Record<string, string | number | boolean> }): SpanLike {
    const span = new MockSpan(name, options?.attributes);
    this.spans.push(span);
    return span;
  }
}

describe("OpenTelemetry (OTel) Tracing Integration", () => {
  it("records separate flight and waiter spans for a shared result", async () => {
    const rawCoalescer = new Coalescer();
    const tracer = new MockTracer();
    const traced = new TracedCoalescer(rawCoalescer, { tracer });

    async function fetchData() {
      await delay(30);
      return { id: 101, status: "OK" };
    }

    // Two concurrent callers
    const [r1, r2] = await Promise.all([
      traced.dedupe("user:101", fetchData),
      traced.dedupe("user:101", fetchData),
    ]);

    expect(r1).toEqual({ id: 101, status: "OK" });
    expect(r2).toEqual({ id: 101, status: "OK" });

    expect(tracer.spans.length).toBe(2);

    const flightSpan = tracer.spans.find((s) => s.name === "coalesce.flight");
    const waiterSpan = tracer.spans.find((s) => s.name === "coalesce.waiter");

    expect(flightSpan).toBeDefined();
    expect(waiterSpan).toBeDefined();

    expect(flightSpan?.attributes["coalesce.key"]).toBe("user:101");
    expect(flightSpan?.attributes["coalesce.is_piggybacking"]).toBe(false);
    expect(flightSpan?.ended).toBe(true);
    expect(flightSpan?.status.code).toBe(1); // OK

    expect(waiterSpan?.attributes["coalesce.key"]).toBe("user:101");
    expect(waiterSpan?.attributes["coalesce.is_piggybacking"]).toBe(true);
    expect(waiterSpan?.ended).toBe(true);
  });
});

it("distinguishes a nested rejection from a local rejection of the waiting caller", async () => {
  const raw = new Coalescer({ maxInflight: 1 });
  const tracer = new MockTracer();
  const traced = new TracedCoalescer(raw, { tracer });
  const origin = () => raw.dedupe("inner", () => 1);
  const results = await Promise.allSettled([traced.dedupe("outer", origin), traced.dedupe("outer", origin)]);
  expect(results).toMatchObject([{ status: "rejected" }, { status: "rejected" }]);
  expect(tracer.spans.map(span => span.attributes["coalesce.is_shared_result"])).toEqual([false, true]);
});

it("uses the supplied cache and span prefix without changing the attribute namespace", async () => {
  const cache = new Coalescer({ ttl: 5000 });
  const tracer = new MockTracer();
  const traced = new TracedCoalescer(cache, { tracer, spanNamePrefix: "catalog" });
  expect(traced.getCoalescer()).toBe(cache);
  const read = vi.fn(async () => "fresh");
  cache.prime("item", "primed");
  expect(await traced.dedupe("item", read)).toBe("primed");
  traced.getCoalescer().invalidate("item");
  expect(await traced.dedupe("item", read)).toBe("fresh");
  expect(read).toHaveBeenCalledOnce();
  expect(tracer.spans).toMatchObject([
    { name: "catalog.flight", ended: true, attributes: {
      "coalesce.is_cache_hit": true, "coalesce.is_shared_result": true,
    } },
    { name: "catalog.flight", ended: true, attributes: {
      "coalesce.is_cache_hit": false, "coalesce.is_shared_result": false, "coalesce.is_origin_executor": true,
    } },
  ]);
  cache.invalidate();
});
