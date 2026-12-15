import { describe, it, expect } from "vitest";
import { Coalescer } from "../src/index.js";

describe("Metrics and Fallback Handler", () => {
  it("tracks metrics and generates valid Prometheus text format", async () => {
    const coal = new Coalescer();

    await Promise.all([
      coal.dedupe("k", async () => "data"),
      coal.dedupe("k", async () => "data"),
    ]);

    const m = coal.getMetrics();
    expect(m.totalRequests).toBe(2);
    expect(m.coalescedHits).toBe(1);
    expect(m.originExecutions).toBe(1);
    expect(m.efficiencyPercentage).toBe(50.0);

    const prom = coal.toPrometheusMetrics();
    expect(prom).toContain("coalesce_requests_total 2");
    expect(prom).toContain("coalesce_dedup_hits_total 1");
    expect(prom).toContain("coalesce_origin_executions_total 1");
    expect(prom).toContain("# HELP coalesce_origin_executions_total Executions started by this local coalescer");
    expect(prom).toContain("# HELP coalesce_origin_errors_total Failed executions in this local coalescer");
  });

  it("calls fallback handler when origin and retries fail", async () => {
    const coal = new Coalescer();

    const result = await coal.dedupe(
      "fragile-service",
      async () => {
        throw new Error("Downstream 503");
      },
      {
        fallback: (err) => {
          return { degraded: true, reason: err.message };
        },
      }
    );

    expect(result).toEqual({ degraded: true, reason: "Downstream 503" });
  });
});
