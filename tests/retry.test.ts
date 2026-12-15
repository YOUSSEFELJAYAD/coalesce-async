import { describe, it, expect, vi } from "vitest";
import { Coalescer, executeWithRetry } from "../src/index.js";

describe("Retry with Exponential Backoff & Jitter", () => {
  it("standalone executeWithRetry succeeds after transient failure", async () => {
    let attempts = 0;
    const res = await executeWithRetry(
      async () => {
        attempts++;
        if (attempts < 3) throw new Error("Network blip");
        return "SUCCESS";
      },
      { attempts: 3, backoffMs: 10, jitter: false }
    );

    expect(res).toBe("SUCCESS");
    expect(attempts).toBe(3);
  });

  it("fails when attempts are exhausted", async () => {
    let attempts = 0;
    await expect(
      executeWithRetry(
        async () => {
          attempts++;
          throw new Error("Persistent outage");
        },
        { attempts: 3, backoffMs: 10, jitter: false }
      )
    ).rejects.toThrow("Persistent outage");

    expect(attempts).toBe(3);
  });

  it("respects retryIf filter", async () => {
    let attempts = 0;
    await expect(
      executeWithRetry(
        async () => {
          attempts++;
          const err = new Error("400 Bad Request");
          (err as { status?: number }).status = 400;
          throw err;
        },
        {
          attempts: 3,
          backoffMs: 10,
          retryIf: (err) => (err as { status?: number })?.status !== 400,
        }
      )
    ).rejects.toThrow("400 Bad Request");

    // Immediately aborted retry loop because retryIf was false
    expect(attempts).toBe(1);
  });

  it("integrates retry into Coalescer dedupe", async () => {
    let executions = 0;
    const coal = new Coalescer({
      retry: { attempts: 3, backoffMs: 10, jitter: false },
    });

    const [a, b] = await Promise.all([
      coal.dedupe("retry-key", async () => {
        executions++;
        if (executions < 2) throw new Error("Temporary glitch");
        return "RECOVERED";
      }),
      coal.dedupe("retry-key", async () => {
        executions++;
        return "RECOVERED";
      }),
    ]);

    // Waited and retried once, then succeeded for BOTH callers
    expect(executions).toBe(2);
    expect(a).toBe("RECOVERED");
    expect(b).toBe("RECOVERED");
    expect(coal.getMetrics().retriedAttempts).toBe(1);
  });
});
