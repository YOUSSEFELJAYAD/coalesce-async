import { describe, it, expect, vi } from "vitest";
import { Coalescer, CircuitBreaker, CircuitBreakerOpenError } from "../src/index.js";

function delay(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

describe("Circuit Breaker", () => {
  it("trips to OPEN after consecutive failures and fast-fails", async () => {
    const cb = new CircuitBreaker({
      failureThreshold: 2,
      resetTimeoutMs: 50,
    });

    expect(cb.getState()).toBe("CLOSED");

    cb.recordFailure();
    expect(cb.getState()).toBe("CLOSED");

    cb.recordFailure(); // Threshold reached
    expect(cb.getState()).toBe("OPEN");

    // Fast-fail check
    expect(() => cb.check()).toThrow(CircuitBreakerOpenError);

    // Wait for cooldown
    await delay(60);
    expect(cb.getState()).toBe("HALF_OPEN");

    // Success in half-open recovers
    cb.recordSuccess();
    cb.recordSuccess();
    expect(cb.getState()).toBe("CLOSED");
  });

  it("integrates with Coalescer to protect downstream", async () => {
    let downstreamCalls = 0;
    const coal = new Coalescer({
      circuitBreaker: {
        failureThreshold: 2,
        resetTimeoutMs: 50,
      },
    });

    async function failingDownstream() {
      downstreamCalls++;
      throw new Error("Downstream connection refused");
    }

    // Call 1: fails
    await expect(coal.dedupe("op", failingDownstream)).rejects.toThrow("Downstream");
    expect(downstreamCalls).toBe(1);

    // Call 2: fails -> trips circuit breaker
    await expect(coal.dedupe("op", failingDownstream)).rejects.toThrow("Downstream");
    expect(downstreamCalls).toBe(2);

    // Call 3: Circuit is OPEN -> fast-fails without hitting downstream!
    await expect(coal.dedupe("op", failingDownstream)).rejects.toThrow(CircuitBreakerOpenError);
    expect(downstreamCalls).toBe(2); // Downstream hit did not increase!
  });
});
