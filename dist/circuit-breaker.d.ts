/**
 * Circuit Breaker state machine for Coalescer.
 *
 * Prevents cascading failures and protects fragile downstreams.
 * States:
 * - CLOSED: Normal operation. Successes and failures monitored.
 * - OPEN: Failures exceeded threshold. Fast-fails immediately without calling downstream.
 * - HALF_OPEN: Cooldown elapsed. Allows ONE trial execution at a time through.
 */
export type CircuitState = "CLOSED" | "OPEN" | "HALF_OPEN";
export interface CircuitBreakerOptions {
    /** Number of consecutive failures before opening circuit. Default: 5 */
    failureThreshold?: number;
    /** Milliseconds to stay OPEN before testing HALF_OPEN. Default: 30000 */
    resetTimeoutMs?: number;
    /** Successes required in HALF_OPEN to close circuit. Default: 2 */
    halfOpenSuccessThreshold?: number;
    /** Called when circuit state changes. */
    onStateChange?: (state: CircuitState, previous: CircuitState) => void;
}
export declare class CircuitBreakerOpenError extends Error {
    constructor(message?: string);
}
export declare class CircuitBreaker {
    private state;
    private consecutiveFailures;
    private consecutiveSuccessesInHalfOpen;
    private openUntil;
    private trialInFlight;
    private trialStartedAt;
    private trialId;
    private readonly failureThreshold;
    private readonly resetTimeoutMs;
    private readonly halfOpenSuccessThreshold;
    private readonly onStateChange?;
    constructor(opts?: CircuitBreakerOptions);
    /**
     * Check if execution is allowed.
     * Throws CircuitBreakerOpenError if currently OPEN.
     */
    check(): void;
    /**
     * Like check(), but in HALF_OPEN admits a single trial at a time: while one
     * trial is running, other executions are rejected instead of all being let
     * through to a downstream that may still be unhealthy.
     *
     * Returns a token (a non-zero number) when the caller now holds the
     * HALF_OPEN trial slot, false otherwise. Pass that value back to
     * recordSuccess() / recordFailure() / release(), exactly one of which must
     * follow. A token whose trial has since been replaced (it outlived
     * `resetTimeoutMs`) is ignored. Executions that do not hold the slot (started while
     * CLOSED, still running when the circuit half-opens) then cannot free it or
     * influence the trial.
     *
     * With a positive timeout, a trial that never reports back stops blocking
     * after `resetTimeoutMs`. A zero timeout permits immediate recovery testing
     * but still requires the current trial to finish or release its slot.
     */
    acquire(): number | false;
    /** True when `trial` is a token for a trial that is no longer the current one. */
    private isStale;
    /** Give back an acquired slot without counting a success or a failure (e.g. caller cancelled). */
    release(trial?: boolean | number): void;
    /**
     * Record a successful execution.
     * @param trial value returned by acquire(); omit when using check() directly.
     */
    recordSuccess(trial?: boolean | number): void;
    /**
     * Record a failed execution.
     * @param trial value returned by acquire(); omit when using check() directly.
     */
    recordFailure(trial?: boolean | number): void;
    getState(): CircuitState;
    /** Force reset circuit to CLOSED and clear accumulated counters */
    reset(): void;
    private transitionTo;
}
