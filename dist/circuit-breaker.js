/**
 * Circuit Breaker state machine for Coalescer.
 *
 * Prevents cascading failures and protects fragile downstreams.
 * States:
 * - CLOSED: Normal operation. Successes and failures monitored.
 * - OPEN: Failures exceeded threshold. Fast-fails immediately without calling downstream.
 * - HALF_OPEN: Cooldown elapsed. Allows ONE trial execution at a time through.
 */
import { notifyObserver } from "./internal.js";
export class CircuitBreakerOpenError extends Error {
    constructor(message = "Circuit breaker is OPEN. Request rejected to protect downstream.") {
        super(message);
        this.name = "CircuitBreakerOpenError";
    }
}
export class CircuitBreaker {
    state = "CLOSED";
    consecutiveFailures = 0;
    consecutiveSuccessesInHalfOpen = 0;
    openUntil = 0;
    trialInFlight = false;
    trialStartedAt = 0;
    trialId = 0;
    failureThreshold;
    resetTimeoutMs;
    halfOpenSuccessThreshold;
    onStateChange;
    constructor(opts = {}) {
        const failures = Math.floor(opts.failureThreshold ?? 5);
        const successes = Math.floor(opts.halfOpenSuccessThreshold ?? 2);
        const timeout = opts.resetTimeoutMs ?? 30_000;
        this.failureThreshold = Number.isSafeInteger(failures) && failures > 0 ? failures : 5;
        this.halfOpenSuccessThreshold = Number.isSafeInteger(successes) && successes > 0 ? successes : 2;
        this.resetTimeoutMs = Number.isFinite(timeout) ? Math.max(0, timeout) : 30_000;
        this.onStateChange = opts.onStateChange;
    }
    /**
     * Check if execution is allowed.
     * Throws CircuitBreakerOpenError if currently OPEN.
     */
    check() {
        if (this.state === "OPEN") {
            if (Date.now() >= this.openUntil) {
                this.transitionTo("HALF_OPEN");
            }
            else {
                throw new CircuitBreakerOpenError();
            }
        }
    }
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
    acquire() {
        this.check();
        if (this.state !== "HALF_OPEN")
            return false;
        const now = Date.now();
        if (this.trialInFlight && (this.resetTimeoutMs <= 0 || now - this.trialStartedAt < this.resetTimeoutMs)) {
            throw new CircuitBreakerOpenError("Circuit breaker is HALF_OPEN and a trial request is already in flight.");
        }
        this.trialInFlight = true;
        this.trialStartedAt = now;
        return ++this.trialId;
    }
    /** True when `trial` is a token for a trial that is no longer the current one. */
    isStale(trial) {
        return typeof trial === "number" && (trial !== this.trialId || !this.trialInFlight);
    }
    /** Give back an acquired slot without counting a success or a failure (e.g. caller cancelled). */
    release(trial) {
        if (trial !== false && !this.isStale(trial))
            this.trialInFlight = false;
    }
    /**
     * Record a successful execution.
     * @param trial value returned by acquire(); omit when using check() directly.
     */
    recordSuccess(trial) {
        if (this.isStale(trial))
            return; // a trial that was given up on: its slot belongs to someone else now
        if (this.state === "HALF_OPEN" && trial === false)
            return; // not the trial: says nothing about recovery
        if (trial !== false)
            this.trialInFlight = false;
        if (this.state === "HALF_OPEN") {
            this.consecutiveSuccessesInHalfOpen++;
            if (this.consecutiveSuccessesInHalfOpen >= this.halfOpenSuccessThreshold) {
                this.transitionTo("CLOSED");
            }
        }
        else if (this.state === "CLOSED") {
            this.consecutiveFailures = 0;
        }
    }
    /**
     * Record a failed execution.
     * @param trial value returned by acquire(); omit when using check() directly.
     */
    recordFailure(trial) {
        if (this.isStale(trial))
            return;
        if (this.state === "HALF_OPEN" && trial === false)
            return; // not the trial
        if (trial !== false)
            this.trialInFlight = false;
        if (this.state === "HALF_OPEN") {
            // In trial state, any failure immediately trips back to OPEN
            this.transitionTo("OPEN");
        }
        else if (this.state === "CLOSED") {
            this.consecutiveFailures++;
            if (this.consecutiveFailures >= this.failureThreshold) {
                this.transitionTo("OPEN");
            }
        }
    }
    getState() {
        // Lazy check if OPEN period has expired
        if (this.state === "OPEN" && Date.now() >= this.openUntil) {
            this.transitionTo("HALF_OPEN");
        }
        return this.state;
    }
    /** Force reset circuit to CLOSED and clear accumulated counters */
    reset() {
        this.consecutiveFailures = 0;
        this.consecutiveSuccessesInHalfOpen = 0;
        this.openUntil = 0;
        this.trialInFlight = false;
        this.transitionTo("CLOSED");
    }
    transitionTo(newState) {
        const prev = this.state;
        if (prev === newState)
            return;
        this.state = newState;
        this.trialInFlight = false;
        if (newState === "OPEN") {
            this.openUntil = Date.now() + this.resetTimeoutMs;
            this.consecutiveSuccessesInHalfOpen = 0;
        }
        else if (newState === "CLOSED") {
            this.consecutiveFailures = 0;
            this.consecutiveSuccessesInHalfOpen = 0;
            this.openUntil = 0;
        }
        else if (newState === "HALF_OPEN") {
            this.consecutiveSuccessesInHalfOpen = 0;
        }
        notifyObserver(() => this.onStateChange?.(newState, prev));
    }
}
