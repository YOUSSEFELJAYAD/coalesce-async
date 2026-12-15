/**
 * Metrics Collector and Prometheus Exporter for Coalescer.
 */
export interface CoalescerMetrics {
    /** Total user requests received */
    totalRequests: number;
    /** Duplicate requests absorbed by existing in-flight requests */
    coalescedHits: number;
    /** Requests served from TTL cache */
    cacheHits: number;
    /** Requests served with stale data under SWR */
    swrHits: number;
    /** Total background SWR revalidations launched */
    swrRevalidations: number;
    /** Total retry attempts executed */
    retriedAttempts: number;
    /** Requests rejected by circuit breaker */
    circuitBreakerRejections: number;
    /** Requests queued when maxInflight reached */
    queuedRequests: number;
    /** Requests rejected because queue was full or timed out */
    queueRejections: number;
    /** Local executions, including Redis coordination by followers. Retries stay within one execution. */
    originExecutions: number;
    /** Failed local executions, including errors received through Redis. */
    originErrors: number;
    /** Active in-flight flights */
    activeInflight: number;
    /** Current queue size */
    currentQueueSize: number;
    /** Active cached entries count */
    activeCacheEntries: number;
    /** (coalescedHits + cacheHits + swrHits) / totalRequests, as a percentage */
    efficiencyPercentage: number;
}
export declare class MetricsCollector {
    private totalRequests;
    private coalescedHits;
    private cacheHits;
    private swrHits;
    private swrRevalidations;
    private retriedAttempts;
    private circuitBreakerRejections;
    private queuedRequests;
    private queueRejections;
    private originExecutions;
    private originErrors;
    incRequest(): void;
    incCoalesced(): void;
    incCacheHit(): void;
    incSwrHit(): void;
    incSwrRevalidation(): void;
    incRetry(): void;
    incCircuitBreakerRejection(): void;
    incQueued(): void;
    incQueueRejection(): void;
    incOriginExecution(): void;
    incOriginError(): void;
    getMetrics(activeInflight?: number, currentQueueSize?: number, activeCacheEntries?: number): CoalescerMetrics;
    toPrometheus(activeInflight?: number, currentQueueSize?: number, activeCacheEntries?: number): string;
    reset(): void;
}
