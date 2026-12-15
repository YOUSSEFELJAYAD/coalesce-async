/**
 * Metrics Collector and Prometheus Exporter for Coalescer.
 */
export class MetricsCollector {
    totalRequests = 0;
    coalescedHits = 0;
    cacheHits = 0;
    swrHits = 0;
    swrRevalidations = 0;
    retriedAttempts = 0;
    circuitBreakerRejections = 0;
    queuedRequests = 0;
    queueRejections = 0;
    originExecutions = 0;
    originErrors = 0;
    incRequest() {
        this.totalRequests++;
    }
    incCoalesced() {
        this.coalescedHits++;
    }
    incCacheHit() {
        this.cacheHits++;
    }
    incSwrHit() {
        this.swrHits++;
    }
    incSwrRevalidation() {
        this.swrRevalidations++;
    }
    incRetry() {
        this.retriedAttempts++;
    }
    incCircuitBreakerRejection() {
        this.circuitBreakerRejections++;
    }
    incQueued() {
        this.queuedRequests++;
    }
    incQueueRejection() {
        this.queueRejections++;
    }
    incOriginExecution() {
        this.originExecutions++;
    }
    incOriginError() {
        this.originErrors++;
    }
    getMetrics(activeInflight = 0, currentQueueSize = 0, activeCacheEntries = 0) {
        const hitsSaved = this.coalescedHits + this.cacheHits + this.swrHits;
        const efficiency = this.totalRequests > 0
            ? (hitsSaved / this.totalRequests) * 100
            : 0;
        return {
            totalRequests: this.totalRequests,
            coalescedHits: this.coalescedHits,
            cacheHits: this.cacheHits,
            swrHits: this.swrHits,
            swrRevalidations: this.swrRevalidations,
            retriedAttempts: this.retriedAttempts,
            circuitBreakerRejections: this.circuitBreakerRejections,
            queuedRequests: this.queuedRequests,
            queueRejections: this.queueRejections,
            originExecutions: this.originExecutions,
            originErrors: this.originErrors,
            activeInflight,
            currentQueueSize,
            activeCacheEntries,
            efficiencyPercentage: Number(efficiency.toFixed(2)),
        };
    }
    toPrometheus(activeInflight = 0, currentQueueSize = 0, activeCacheEntries = 0) {
        const m = this.getMetrics(activeInflight, currentQueueSize, activeCacheEntries);
        const fmt = (n) => (n === Infinity ? "+Inf" : n === -Infinity ? "-Inf" : String(n));
        return ([
            `# HELP coalesce_requests_total Total requests submitted to coalescer`,
            `# TYPE coalesce_requests_total counter`,
            `coalesce_requests_total ${fmt(m.totalRequests)}`,
            `# HELP coalesce_dedup_hits_total Requests coalesced into in-flight flight`,
            `# TYPE coalesce_dedup_hits_total counter`,
            `coalesce_dedup_hits_total ${fmt(m.coalescedHits)}`,
            `# HELP coalesce_cache_hits_total Requests satisfied from TTL cache`,
            `# TYPE coalesce_cache_hits_total counter`,
            `coalesce_cache_hits_total ${fmt(m.cacheHits)}`,
            `# HELP coalesce_swr_hits_total Requests satisfied with stale SWR data`,
            `# TYPE coalesce_swr_hits_total counter`,
            `coalesce_swr_hits_total ${fmt(m.swrHits)}`,
            `# HELP coalesce_swr_revalidations_total Total background SWR revalidations launched`,
            `# TYPE coalesce_swr_revalidations_total counter`,
            `coalesce_swr_revalidations_total ${fmt(m.swrRevalidations)}`,
            `# HELP coalesce_retries_total Total retry attempts executed`,
            `# TYPE coalesce_retries_total counter`,
            `coalesce_retries_total ${fmt(m.retriedAttempts)}`,
            `# HELP coalesce_circuit_breaker_rejections_total Requests rejected by circuit breaker`,
            `# TYPE coalesce_circuit_breaker_rejections_total counter`,
            `coalesce_circuit_breaker_rejections_total ${fmt(m.circuitBreakerRejections)}`,
            `# HELP coalesce_queued_requests_total Requests queued when maxInflight reached`,
            `# TYPE coalesce_queued_requests_total counter`,
            `coalesce_queued_requests_total ${fmt(m.queuedRequests)}`,
            `# HELP coalesce_queue_rejections_total Requests rejected because queue was full or timed out`,
            `# TYPE coalesce_queue_rejections_total counter`,
            `coalesce_queue_rejections_total ${fmt(m.queueRejections)}`,
            `# HELP coalesce_origin_executions_total Executions started by this local coalescer`,
            `# TYPE coalesce_origin_executions_total counter`,
            `coalesce_origin_executions_total ${fmt(m.originExecutions)}`,
            `# HELP coalesce_origin_errors_total Failed executions in this local coalescer`,
            `# TYPE coalesce_origin_errors_total counter`,
            `coalesce_origin_errors_total ${fmt(m.originErrors)}`,
            `# HELP coalesce_active_inflight Gauge of currently pending in-flight keys`,
            `# TYPE coalesce_active_inflight gauge`,
            `coalesce_active_inflight ${fmt(m.activeInflight)}`,
            `# HELP coalesce_queue_size Gauge of queued requests`,
            `# TYPE coalesce_queue_size gauge`,
            `coalesce_queue_size ${fmt(m.currentQueueSize)}`,
            `# HELP coalesce_active_cache_entries Gauge of active cached entries`,
            `# TYPE coalesce_active_cache_entries gauge`,
            `coalesce_active_cache_entries ${fmt(m.activeCacheEntries)}`,
        ].join("\n") + "\n");
    }
    reset() {
        this.totalRequests = 0;
        this.coalescedHits = 0;
        this.cacheHits = 0;
        this.swrHits = 0;
        this.swrRevalidations = 0;
        this.retriedAttempts = 0;
        this.circuitBreakerRejections = 0;
        this.queuedRequests = 0;
        this.queueRejections = 0;
        this.originExecutions = 0;
        this.originErrors = 0;
    }
}
