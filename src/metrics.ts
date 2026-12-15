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

export class MetricsCollector {
  private totalRequests = 0;
  private coalescedHits = 0;
  private cacheHits = 0;
  private swrHits = 0;
  private swrRevalidations = 0;
  private retriedAttempts = 0;
  private circuitBreakerRejections = 0;
  private queuedRequests = 0;
  private queueRejections = 0;
  private originExecutions = 0;
  private originErrors = 0;

  incRequest(): void {
    this.totalRequests++;
  }

  incCoalesced(): void {
    this.coalescedHits++;
  }

  incCacheHit(): void {
    this.cacheHits++;
  }

  incSwrHit(): void {
    this.swrHits++;
  }

  incSwrRevalidation(): void {
    this.swrRevalidations++;
  }

  incRetry(): void {
    this.retriedAttempts++;
  }

  incCircuitBreakerRejection(): void {
    this.circuitBreakerRejections++;
  }

  incQueued(): void {
    this.queuedRequests++;
  }

  incQueueRejection(): void {
    this.queueRejections++;
  }

  incOriginExecution(): void {
    this.originExecutions++;
  }

  incOriginError(): void {
    this.originErrors++;
  }

  getMetrics(activeInflight = 0, currentQueueSize = 0, activeCacheEntries = 0): CoalescerMetrics {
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

  toPrometheus(activeInflight = 0, currentQueueSize = 0, activeCacheEntries = 0): string {
    const m = this.getMetrics(activeInflight, currentQueueSize, activeCacheEntries);
    const fmt = (n: number): string => (n === Infinity ? "+Inf" : n === -Infinity ? "-Inf" : String(n));
    return (
      [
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
      ].join("\n") + "\n"
    );
  }

  reset(): void {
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
