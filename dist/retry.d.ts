/**
 * Retry utility with exponential backoff and jitter.
 */
export interface RetryOptions {
    /** Maximum number of total attempts (1 = no retry, 3 = 1 initial + 2 retries). Default: 1 */
    attempts?: number;
    /** Base delay between retries in milliseconds. Default: 100 */
    backoffMs?: number;
    /** Maximum backoff delay cap. Default: 5000 */
    maxBackoffMs?: number;
    /** Add random jitter to prevent synchronized retries (thundering herd). Default: true */
    jitter?: boolean;
    /** Filter which errors should be retried. Default: retry all errors */
    retryIf?: (error: unknown) => boolean;
    /** Callback on each retry attempt */
    onRetry?: (attempt: number, error: unknown, delayMs: number) => void;
}
export declare function executeWithRetry<T>(fn: () => Promise<T>, opts?: RetryOptions, signal?: AbortSignal): Promise<T>;
