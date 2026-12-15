/**
 * Retry utility with exponential backoff and jitter.
 */
import { notifyObserver } from "./internal.js";
const MAX_TIMER_MS = 2 ** 31 - 1;
export async function executeWithRetry(fn, opts = {}, signal) {
    const requested = Math.floor(opts.attempts ?? 1);
    const attempts = Number.isSafeInteger(requested) && requested >= 1 ? requested : 1;
    const rawBackoff = opts.backoffMs ?? 100;
    const backoffMs = Number.isNaN(rawBackoff) ? 100 : Math.min(MAX_TIMER_MS, Math.max(0, rawBackoff));
    const rawMaxBackoff = opts.maxBackoffMs ?? 5000;
    const maxBackoffMs = Number.isNaN(rawMaxBackoff) ? 5000 : Math.min(MAX_TIMER_MS, Math.max(0, rawMaxBackoff));
    const jitter = opts.jitter ?? true;
    const retryIf = opts.retryIf ?? (() => true);
    let lastError;
    for (let attempt = 1; attempt <= attempts; attempt++) {
        if (signal?.aborted) {
            throw new DOMException("The operation was aborted.", "AbortError");
        }
        try {
            return await fn();
        }
        catch (err) {
            lastError = err;
            // Don't retry if aborted or if out of attempts
            if (signal?.aborted || attempt >= attempts || !retryIf(err)) {
                throw err;
            }
            // Calculate exponential backoff delay: base * 2^(attempt - 1), guarded against overflow and 0 * Infinity
            const exp = backoffMs === 0
                ? 0
                : Math.min(maxBackoffMs, backoffMs * Math.pow(2, Math.min(attempt - 1, 53)));
            const delay = Math.min(MAX_TIMER_MS, jitter ? Math.floor(exp * (0.5 + Math.random() * 0.5)) : exp);
            notifyObserver(() => opts.onRetry?.(attempt, err, delay));
            if (signal?.aborted) {
                throw new DOMException("The operation was aborted.", "AbortError");
            }
            await new Promise((resolve, reject) => {
                const timer = setTimeout(() => {
                    signal?.removeEventListener("abort", onAbort);
                    resolve();
                }, delay);
                const onAbort = () => {
                    clearTimeout(timer);
                    reject(new DOMException("The operation was aborted.", "AbortError"));
                };
                signal?.addEventListener("abort", onAbort, { once: true });
            });
        }
    }
    throw lastError;
}
