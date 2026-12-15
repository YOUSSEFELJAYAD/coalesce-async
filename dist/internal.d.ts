/** Observers can return a promise even when the public callback type is void. */
export declare function notifyObserver(callback: () => unknown): void;
/** A caller may leave while its own fallback is still running. */
export declare function runFallback<T>(fallback: (error: Error) => T | Promise<T>, error: Error, signal?: AbortSignal): Promise<T>;
