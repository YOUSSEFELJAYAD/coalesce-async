/** Observers can return a promise even when the public callback type is void. */
export function notifyObserver(callback: () => unknown): void {
  try {
    const result = callback();
    if (result != null) void Promise.resolve(result).catch(() => {});
  } catch {
    // An observer must never replace the operation's result.
  }
}

/** A caller may leave while its own fallback is still running. */
export function runFallback<T>(
  fallback: (error: Error) => T | Promise<T>, error: Error, signal?: AbortSignal
): Promise<T> {
  if (!signal) return Promise.resolve(fallback(error));
  return new Promise<T>((resolve, reject) => {
    const abort = () => reject(new DOMException("The operation was aborted.", "AbortError"));
    if (signal.aborted) return abort();
    signal.addEventListener("abort", abort, { once: true });
    const cleanup = () => signal.removeEventListener("abort", abort);
    try {
      Promise.resolve(fallback(error)).then(
        value => { cleanup(); resolve(value); },
        err => { cleanup(); reject(err); }
      );
    } catch (err) {
      cleanup();
      reject(err);
    }
  });
}
