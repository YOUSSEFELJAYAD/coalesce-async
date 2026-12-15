/**
 * Stream Multiplexer & Deduplication Engine.
 *
 * Multiplexes a single upstream AsyncIterable (e.g. LLM token stream, SSE, WebStream)
 * across multiple concurrent downstream consumers in real-time.
 *
 * Guarantee: every subscriber sees the stream from its first chunk, with no
 * gaps. A subscriber that can no longer be given the full stream is refused
 * (see `joinable`) rather than handed a silently truncated one.
 */

import { notifyObserver } from "./internal.js";

export interface StreamMultiplexerOptions {
  /**
   * Maximum chunks retained so late joiners can be replayed the stream from
   * the start. Once a stream has produced more chunks than this, new callers
   * get a fresh upstream instead of joining mid-stream. Default: 1000
   */
  replayBuffer?: number;
  /** Signal to abort this specific subscriber stream */
  signal?: AbortSignal;
  /**
   * Maximum chunks queued for a subscriber that is not reading fast enough.
   * A subscriber exceeding it is dropped with an error instead of growing
   * memory without bound. Default: 10000
   */
  maxPendingChunks?: number;
}

/** Validate before a source is registered or started, including on the direct mutation path. */
export function validateStreamOptions(options?: StreamMultiplexerOptions): void {
  const { replayBuffer = 1000, maxPendingChunks = 10_000 } = options ?? {};
  if (!Number.isSafeInteger(replayBuffer) || replayBuffer < 0) {
    throw new RangeError("coalesce-async: replayBuffer must be a non-negative integer.");
  }
  if (!Number.isSafeInteger(maxPendingChunks) || maxPendingChunks < 1) {
    throw new RangeError("coalesce-async: maxPendingChunks must be a positive integer.");
  }
}

interface Subscriber<T> {
  id: number;
  push: (chunk: T) => void;
  done: () => void;
  error: (err: unknown) => void;
}

function abortError(): DOMException {
  return new DOMException("The operation was aborted.", "AbortError");
}

export class StreamFlight<T> {
  private subscribers = new Map<number, Subscriber<T>>();
  private subCounter = 0;
  private bufferedChunks: T[] = [];
  private hasOverflowed = false;
  private isDone = false;
  private hasError = false;
  private terminalError?: unknown;
  private abandoned = false;
  private completed = false;
  private interruptRead?: () => void;
  private upstreamIterator?: AsyncIterator<T>;

  private readonly maxBuffer: number;
  private readonly onComplete: () => void;
  private readonly onAbandon?: () => void;

  /**
   * @param maxBuffer  Chunks retained for replay to late joiners.
   * @param onComplete Called exactly once when the flight ends (done, error or abandoned).
   * @param onAbandon  Called when every subscriber has left before the stream
   *                   finished; use it to abort the upstream signal.
   */
  constructor(maxBuffer = 1000, onComplete: () => void, onAbandon?: () => void) {
    validateStreamOptions({ replayBuffer: maxBuffer });
    this.maxBuffer = maxBuffer;
    this.onComplete = onComplete;
    this.onAbandon = onAbandon;
  }

  /** True while a new subscriber can still receive the complete stream. */
  get joinable(): boolean {
    return !this.isDone && !this.abandoned && !this.hasOverflowed;
  }

  /**
   * Start consuming the upstream source stream.
   * Throws synchronously if the factory throws.
   */
  start(sourceFactory: (signal: AbortSignal) => AsyncIterable<T>, upstreamSignal: AbortSignal): void {
    if (upstreamSignal.aborted) {
      this.broadcastError(abortError());
      this.complete();
      return;
    }

    let iterator: AsyncIterator<T>;
    try {
      iterator = sourceFactory(upstreamSignal)[Symbol.asyncIterator]();
    } catch (err) {
      // Subscribers may already be waiting, including a reentrant join
      // from the factory. End their queues as well as failing start().
      this.broadcastError(err);
      this.complete();
      throw err;
    }
    if (this.abandoned) {
      notifyObserver(() => iterator.return?.());
      return;
    }
    this.upstreamIterator = iterator;

    const ABORTED = Symbol("aborted");
    const nextWithAbort = (): Promise<IteratorResult<T> | typeof ABORTED> => {
      if (upstreamSignal.aborted) return Promise.resolve(ABORTED);
      return new Promise((resolve, reject) => {
        const cleanup = () => {
          upstreamSignal.removeEventListener("abort", onAbort);
          this.interruptRead = undefined;
        };
        const onAbort = () => {
          cleanup();
          resolve(ABORTED);
        };
        this.interruptRead = onAbort;
        upstreamSignal.addEventListener("abort", onAbort, { once: true });
        try {
          Promise.resolve(iterator.next()).then(
            item => { cleanup(); resolve(item); },
            err => { cleanup(); reject(err); }
          );
        } catch (err) {
          cleanup();
          reject(err);
        }
      });
    };

    (async () => {
      try {
        while (!upstreamSignal.aborted && !this.abandoned) {
          const next = await nextWithAbort();
          if (this.abandoned || next === ABORTED || upstreamSignal.aborted) break;

          if (next.done) {
            this.broadcastDone();
            break;
          }

          this.broadcastChunk(next.value);
        }

        // Upstream signal aborted from outside: close upstream iterator and don't leave subscribers hanging.
        if (!this.isDone && !this.abandoned) {
          notifyObserver(() => iterator.return?.());
          this.broadcastError(abortError());
        }
      } catch (err) {
        if (!this.abandoned) this.broadcastError(err);
      } finally {
        this.complete();
      }
    })();
  }

  /**
   * Each iterator registers an independent subscriber. Creating an iterable
   * without iterating it does not retain a queue or an abort listener.
   */
  subscribe(signal?: AbortSignal, maxPendingChunks = 10_000): AsyncIterable<T> {
    validateStreamOptions({ maxPendingChunks });
    return {
      [Symbol.asyncIterator]: () => this.createIterator(signal, maxPendingChunks),
    };
  }

  /** @internal dedupeStream reserves its first reader at call time, even if iteration starts later. */
  reserve(signal?: AbortSignal, maxPendingChunks = 10_000): AsyncIterable<T> {
    const iterable = this.subscribe(signal, maxPendingChunks);
    let first: AsyncIterator<T> | undefined = iterable[Symbol.asyncIterator]();
    return {
      [Symbol.asyncIterator]() {
        const it = first ?? iterable[Symbol.asyncIterator]();
        first = undefined;
        return it;
      },
    };
  }

  private createIterator(signal: AbortSignal | undefined, maxLivePending: number): AsyncIterator<T> {
    if (signal?.aborted) {
      return this.throwImmediate(abortError());
    }
    // Terminal / non-joinable states
    if (this.hasError) {
      return this.throwImmediate(this.terminalError);
    }
    if (this.hasOverflowed) {
      return this.throwImmediate(
        new Error(
          "coalesce-async: stream has produced more chunks than its replay buffer holds; " +
            "a late subscriber cannot receive the complete stream."
        )
      );
    }
    if (this.isDone) {
      return this.replayRemaining(this.bufferedChunks.slice(), signal);
    }
    if (this.abandoned) {
      return this.throwImmediate(abortError());
    }

    const subId = ++this.subCounter;
    // Replay everything produced so far (complete: not overflowed)
    const queue: T[] = this.bufferedChunks.slice();
    let head = 0;
    let replayRemaining = queue.length;
    // One entry per next() call currently waiting (a consumer may call next() more than once)
    let waiting: Array<() => void> = [];
    let closing = false;
    let finished = false;
    let failed = false;
    let failure: unknown = null;
    let cleaned = false;

    // Fulfil reads in request order, even if the producer synchronously
    // requests another chunk before an earlier reader resumes.
    const wake = () => {
      if (closing) return;
      closing = true;
      while (waiting.length && (finished || head < queue.length)) waiting.shift()!();
      closing = false;
    };

    const cleanup = () => {
      if (cleaned) return;
      cleaned = true;
      signal?.removeEventListener("abort", onAbort);
      if (this.subscribers.delete(subId) && this.subscribers.size === 0 && !this.isDone) {
        // All subscribers left: stop the upstream
        this.abandon();
      }
    };

    const fail = (err: unknown) => {
      failure = err;
      failed = true;
      finished = true;
    };

    const subscriber: Subscriber<T> = {
      id: subId,
      push: (chunk: T) => {
        if (finished) return;
        const livePending = queue.length - head - replayRemaining;
        if (livePending >= maxLivePending) {
          // Slow consumer: drop it rather than buffer without bound.
          queue.length = 0;
          head = 0;
          replayRemaining = 0;
          fail(
            new Error(
              `coalesce-async: stream subscriber fell more than ${maxLivePending} chunks behind and was dropped.`
            )
          );
          cleanup();
          wake();
          return;
        }
        queue.push(chunk);
        wake();
      },
      done: () => {
        finished = true;
        // The stream is over: stop listening on the caller's (possibly
        // long-lived) signal even if the consumer never reads again.
        signal?.removeEventListener("abort", onAbort);
        wake();
      },
      error: (err: unknown) => {
        fail(err);
        signal?.removeEventListener("abort", onAbort);
        wake();
      },
    };

    this.subscribers.set(subId, subscriber);

    const onAbort = () => {
      queue.length = 0;
      head = 0;
      replayRemaining = 0;
      fail(abortError());
      cleanup();
      wake();
    };

    signal?.addEventListener("abort", onAbort, { once: true });

    let closed = false;
    return {
      next(): Promise<IteratorResult<T>> {
        if (signal?.aborted && !cleaned) onAbort();
        return new Promise((resolve, reject) => {
          waiting.push(() => {
            if (head < queue.length) {
              const value = queue[head++]!;
              if (replayRemaining > 0) replayRemaining--;
              if (head === queue.length || (head >= 64 && head * 2 >= queue.length)) {
                queue.splice(0, head);
                head = 0;
              }
              resolve({ value, done: false });
            } else if (!closed && failed) {
              closed = true;
              cleanup();
              reject(failure);
              failure = undefined;
            } else {
              closed = true;
              cleanup();
              resolve({ value: undefined, done: true });
            }
          });
          wake();
        });
      },
      async return() {
        closed = finished = true;
        failure = undefined;
        queue.length = 0;
        cleanup();
        wake();
        return { value: undefined, done: true };
      },
    };
  }

  get subscriberCount(): number {
    return this.subscribers.size;
  }

  /** Abandon a newly started flight if it ended up with zero subscribers (e.g., synchronous abort). */
  cancelIfEmpty(): void {
    if (this.subscribers.size === 0 && !this.isDone && !this.abandoned) {
      this.abandon();
    }
  }

  private abandon(): void {
    if (this.abandoned) return;
    this.abandoned = true;
    this.bufferedChunks.length = 0;

    this.interruptRead?.();
    notifyObserver(() => this.onAbandon?.());
    notifyObserver(() => this.upstreamIterator?.return?.());
    this.complete();
  }

  private complete(): void {
    if (this.completed) return;
    this.completed = true;
    this.upstreamIterator = undefined;
    notifyObserver(() => this.onComplete());
  }

  private broadcastChunk(chunk: T): void {
    if (!this.hasOverflowed) {
      if (this.bufferedChunks.length < this.maxBuffer) {
        this.bufferedChunks.push(chunk);
      } else {
        this.hasOverflowed = true;
        this.bufferedChunks.length = 0;
      }
    }
    for (const sub of Array.from(this.subscribers.values())) {
      sub.push(chunk);
    }
  }

  private broadcastDone(): void {
    this.isDone = true;
    for (const sub of this.subscribers.values()) {
      sub.done();
    }
    this.subscribers.clear();
  }

  private broadcastError(err: unknown): void {
    this.terminalError = err;
    this.hasError = true;
    this.isDone = true;
    this.bufferedChunks.length = 0;
    for (const sub of this.subscribers.values()) {
      sub.error(err);
    }
    this.subscribers.clear();
  }

  private async *replayRemaining(chunks: T[], signal?: AbortSignal): AsyncGenerator<T> {
    for (const c of chunks) {
      if (signal?.aborted) throw abortError();
      yield c;
    }
    if (signal?.aborted) throw abortError();
  }

  private async *throwImmediate(err: unknown): AsyncGenerator<T> {
    throw err;
  }
}
