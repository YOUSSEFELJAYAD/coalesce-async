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
export declare function validateStreamOptions(options?: StreamMultiplexerOptions): void;
export declare class StreamFlight<T> {
    private subscribers;
    private subCounter;
    private bufferedChunks;
    private hasOverflowed;
    private isDone;
    private hasError;
    private terminalError?;
    private abandoned;
    private completed;
    private interruptRead?;
    private upstreamIterator?;
    private readonly maxBuffer;
    private readonly onComplete;
    private readonly onAbandon?;
    /**
     * @param maxBuffer  Chunks retained for replay to late joiners.
     * @param onComplete Called exactly once when the flight ends (done, error or abandoned).
     * @param onAbandon  Called when every subscriber has left before the stream
     *                   finished; use it to abort the upstream signal.
     */
    constructor(maxBuffer: number | undefined, onComplete: () => void, onAbandon?: () => void);
    /** True while a new subscriber can still receive the complete stream. */
    get joinable(): boolean;
    /**
     * Start consuming the upstream source stream.
     * Throws synchronously if the factory throws.
     */
    start(sourceFactory: (signal: AbortSignal) => AsyncIterable<T>, upstreamSignal: AbortSignal): void;
    /**
     * Each iterator registers an independent subscriber. Creating an iterable
     * without iterating it does not retain a queue or an abort listener.
     */
    subscribe(signal?: AbortSignal, maxPendingChunks?: number): AsyncIterable<T>;
    /** @internal dedupeStream reserves its first reader at call time, even if iteration starts later. */
    reserve(signal?: AbortSignal, maxPendingChunks?: number): AsyncIterable<T>;
    private createIterator;
    get subscriberCount(): number;
    /** Abandon a newly started flight if it ended up with zero subscribers (e.g., synchronous abort). */
    cancelIfEmpty(): void;
    private abandon;
    private complete;
    private broadcastChunk;
    private broadcastDone;
    private broadcastError;
    private replayRemaining;
    private throwImmediate;
}
