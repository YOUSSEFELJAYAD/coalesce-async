/**
 * gRPC convenience wrapper — deduplicates unary gRPC calls.
 *
 * Works with any gRPC client that follows the pattern:
 *   client.methodName(request, ...callArgs): Promise<Response>
 *
 * This is framework-agnostic — works with @grpc/grpc-js (promisified),
 * nice-grpc, connectrpc, grpc-web, etc.
 *
 * Supports AbortSignal for per-caller cancellation.
 *
 * Coalescing means "two identical concurrent calls are sent once". That is
 * only correct for idempotent reads: use `methods` / `exclude` to keep
 * writes (CreateOrder, Transfer, ...) and streaming RPCs out of it.
 */
import { Coalescer, type CoalescerOptions, type DedupeOptions } from "./coalescer.js";
export interface GrpcWrapperOptions extends CoalescerOptions {
    /**
     * Custom key function for gRPC calls.
     * Receives service name, method name, and the request payload.
     * Call arguments after the request (metadata, call options) are appended
     * to the key automatically.
     */
    keyFn?: (service: string, method: string, request: unknown) => string;
    /** Only these methods are coalesced; every other property is passed through untouched. */
    methods?: string[];
    /** Methods that must never be coalesced (added to the built-in client lifecycle methods). */
    exclude?: string[];
}
/**
 * Wraps a gRPC client so that concurrent identical unary calls are coalesced.
 *
 * @param serviceName  Fully-qualified gRPC service name (e.g. "myapp.UserService")
 * @param client       The gRPC client object whose methods return Promises.
 * @param opts         Coalescer options.
 * @returns            A proxy of the client that deduplicates concurrent calls.
 *
 * @example
 * ```ts
 * import { coalescedGrpc } from "coalesce-async";
 *
 * const rawClient = new UserServiceClient("localhost:50051", credentials);
 * const client = coalescedGrpc("myapp.UserService", rawClient, {
 *   methods: ["getUser", "listUsers"], // reads only
 * });
 *
 * // These two fire only ONE gRPC call:
 * const [a, b] = await Promise.all([
 *   client.getUser({ id: 42 }),
 *   client.getUser({ id: 42 }),
 * ]);
 * ```
 */
export declare function coalescedGrpc<T extends object>(serviceName: string, client: T, opts?: GrpcWrapperOptions): T;
export interface DedupeGrpcCallOptions<T = unknown> extends DedupeOptions<T> {
    /** Metadata and call options affecting the result must be keyed, even if captured by fn. */
    metadata?: unknown;
    callOptions?: unknown;
}
/**
 * Lower-level helper: deduplicate a single unary gRPC call without proxying
 * an entire client. Pass credentials and tenant information in metadata or
 * callOptions. Values captured only in fn cannot isolate callers.
 *
 * @example
 * ```ts
 * const user = await dedupeGrpcCall(
 *   coalescer,
 *   "myapp.UserService",
 *   "GetUser",
 *   { id: 42 },
 *   () => client.getUser({ id: 42 })
 * );
 * ```
 */
export declare function dedupeGrpcCall<T>(coalescer: Coalescer, service: string, method: string, request: unknown, fn: (signal: AbortSignal) => Promise<T>, options?: DedupeGrpcCallOptions<T>): Promise<T>;
