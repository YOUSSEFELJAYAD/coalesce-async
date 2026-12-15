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
import { Coalescer } from "./coalescer.js";
import { boundToTarget, canReplaceSignal, isSignal, withSignal } from "./client-proxy.js";
import { keepsPrivateState, grpcKey, grpcKeyForCall, strongHash, stringifyRequest, identityOf } from "./key.js";
/** Client plumbing that is not an RPC and must keep its original (often synchronous) behaviour. */
const NON_RPC_METHODS = new Set([
    "close",
    "getChannel",
    "waitForReady",
    "constructor",
    "then",
    "catch",
    "finally",
    "toString",
    "toJSON",
    "valueOf",
]);
function hasSignal(arg) {
    return typeof arg === "object" && arg !== null && "signal" in arg &&
        (arg.signal === undefined || isSignal(arg.signal));
}
const CALL_OPTS_KEY = Symbol("coalesce-async.grpc.callOpts");
/**
 * Strip `signal` from `callOpts` for key derivation while preserving Symbol
 * own properties (enumerable or not), custom prototypes, `toJSON()` outputs,
 * and private-state instance identity.
 */
function stripSignalForKey(callOpts) {
    const proto = Object.getPrototypeOf(callOpts);
    const isPlain = proto === Object.prototype || proto === null;
    const privateId = !isPlain && keepsPrivateState(proto) ? identityOf(callOpts) : undefined;
    // Collect all own string and Symbol properties (except `signal`) into a
    // null-prototype bag. A transport can distinguish an explicitly supplied
    // undefined option from an absent one even after replacing the signal.
    const propsBag = Object.create(null);
    let propCount = 0;
    let ownToJson;
    for (const name of Reflect.ownKeys(callOpts)) {
        if (name === "signal")
            continue;
        const value = callOpts[name];
        if (name === "toJSON" && typeof value === "function") {
            ownToJson = value;
            propCount++;
            continue;
        }
        Object.defineProperty(propsBag, name, {
            value, enumerable: Object.prototype.propertyIsEnumerable.call(callOpts, name),
        });
        propCount++;
    }
    if (privateId)
        return [CALL_OPTS_KEY, identityOf(proto), privateId, propsBag];
    const hasToJson = typeof callOpts.toJSON === "function";
    if (isPlain && !hasToJson) {
        return propCount > 0 ? propsBag : undefined;
    }
    let jsonPart;
    if (hasToJson) {
        try {
            const descriptors = Object.getOwnPropertyDescriptors(callOpts);
            delete descriptors.signal;
            const cloneWithoutSignal = Object.create(proto, descriptors);
            jsonPart = cloneWithoutSignal.toJSON();
        }
        catch {
            return [CALL_OPTS_KEY, isPlain ? "plain" : identityOf(proto), identityOf(callOpts)];
        }
    }
    // Preserve iterable contents (e.g., Map/Headers subclasses carrying `signal`)
    // without consuming one-shot iterators.
    let iterablePart;
    if (!isPlain && typeof callOpts[Symbol.iterator] === "function") {
        try {
            if (typeof callOpts.next === "function" &&
                callOpts[Symbol.iterator]() === callOpts) {
                return [CALL_OPTS_KEY, identityOf(proto), identityOf(callOpts)];
            }
            iterablePart = Array.from(callOpts);
        }
        catch {
            return [CALL_OPTS_KEY, identityOf(proto), identityOf(callOpts)];
        }
    }
    return [
        CALL_OPTS_KEY,
        isPlain ? "plain" : identityOf(proto),
        propsBag,
        ownToJson,
        hasToJson ? [jsonPart] : undefined,
        iterablePart,
    ];
}
/** Keep null distinct from omitted arguments, including in the middle. */
function appendCallIdentity(key, args, signalIndex) {
    const parts = args.map((arg, i) => i === signalIndex && hasSignal(arg) ? stripSignalForKey(arg) : arg);
    while (parts.length > 0 && parts[parts.length - 1] === undefined)
        parts.pop();
    return parts.length ? key + ` m:${strongHash(stringifyRequest(parts, Infinity, args))}` : key;
}
function needsOwnCall(arg) {
    if (typeof arg === "function")
        return true;
    if (typeof arg !== "object" || arg === null)
        return false;
    const opts = arg;
    return typeof opts.onHeader === "function" || typeof opts.onTrailer === "function" || opts.timeoutMs != null;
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
export function coalescedGrpc(serviceName, client, opts = {}) {
    const coalescer = new Coalescer({ ...opts, maxEntries: opts.maxEntries ?? 500 });
    const keyFn = opts.keyFn ?? grpcKey;
    const allowed = opts.methods ? new Set(opts.methods) : undefined;
    const excluded = new Set(opts.exclude ?? []);
    const bound = new WeakMap();
    const wrapped = new Map();
    const isCoalesced = (name, method) => {
        if (NON_RPC_METHODS.has(name) || excluded.has(name))
            return false;
        if (("requestStream" in method && method.requestStream) || ("responseStream" in method && method.responseStream))
            return false;
        return allowed ? allowed.has(name) : !name.startsWith("make");
    };
    const proxy = new Proxy(client, {
        get(target, prop, receiver) {
            const original = Reflect.get(target, prop, receiver === proxy ? target : receiver);
            // Only wrap coalesced RPC methods; bind other methods to target
            if (typeof original !== "function" || typeof prop !== "string" || !isCoalesced(prop, original)) {
                return boundToTarget(target, prop, original, bound);
            }
            // A frozen client's method must be returned as it is (Proxy invariant)
            const descriptor = Reflect.getOwnPropertyDescriptor(target, prop);
            if (descriptor && !descriptor.configurable && "value" in descriptor && !descriptor.writable)
                return original;
            const cached = wrapped.get(prop);
            if (cached?.original === original)
                return cached.method;
            const method = (...args) => {
                const passThrough = () => Reflect.apply(original, target, args);
                if (typeof args[0] === "function" || args.slice(1).some(needsOwnCall))
                    return passThrough();
                const rest = args.slice(1);
                let index = rest.length - 1;
                while (index >= 0 && rest[index] === undefined)
                    index--;
                const last = rest[index];
                const options = hasSignal(last) ? last : undefined;
                if (options && !canReplaceSignal(options))
                    return passThrough();
                const deriveKey = () => appendCallIdentity(keyFn === grpcKey ? grpcKeyForCall(serviceName, prop, args[0], rest) : keyFn(serviceName, prop, args[0]), rest, index);
                const key = deriveKey();
                return coalescer.dedupe(key, signal => {
                    // Dispatch may be delayed by the queue, a barrier or retry backoff.
                    if (deriveKey() !== key)
                        throw new TypeError("gRPC request changed before dispatch");
                    if (!options)
                        return passThrough();
                    const forwarded = args.slice();
                    forwarded[index + 1] = withSignal(options, signal);
                    return Reflect.apply(original, target, forwarded);
                }, { signal: options?.signal });
            };
            wrapped.set(prop, { original, method });
            return method;
        },
        set(target, prop, value) {
            return Reflect.set(target, prop, value);
        },
    });
    return proxy;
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
export function dedupeGrpcCall(coalescer, service, method, request, fn, options) {
    const { metadata, callOptions, ...dedupe } = options ?? {};
    const rest = [metadata, callOptions];
    const deriveKey = () => appendCallIdentity(grpcKeyForCall(service, method, request, rest), rest, 1);
    const key = deriveKey();
    return coalescer.dedupe(key, signal => {
        if (deriveKey() !== key)
            throw new TypeError("gRPC request changed before dispatch");
        return fn(signal);
    }, dedupe);
}
