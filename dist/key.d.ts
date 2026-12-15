/**
 * Key generation utilities.
 *
 * Used by protocol wrappers to derive deterministic dedup keys from requests.
 *
 * A dedup key IS the identity of a request: two requests with the same key
 * receive the same response. Keys are therefore derived with a
 * collision-resistant hash (SHA-256) over a stable serialisation, never with
 * a short non-cryptographic hash that a caller could collide on purpose.
 */
/**
 * Build a key from an HTTP-style request.
 *
 * Default: `METHOD:url` (ignores body for GET/HEAD, hashes body otherwise).
 */
export declare function httpKey(method: string, url: string, body?: string | null): string;
/**
 * Build a key from a gRPC-style call.
 *
 * Default: `grpc:serviceName/methodName:payloadHash`
 */
export declare function grpcKey(service: string, method: string, payload?: unknown): string;
/** A wrapper can recheck the same invocation before dispatch and retry. */
export declare function grpcKeyForCall(service: string, method: string, payload: unknown, call?: object): string;
/**
 * Build a portable key from explicit value parts. Opaque identities are module-local.
 * Typed arrays above 65,536 elements produce a fresh key on every invocation.
 */
export declare function compositeKey(...parts: unknown[]): string;
/**
 * A stable id for THIS object/function instance. Used for values whose
 * content cannot be inspected (closures, class instances with only private
 * state): two different instances never serialise alike, so requests carrying
 * them are only coalesced when they carry the very same instance.
 */
export declare function identityOf(value: object): string;
/**
 * Deterministic serialisation for key derivation.
 *
 * Unlike JSON.stringify it is independent of object key order, distinguishes
 * Map / Set / Date / BigInt / binary / Error / Headers-like payloads instead
 * of collapsing them to `{}`, and never throws on BigInt or circular
 * references.
 *
 * This legacy formatter honors toJSON and uses local identities. For scoped
 * lookups, pass explicit values to compositeKey instead. Anything opaque (a function, a class instance exposing no own
 * properties, or an instance of a class declaring `#private` members) is
 * serialised by instance identity.
 */
export declare function stableStringify(value: unknown, maxNodes?: number): string;
/** Internal keying for request metadata, which may have hidden fields or redact its JSON output. */
export declare function stringifyRequest(value: unknown, maxNodes?: number, call?: object): string;
/** Internal hash used by public key builders that may feed a shared store. */
export declare function hashRequest(value: unknown, call?: object): string;
/**
 * True when the class of an instance (or one it extends) declares private
 * members. Their values cannot be read from outside, so such an instance
 * cannot be compared by its visible fields.
 */
export declare function keepsPrivateState(proto: object | null): boolean;
/**
 * SHA-256 of a string (UTF-8), as lowercase hex.
 *
 * Synchronous, dependency-free and runtime-agnostic (Node, browsers, edge),
 * so key derivation never needs `node:crypto` or async WebCrypto.
 */
export declare function strongHash(str: string): string;
/**
 * Fast, non-cryptographic 32-bit string hash (djb2).
 *
 * @deprecated Collisions are trivial to construct ("ab" and "bA" collide), so
 * this must never be used as a dedup/cache key. Kept only for backwards
 * compatibility; the library itself uses {@link strongHash}.
 */
export declare function simpleHash(str: string): string;
