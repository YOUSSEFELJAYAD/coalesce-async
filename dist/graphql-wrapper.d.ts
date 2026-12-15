/**
 * GraphQL query deduplication wrapper.
 */
import { type CoalescerOptions } from "./coalescer.js";
/** Minimal structural subset of a graphql-js DocumentNode. */
export interface GraphQLDocumentNodeLike {
    readonly kind: "Document";
    readonly definitions: readonly object[];
}
/** Generate a key from document content, variables and an optional operation name. */
export declare function graphqlKey(query: string | GraphQLDocumentNodeLike, variables?: unknown, operationName?: string): string;
export interface GraphQLWrapperOptions extends CoalescerOptions {
    keyFn?: (query: string, variables?: unknown, operationName?: string) => string;
}
export interface GraphQLRequest {
    query: string | GraphQLDocumentNodeLike;
    variables?: Record<string, unknown>;
    operationName?: string;
    signal?: AbortSignal;
    /** Any other per-request field (context, headers, fetchPolicy, ...) is part of the key. */
    [extra: string]: unknown;
    [extra: symbol]: unknown;
}
export interface GraphQLClientLike<RequestType = GraphQLRequest> {
    query(req: RequestType): Promise<unknown>;
}
/**
 * Proxies or wraps a GraphQL client to deduplicate concurrent identical queries.
 * Documents containing a mutation or subscription are always passed through.
 */
export declare function coalescedGraphQL<T extends GraphQLClientLike>(client: T, opts?: GraphQLWrapperOptions): T;
export declare function coalescedGraphQL<T extends GraphQLClientLike<never>>(client: T, opts?: GraphQLWrapperOptions): T;
