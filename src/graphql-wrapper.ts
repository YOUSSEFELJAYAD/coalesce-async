/**
 * GraphQL query deduplication wrapper.
 */

import { Coalescer, type CoalescerOptions, type DedupeOptions } from "./coalescer.js";
import { boundToTarget, canReplaceSignal, isSignal, withSignal } from "./client-proxy.js";
import { hashRequest, identityOf, strongHash, stableStringify, stringifyRequest } from "./key.js";

/**
 * One linear pass over a GraphQL document (no regex backtracking, so its cost
 * is proportional to the document length whatever it contains).
 *
 * - `normalized`: comments removed, insignificant whitespace and commas
 *   collapsed to one space, string literals copied verbatim.
 * - `topLevel`: with strings emptied, keeping only words outside `{...}` and
 *   `(...)` (the brackets themselves are kept). Only there can a word be an
 *   operation type: inside a selection set or an argument list, `mutation`
 *   or `subscription` is just a field / argument name.
 */
function scanDocument(query: string): { normalized: string; topLevel: string } {
  let normalized = "";
  let topLevel = "";
  let pendingSpace = false;
  /** Nesting depth of `{}` and `()` outside strings and comments. */
  let braceDepth = 0;
  let parenDepth = 0;
  const n = query.length;
  let i = 0;

  const isTopLevel = () => braceDepth === 0 && parenDepth === 0;

  const emit = (text: string, topText: string = text, atTopLevel = isTopLevel()) => {
    if (pendingSpace && normalized.length > 0) {
      normalized += " ";
      if (atTopLevel) topLevel += " ";
    }
    pendingSpace = false;
    normalized += text;
    if (atTopLevel) topLevel += topText;
  };

  while (i < n) {
    const ch = query[i];

    // Insignificant: whitespace, commas, BOM
    if (ch === " " || ch === "\t" || ch === "\n" || ch === "\r" || ch === "," || ch === "\uFEFF") {
      pendingSpace = true;
      i++;
      continue;
    }

    // Comment: up to the end of the line
    if (ch === "#") {
      while (i < n && query[i] !== "\n" && query[i] !== "\r") i++;
      pendingSpace = true;
      continue;
    }

    if (ch === '"') {
      const start = i;
      if (query.startsWith('"""', i)) {
        // Block string: ends at the next unescaped """
        i += 3;
        while (i < n && !query.startsWith('"""', i)) {
          i += query.startsWith('\\"""', i) ? 4 : 1;
        }
        i = Math.min(n, i + 3);
      } else {
        // Regular string: ends at the next unescaped quote (or end of line)
        i++;
        while (i < n && query[i] !== '"' && query[i] !== "\n" && query[i] !== "\r") {
          i += query[i] === "\\" ? 2 : 1;
        }
        i = Math.min(n, i + 1);
      }
      emit(query.slice(start, i), '""');
      continue;
    }

    if (ch === "{") {
      emit(ch, ch, isTopLevel());
      braceDepth++;
      i++;
      continue;
    }
    if (ch === "}") {
      // Unbalanced closers clamp at 0 so depth can never go negative
      braceDepth = Math.max(0, braceDepth - 1);
      emit(ch, ch, isTopLevel());
      i++;
      continue;
    }
    if (ch === "(") {
      emit(ch, ch, isTopLevel());
      parenDepth++;
      i++;
      continue;
    }
    if (ch === ")") {
      parenDepth = Math.max(0, parenDepth - 1);
      emit(ch, ch, isTopLevel());
      i++;
      continue;
    }

    emit(ch);
    i++;
  }

  return { normalized, topLevel };
}

/** A definition can follow braceless SDL. Skip operation/fragment names. */
function hasSideEffects(topLevel: string): boolean {
  let previous = "";
  let definitionStart = true;
  let expected: "queryName" | "fragmentName" | "on" | "type" | undefined;
  for (const [token] of topLevel.matchAll(/[_A-Za-z]\w*|[^\s]/g)) {
    if ((token === "mutation" || token === "subscription") &&
        (!expected || expected === "on") && previous !== "@") return true;
    // Only "fragment Name on" introduces a type condition here. A scalar
    // or directive named "on" may precede a real operation definition.
    if (definitionStart && token === "fragment") expected = "fragmentName";
    else if (definitionStart && token === "query") expected = "queryName";
    else if (expected === "fragmentName") expected = "on";
    else if (expected === "on" && token === "on") expected = "type";
    else expected = undefined;
    definitionStart = token === "}" || token === '"';
    previous = token;
  }
  return false;
}

const REQUEST_INSTANCE = Symbol("request instance");
const REQUEST_JSON = Symbol("request toJSON");

/** Omitted and empty plain variables are equivalent. stringifyRequest
 * preserves the other fields, including hidden and symbolic metadata. */
function variablesKeyPart(variables: unknown): unknown {
  if (variables == null) return undefined;
  if (typeof variables !== "object") return variables;
  const proto = Object.getPrototypeOf(variables);
  if (proto !== Object.prototype && proto !== null) return variables;
  return Reflect.ownKeys(variables).length ? variables : undefined;
}

/**
 * Every own property of `req` except the ones the key is built from
 * separately. Preserve property presence and enumerability for client
 * adapters that inspect or spread their options.
 */
function requestExtras(req: object): Record<string | symbol, unknown> {
  const extras = Object.create(null) as Record<string | symbol, unknown>;
  const proto = Object.getPrototypeOf(req);
  // Inherited getters and private state need the real instance. Never
  // invoke request.toJSON on our bag: it could hide the caller's headers.
  if (proto !== null && proto !== Object.prototype) extras[REQUEST_INSTANCE] = identityOf(req);
  for (const name of Reflect.ownKeys(req)) {
    if (name === "query" || name === "variables" || name === "operationName" || name === "signal") continue;
    const value = (req as Record<string | symbol, unknown>)[name];
    Object.defineProperty(extras, name === "toJSON" ? REQUEST_JSON : name, {
      value, enumerable: Object.prototype.propertyIsEnumerable.call(req, name),
    });
  }
  return extras;
}

/** Minimal structural subset of a graphql-js DocumentNode. */
export interface GraphQLDocumentNodeLike {
  readonly kind: "Document";
  readonly definitions: readonly object[];
}

interface DocumentInfo {
  text: string;
  sideEffects: boolean;
  parsed: boolean;
}

// Executable GraphQL nodes can inherit data. Read those fields through
// the original receiver without invoking unrelated prototype getters.
const executableFields = [
  "kind", "definitions", "operation", "name", "variableDefinitions", "directives",
  "selectionSet", "variable", "type", "defaultValue", "selections", "alias",
  "arguments", "value", "typeCondition", "block", "values", "fields",
];

// AST locations can contain cycles. Project data fields directly so a
// document or selection's toJSON cannot erase its executable content.
function documentData(node: unknown, seen = new WeakMap<object, unknown>()): unknown {
  if (!node || typeof node !== "object") return node;
  if (seen.has(node)) return seen.get(node);
  if (Array.isArray(node)) {
    const values: unknown[] = [];
    seen.set(node, values);
    for (const value of node) values.push(documentData(value, seen));
    return values;
  }
  const fields = Object.create(null) as Record<string, unknown>;
  seen.set(node, fields);
  const keys = Object.getOwnPropertyNames(node);
  const proto = Object.getPrototypeOf(node);
  if (proto !== null && proto !== Object.prototype) {
    for (const key of executableFields) {
      if (!Object.hasOwn(node, key) && key in node) keys.push(key);
    }
  }
  for (const key of keys) {
    if (key === "loc" || key === "toJSON") continue;
    const value = Reflect.get(node, key);
    if (value !== undefined) fields[key] = documentData(value, seen);
  }
  return fields;
}

function describeDocument(query: unknown): DocumentInfo | undefined {
  if (typeof query === "string") {
    const { normalized, topLevel } = scanDocument(query);
    return { text: normalized, sideEffects: hasSideEffects(topLevel), parsed: false };
  }
  const doc = query as Partial<GraphQLDocumentNodeLike> | null;
  if (doc?.kind !== "Document" || !Array.isArray(doc.definitions)) return undefined;
  const sideEffects = !doc.definitions.some(d => d?.kind === "OperationDefinition") ||
    doc.definitions.some(d => d?.kind !== "FragmentDefinition" &&
      (d?.kind !== "OperationDefinition" || d.operation !== "query"));
  try {
    // Location tokens contain source offsets and can have circular links.
    const data = documentData(doc);
    return { text: stableStringify(data), parsed: true, sideEffects };
  } catch {
    return undefined;
  }
}

function documentKey(doc: DocumentInfo, variables?: unknown, operationName?: string, call?: object): string {
  const parts: unknown[] = [doc.parsed ? "graphql-ast" : "graphql", doc.text, operationName ?? null];
  const varsPart = variablesKeyPart(variables);
  if (varsPart !== undefined) parts.push(varsPart);
  return `gql:${hashRequest(parts, call)}`;
}

/** Generate a key from document content, variables and an optional operation name. */
export function graphqlKey(
  query: string | GraphQLDocumentNodeLike,
  variables?: unknown,
  operationName?: string
): string {
  const doc = describeDocument(query);
  if (!doc) throw new TypeError("Expected a GraphQL string or DocumentNode");
  return documentKey(doc, variables, operationName);
}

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
export function coalescedGraphQL<T extends GraphQLClientLike>(client: T, opts?: GraphQLWrapperOptions): T;
export function coalescedGraphQL<T extends GraphQLClientLike<never>>(client: T, opts?: GraphQLWrapperOptions): T;
export function coalescedGraphQL<T extends GraphQLClientLike<never>>(
  client: T,
  opts: GraphQLWrapperOptions = {}
): T {
  const coalescer = new Coalescer({ ...opts, maxEntries: opts.maxEntries ?? 500 });
  const wrapped = new WeakMap<Function, Function>();
  const bound = new WeakMap<Function, Function>();

  const proxy: T = new Proxy(client, {
    get(target, prop, receiver) {
      const original = Reflect.get(target, prop, receiver === proxy ? target : receiver);

      if (prop === "query" && typeof original === "function") {
        // A frozen client's method must be returned as it is (Proxy invariant)
        const descriptor = Reflect.getOwnPropertyDescriptor(target, prop);
        if (descriptor && !descriptor.configurable && !descriptor.writable && !descriptor.get) return original;

        const cached = wrapped.get(original);
        if (cached) return cached;
        const query = function coalescedQuery(req: GraphQLRequest, ...more: unknown[]) {
          const passThrough = () => (original as Function).call(target, req, ...more);
          if (req === null || typeof req !== "object" || Array.isArray(req) || more.length > 0) {
            return passThrough();
          }
          const caller = req.signal;
          if (caller != null && (!isSignal(caller) || !canReplaceSignal(req))) return passThrough();

          const call = {};
          const deriveKey = () => {
            if (req.fetchPolicy === "network-only" || req.fetchPolicy === "no-cache") return;
            const document = describeDocument(req.query);
            if (!document || document.sideEffects) return;

            const base = opts.keyFn
              ? opts.keyFn(typeof req.query === "string" ? req.query : "ast:" + document.text, req.variables, req.operationName)
              : documentKey(document, req.variables, req.operationName, call);
            const extras = requestExtras(req);
            return Reflect.ownKeys(extras).length ? base + ` x:${strongHash(stringifyRequest(extras, Infinity, call))}` : base;
          };
          const key = deriveKey();
          if (key === undefined) return passThrough();

          const dedupeOpts: DedupeOptions = {
            signal: caller,
            shouldCache(value) {
              const errors = (value as { errors?: unknown } | null)?.errors;
              return !(Array.isArray(errors) && errors.length > 0);
            },
          };

          return coalescer.dedupe(
            key,
            (signal) => {
              // A mutable request must never send a different operation or
              // tenant under the key selected before queueing or retrying.
              if (deriveKey() !== key) throw new TypeError("GraphQL request changed before dispatch");
              return Reflect.apply(original, target, [caller ? withSignal(req, signal) : req]);
            },
            dedupeOpts
          );
        };
        wrapped.set(original, query);
        return query;
      }

      return boundToTarget(target, prop, original, bound);
    },
    set(target, prop, value) {
      return Reflect.set(target, prop, value);
    },
  });
  return proxy;
}
