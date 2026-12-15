/**
 * HTTP Web Framework Middlewares (Express/Connect and Web Standard Request/Response).
 *
 * Intercepts incoming GET/HEAD requests, canonicalizes the URL, and coalesces
 * concurrent identical requests across multiple clients.
 *
 * Safety model:
 * - Caller identity is part of the key. Requests whose Authorization, Cookie,
 *   Proxy-Authorization or X-Api-Key headers differ never share a response,
 *   so a coalesced request cannot skip authentication or read another user's
 *   data. A TLS client certificate (mTLS) is part of the key automatically.
 *   For any other scheme (client IP, session object, AsyncLocalStorage/WeakMap
 *   side tables, ...) return a caller id from the `identity` option.
 * - Host / forwarding headers are part of the key, so one host or tenant never
 *   receives (or poisons the cache with) a response built for another.
 * - Range and conditional headers are part of the key: a 206 or 304 is only
 *   ever given to a request that asked for it.
 * - The response's `Vary` header is honoured: a response is only given to a
 *   request whose values for the listed request headers match the request
 *   that produced it (`Vary: *` is never shared). The middleware remembers
 *   each route's `Vary` and keys later requests on those headers, so every
 *   variant is coalesced and cached on its own.
 * - A response that sets a cookie, or is marked `private` / `no-store`, was
 *   made for one request only: it is neither shared with requests waiting
 *   behind it nor cached. Those requests run their own handler.
 * - Only successful (2xx/3xx), cacheable responses are kept for the TTL (no
 *   1xx/4xx/5xx, nothing marked `no-cache` / `max-age=0` / already expired).
 *   Per-response cacheability checks apply whether the middleware creates the
 *   Coalescer or you pass your own instance; the default `maxEntries: 500`
 *   bound applies when the middleware creates the Coalescer (configure
 *   `maxEntries` directly on a passed-in `Coalescer`).
 *
 * - Request headers the handler READS are tracked (`headerMode: "auto"`, the
 *   Express default): whatever a handler looks at while producing a response
 *   becomes part of that response's identity, exactly as if it had been
 *   announced in `Vary`, with no configuration. A handler that enumerates all
 *   headers is keyed on all of them (preserving any explicitly read headers).
 *   The Web-standard middleware cannot observe the handler, so it keys on
 *   every request header except noise/client-IP headers (`headerMode: "all"`).
 * - In the Express/Connect middleware, anything earlier middleware attached to
 *   the request (`req.user`, `req.ctx`, `req.account`, `req.session`,
 *   `res.locals`, ...) is part of the key: every property that is not a
 *   standard Node / Express request field is treated as state the response may
 *   depend on. (State kept outside `req`/`res.locals`, such as in a `WeakMap`
 *   or `AsyncLocalStorage`, must be surfaced through `identity`.)
 */

import { Coalescer, type CoalescerOptions } from "./coalescer.js";
import {
  canonicalHttpKey,
  DEFAULT_STRIP_QUERY,
  IDENTITY_HEADERS,
  ROUTING_HEADERS,
  VARIANT_HEADERS,
  type CanonicalHttpKeyOptions,
} from "./canonical.js";
import { strongHash, stableStringify, stringifyRequest } from "./key.js";
import { LruCache } from "./lru.js";

/**
 * HTTP handlers are single-use. Retry downstream calls inside the handler
 * instead of setting `retry` here. A `shouldCache` callback receives the
 * captured status, headers and body (or a passthrough marker).
 */
export interface MiddlewareOptions extends CoalescerOptions, CanonicalHttpKeyOptions {
  /** HTTP methods to coalesce. Default: ['GET', 'HEAD'] */
  methods?: string[];
  /** Replaces built-in keying. Separate callers with different credentials.
   * `identity`, an explicit `headerMode` and response `Vary` still apply. */
  keyGenerator?: (req: any) => string;
  /**
   * Set to true ONLY for fully public endpoints where credentials do not
   * influence the response: identity headers are then left out of the key.
   * Default: false
   */
  ignoreIdentityHeaders?: boolean;
  /**
   * Return a value identifying the caller when it is not carried by a header
   * (client IP, `req.user.id`, tenant, ...). Requests are only grouped with
   * requests returning the same identity. The value is hashed into the key.
   */
  identity?: (req: any) => unknown;
  /**
   * Largest response body (bytes) that is captured and shared. Bigger or
   * streamed responses are not shared: waiting requests run their own handler.
   * Default: 1 MiB
   */
  maxBodyBytes?: number;
  /**
   * Largest response body (bytes) that is kept in the TTL cache.
   * Default: 256 KiB
   */
  maxCachedBodyBytes?: number;
  /**
   * Milliseconds before followers run their own handler (default 30000).
   * A slow Web body continues streaming to the foreground leader. Only
   * a detached background refresh cancels the upstream body on timeout.
   */
  handlerTimeoutMs?: number;
  /**
   * Which request headers decide whether two requests may share a response.
   * - "auto"   (Express default): the built-in lists, `includeHeaders`, the
   *            response's `Vary`, plus every header the handler actually reads.
   * - "all"    (Web default): every request header except `ignoreHeaders`,
   *            connection/tracing noise, and client-IP proxy headers
   *            (`x-forwarded-for`, `x-real-ip`, `x-client-ip`, `true-client-ip`,
   *            `cf-connecting-ip`). Pass `includeHeaders` or `identity` if a
   *            handler varies on client IP. Safest, least sharing.
   * - "listed": only the built-in lists, `includeHeaders` and `Vary`. Use it
   *            when you know your handlers depend on nothing else.
   */
  headerMode?: "auto" | "all" | "listed";
  /**
   * Headers that never influence your responses (for "auto" and "all"), in
   * addition to connection-level and tracing headers.
   */
  ignoreHeaders?: string[];
  /**
   * Express/Connect request properties set by earlier middleware that never influence your
   * responses (e.g. a per-request timer), in addition to the built-in list
   * of request ids and loggers. Every other non-standard property on the
   * request is part of the key.
   */
  ignoreRequestProps?: string[];
}

/** Internal snapshot selectors, outside the HTTP header name alphabet. */
const HEADER_SNAPSHOT = "\u0000snapshot";
const HEADER_VIEWS = "\u0000views";
const ALL_HEADERS = "\u0000all";

/** Headers about the connection or the hop, never about the resource. */
const CONNECTION_HEADERS = [
  "connection",
  "keep-alive",
  "transfer-encoding",
  "content-length",
  "expect",
  "upgrade",
  "te",
  "priority",
];

/** Headers that differ on every request or per network path without changing the response. */
const NOISE_HEADERS = [
  ...CONNECTION_HEADERS,
  "traceparent",
  "tracestate",
  "baggage",
  "b3",
  "x-b3-traceid",
  "x-b3-spanid",
  "x-b3-parentspanid",
  "x-b3-sampled",
  "x-b3-flags",
  "x-request-id",
  "x-correlation-id",
  "request-id",
  "x-request-start",
  "x-amzn-trace-id",
  "x-amz-cf-id",
  "x-cloud-trace-context",
  "x-datadog-trace-id",
  "x-datadog-parent-id",
  "x-datadog-sampling-priority",
  "sentry-trace",
  "uber-trace-id",
  "x-forwarded-for",
  "x-real-ip",
  "x-client-ip",
  "true-client-ip",
  "cf-connecting-ip",
  "cf-ray",
  "cdn-loop",
  "via",
];

/**
 * Request properties that Node, Express and the usual parsers define. They are
 * either plumbing or derived from parts of the request that are keyed already
 * (URL, cookies).
 */
const STANDARD_REQUEST_PROPS = new Set([
  // node:http IncomingMessage (and the HTTP/2 compatibility layer)
  "socket", "connection", "client", "httpVersion", "httpVersionMajor", "httpVersionMinor", "complete",
  "headers", "headersDistinct", "rawHeaders", "trailers", "trailersDistinct", "rawTrailers",
  "joinDuplicateHeaders", "aborted", "upgrade", "url", "method", "statusCode", "statusMessage",
  "readable", "destroyed", "closed", "errored", "domain", "stream", "authority", "scheme",
  // Express / Connect
  "res", "next", "app", "baseUrl", "originalUrl", "params", "query", "route",
  // cookie-parser, express-session (derived from the Cookie header, which is keyed).
  // `session` and `query` are handled separately: their CONTENT is keyed.
  // `sessionID` is intentionally NOT skipped so un-cookied session ids stay isolated.
  "cookies", "signedCookies", "secret", "session", "sessionStore",
  // Underscore-prefixed internals of Node streams, parseurl, body-parser and morgan
  "_readableState", "_events", "_eventsCount", "_maxListeners", "_consuming", "_dumped", "_parsedUrl",
  "_parsedOriginalUrl", "_body", "_startAt", "_startTime", "_remoteAddress",
]);

/** Descriptions of the symbols Node keeps its own request state under. */
const NODE_REQUEST_SYMBOLS = new Set([
  "kCapture", "shapeMode", "kHeaders", "kHeadersCount", "kTrailers", "kTrailersCount", "kHeadersDistinct",
  "kTrailersDistinct", "kState", "kRawHeaders", "kRawTrailers", "kStream", "kAborted", "nodejs.rejection",
]);

let freshRequestKeys: Set<string | symbol> | undefined;

/** Own keys every node:http request has from birth, whatever the Node version. */
function builtinRequestKeys(): Set<string | symbol> {
  if (freshRequestKeys) return freshRequestKeys;
  const keys = new Set<string | symbol>();
  try {
    const http = (globalThis as any).process?.getBuiltinModule?.("node:http");
    if (http?.IncomingMessage) {
      const request = new http.IncomingMessage(undefined);
      // Node installs these symbol-backed views lazily on first access.
      void request.headersDistinct;
      void request.trailersDistinct;
      for (const k of Reflect.ownKeys(request)) keys.add(k);
    }
  } catch {
    // not Node, or a Node without getBuiltinModule: the static lists apply
  }
  return (freshRequestKeys = keys);
}

/** The HTTP/2 compatibility request names its internal symbols plainly. */
const HTTP2_REQUEST_SYMBOLS = new Set(["state", "headers", "rawHeaders", "trailers", "rawTrailers", "stream", "aborted"]);

/** Largest attached request state (in values visited) the key is derived from. */
const MAX_STATE_NODES = 20_000;

/** Thrown when what is attached to a request cannot be turned into a key. */
class UnkeyableRequest extends Error {}

/** Per-request bookkeeping that identifies the request, not the caller or the content. */
const BOOKKEEPING_REQUEST_PROPS = [
  "id", "requestId", "reqId", "rid", "log", "logger", "allLogs", "startTime", "startAt", "span", "traceId", "rateLimit",
];

/** Cache bound applied when the middleware creates the Coalescer and none is configured. */
const DEFAULT_MAX_ENTRIES = 500;
const MAX_TIMER_MS = 2_147_483_647;

function sanitizeByteLimit(value: number | undefined, fallback: number): number {
  if (value === undefined || typeof value !== "number" || Number.isNaN(value)) return fallback;
  return value < 0 ? 0 : value;
}

function sanitizeTimeoutMs(value: number | undefined, fallback: number): number {
  if (value === undefined || typeof value !== "number" || Number.isNaN(value)) return fallback;
  if (value <= 0) return 0;
  return value;
}

function startTimeout(ms: number, onTimeout: () => void): () => void {
  if (!Number.isFinite(ms)) return () => {};
  let timer: ReturnType<typeof setTimeout> | undefined;
  let cleared = false;
  const deadline = Date.now() + ms;
  const arm = (delay: number) => {
    timer = setTimeout(() => {
      if (cleared) return;
      const remaining = deadline - Date.now();
      if (remaining > 0) {
        arm(Math.min(remaining, MAX_TIMER_MS));
        return;
      }
      onTimeout();
    }, Math.min(delay, MAX_TIMER_MS));
    if (typeof timer === "object" && timer !== null && "unref" in timer) {
      (timer as unknown as { unref(): void }).unref();
    }
  };
  arm(ms);
  return () => {
    cleared = true;
    if (timer !== undefined) clearTimeout(timer);
  };
}

type HeaderMap = Record<string, string | string[] | number | undefined>;

type VarySnapshot = "*" | Record<string, string | null>;

/** A response that can be handed to other requests. */
interface SharedBase {
  passthrough?: false;
  /** Request-header values the response depends on (from `Vary`); "*" = never shareable. */
  vary?: VarySnapshot;
  /** Made for one request only (Set-Cookie / private / no-store): never shared. */
  personal: boolean;
  /** May be kept for the TTL. */
  cacheable: boolean;
}

/** Nothing shareable: waiting requests must run their own handler (or re-coalesce if leader disconnected). */
interface Passthrough {
  passthrough: true;
  /** True when the leader client disconnected before answering, so surviving followers can re-coalesce once. */
  retryable?: boolean;
}

type CapturedResponse =
  | Passthrough
  | (SharedBase & {
      statusCode: number;
      headers: HeaderMap;
      /** Headers earlier middleware had set and the handler removed. */
      removed?: string[];
      /** raw: bytes written to the socket; json/send: the argument given to res.json()/res.send() */
      kind: "raw" | "json" | "send";
      body: any;
    });

type SharedWebResponse =
  | Passthrough
  | (SharedBase & {
      status: number;
      statusText: string;
      headers: Array<[string, string]>;
      body: Uint8Array | null;
    });

// ─── Header helpers ───────────────────────────────────────────────────

function headerValue(v: unknown): string {
  if (v === undefined || v === null) return "";
  return Array.isArray(v) ? v.join(", ") : String(v);
}

/** Preserve absence, empty values, and repeated lines distinctly. A single
 * "a, b" can be observably different from ["a", "b"] in a handler. */
function presentHeaderValue(v: unknown): string | null {
  if (v === undefined || v === null) return null;
  return JSON.stringify(v);
}

function getHeader(headers: HeaderMap, name: string): string | string[] | number | undefined {
  for (const [k, v] of Object.entries(headers)) {
    if (k.toLowerCase() === name) return v;
  }
  return undefined;
}

/** Set-Cookie, `private` or `no-store`: the response belongs to the request that produced it. */
function isPersonal(get: (name: string) => unknown): boolean {
  if (get("set-cookie") != null) return true;
  return /(?:^|[,\s])(private|no-store)(?=$|[,\s=])/i.test(headerValue(get("cache-control")));
}

/** True if response headers say it must not be reused later without asking the origin again. */
function forbidsCaching(get: (name: string) => unknown, now: number): boolean {
  const cacheControl = headerValue(get("cache-control"));
  if (/(?:^|[,\s])(private|no-store|no-cache)(?=$|[,\s=])/i.test(cacheControl)) return true;

  const minDirective = (pattern: RegExp): number | undefined => {
    let min: number | undefined;
    for (const match of cacheControl.matchAll(pattern)) {
      const value = Number(match[1] ?? match[2]);
      if (min === undefined || value < min) min = value;
    }
    return min;
  };
  const sMaxAge = minDirective(/(?:^|[,\s])s-maxage\s*=\s*(?:"(-?\d+)"|(-?\d+))(?=$|[,\s])/gi);
  const maxAge = minDirective(/(?:^|[,\s])max-age\s*=\s*(?:"(-?\d+)"|(-?\d+))(?=$|[,\s])/gi);
  if (sMaxAge !== undefined && sMaxAge <= 0) return true;
  if (maxAge !== undefined && maxAge <= 0 && !(sMaxAge !== undefined && sMaxAge > 0)) return true;

  if (/(?:^|[,\s])no-cache(?=$|[,\s=])/i.test(headerValue(get("pragma")))) return true;

  // Expires only counts when Cache-Control gives no max-age / s-maxage lifetime
  const expires = get("expires");
  if (expires !== undefined && expires !== null && sMaxAge === undefined && maxAge === undefined) {
    const at = Date.parse(headerValue(expires));
    if (Number.isNaN(at) || at <= now) return true;
  }
  return false;
}

/** Record the leader's values for every request header named in the response's Vary. */
function varySnapshot(
  varyHeader: unknown,
  getRequestHeader: (name: string) => unknown
): VarySnapshot | undefined {
  const names = headerValue(varyHeader)
    .split(",")
    .map((n) => n.trim().toLowerCase())
    .filter(Boolean);
  if (names.length === 0) return undefined;
  if (names.includes("*")) return "*";
  const snap: Record<string, string | null> = Object.create(null);
  for (const name of names) snap[name] = presentHeaderValue(getRequestHeader(name));
  return snap;
}

function varyMatches(snap: VarySnapshot | undefined, getRequestHeader: (name: string) => unknown): boolean {
  if (snap === undefined) return true;
  if (snap === "*") return false;
  for (const [name, value] of Object.entries(snap)) {
    if (presentHeaderValue(getRequestHeader(name)) !== value) return false;
  }
  return true;
}

/**
 * Remembers, per route, which request headers its responses vary on (the way
 * an HTTP cache keeps a secondary key) and whether the route is unshareable.
 */
class VaryIndex {
  private readonly known = new LruCache<string, "*" | string[]>(10_000);

  learn(baseKey: string, snap: VarySnapshot | undefined): void {
    if (snap === undefined) return;
    const current = this.known.peek(baseKey);
    if (snap === "*" || current === "*") {
      this.known.set(baseKey, "*");
      return;
    }
    const names = new Set([...(current ?? []), ...Object.keys(snap)]);
    if (!current || names.size !== current.length) {
      this.known.set(baseKey, Array.from(names).sort());
    }
  }

  /** undefined: nothing known; "*": never shareable; else the varied header names. */
  lookup(baseKey: string): "*" | string[] | undefined {
    return this.known.get(baseKey);
  }
}

/**
 * What still has to be learned about a route's Vary. Excludes headers already
 * hashed into `baseKey` via `included` or via `allExcept` (when the key covers
 * every header except that noise set).
 */
function beyondKey(
  snap: VarySnapshot | undefined,
  allExcept?: Set<string>,
  included?: Set<string>
): VarySnapshot | undefined {
  if (snap === undefined || snap === "*") return snap;
  if (allExcept === undefined && included === undefined) return snap;
  const rest: Record<string, string | null> = Object.create(null);
  let count = 0;
  for (const [name, value] of Object.entries(snap)) {
    const covered = included?.has(name) || (allExcept !== undefined && !allExcept.has(name));
    if (!covered) {
      rest[name] = value;
      count++;
    }
  }
  return count > 0 ? rest : undefined;
}

function variantKey(baseKey: string, names: string[], getRequestHeader: (name: string) => unknown): string {
  const values = names.map((name) => [name, presentHeaderValue(getRequestHeader(name))]);
  return `${baseKey} v:${strongHash(stableStringify(values))}`;
}

/**
 * True if the key used for this request already separates every header the
 * response varies on. `allExcept` is given when the key covers every request
 * header except that noise set; `included` lists headers already hashed into
 * `baseKey`.
 */
function keyCoversVary(
  snap: VarySnapshot | undefined,
  keyedOn: string[] | undefined,
  allExcept?: Set<string>,
  included?: Set<string>
): boolean {
  if (snap === undefined) return true;
  if (snap === "*") return false;
  return Object.keys(snap).every(
    (name) =>
      keyedOn?.includes(name) ||
      included?.has(name) ||
      (allExcept !== undefined && !allExcept.has(name))
  );
}

/** Hash of every header that is not noise: the value of the ALL_HEADERS pseudo-header. */
function allHeadersHash(entries: Iterable<[string, unknown]>, noise: Set<string>): string {
  const kept: Array<[string, unknown]> = [];
  for (const [name, value] of entries) {
    const lower = name.toLowerCase();
    if (!noise.has(lower) && value !== undefined) kept.push([lower, value]);
  }
  kept.sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
  return strongHash(stableStringify(kept));
}

/** Reads a request header by name from a frozen snapshot of req.headers (not a live view). */
function expressHeaderGetter(req: any, noise: Set<string>, includeViews = false): (name: string) => unknown {
  const raw = req?.headers;
  const lines = req?.rawHeaders;
  const distinct = req?.headersDistinct;
  const views = strongHash(stringifyRequest([lines, distinct]));
  const snapshot = new Map<string, string | string[]>();
  if (raw && typeof raw === "object") {
    for (const k of Object.getOwnPropertyNames(raw)) {
      const v = raw[k];
      if (v === undefined) continue;
      const lower = k.toLowerCase();
      const val = Array.isArray(v) ? v.map(String) : String(v);
      const existing = snapshot.get(lower);
      if (existing === undefined) {
        snapshot.set(lower, val);
      } else {
        const prev = Array.isArray(existing) ? existing : [existing];
        const next = Array.isArray(val) ? val : [val];
        snapshot.set(lower, [...prev, ...next]);
      }
    }
  }
  // Node joins repeated fields in req.headers. In all mode key the
  // original line boundaries too, applying the same noise exclusions.
  let filteredViews = "";
  if (includeViews && (lines || distinct)) {
    const kept: unknown[] = [];
    if (Array.isArray(lines)) {
      for (let i = 0; i < lines.length; i += 2) {
        if (!noise.has(String(lines[i]).toLowerCase())) kept.push(lines[i], lines[i + 1]);
      }
    }
    const fields = distinct && Object.entries(distinct).filter(([k]) => !noise.has(k.toLowerCase()));
    filteredViews = strongHash(stringifyRequest([kept, fields]));
  }
  return (name) => {
    if (name === HEADER_SNAPSHOT) return JSON.stringify([views, ...snapshot]);
    if (name === HEADER_VIEWS) return views;
    if (name === ALL_HEADERS) return allHeadersHash(snapshot.entries(), noise) + filteredViews;
    return snapshot.get(name.toLowerCase());
  };
}

interface HeaderReadSnapshot {
  all: boolean;
  names: Set<string>;
}

interface HeaderReadTracker {
  /** Lower-cased names read so far, plus whether the handler looked at the whole set. */
  reads(): HeaderReadSnapshot;
  stop(): void;
}

/**
 * Observe which request headers the handler reads. Whatever it reads may have
 * shaped the response, so those headers become part of the response's
 * identity. Enumerating the headers (Object.keys, JSON.stringify, spread,
 * `rawHeaders`, `util.inspect` / `console.log`) counts as reading all of them.
 * `structuredClone(req.headers)` is not possible while tracking: a Proxy
 * cannot be cloned (clone a copy, `{ ...req.headers }`, instead).
 */
function trackHeaderReads(req: any, connectionLevel: Set<string>): HeaderReadTracker {
  const original = req?.headers;
  const names = new Set<string>();
  let everything = false;
  let active = false;
  const undo: Array<() => void> = [];

  const INSPECT = Symbol.for("nodejs.util.inspect.custom");

  const note = (prop: PropertyKey) => {
    if (!active || typeof prop !== "string") return;
    // Even an absent header matters. A later request can supply an own
    // "constructor" or "__proto__" where this one saw only the prototype.
    const lower = prop.toLowerCase();
    if (!connectionLevel.has(lower)) names.add(lower);
  };

  if (original === null || typeof original !== "object") {
    // Nothing to observe: assume the worst
    return { reads: () => ({ all: true, names: new Set() }), stop() {} };
  }

  const proxy = new Proxy(original, {
    get(target, prop) {
      note(prop);
      return Reflect.get(target, prop);
    },
    has(target, prop) {
      note(prop);
      return Reflect.has(target, prop);
    },
    getOwnPropertyDescriptor(target, prop) {
      note(prop);
      return Reflect.getOwnPropertyDescriptor(target, prop);
    },
    ownKeys(target) {
      if (active) everything = true;
      return Reflect.ownKeys(target).filter((k) => k !== INSPECT);
    },
  });

  // util.inspect / console.log look straight at a proxy's target, without
  // going through the traps above. They do honour this hook on the target:
  // it records the read and hands them a plain copy to print.
  try {
    // Another coalescer mounted before this one may have its own hook here
    const outer = Reflect.getOwnPropertyDescriptor(original, INSPECT);
    const mine = () => {
      if (active) everything = true;
      if (typeof outer?.value === "function") return outer.value();
      return Object.assign(Object.create(Object.getPrototypeOf(original)), original);
    };
    Object.defineProperty(original, INSPECT, { configurable: true, enumerable: false, value: mine });
    undo.push(() => {
      try {
        if (Reflect.getOwnPropertyDescriptor(original, INSPECT)?.value !== mine) return;
        if (outer) Object.defineProperty(original, INSPECT, outer);
        else delete original[INSPECT];
      } catch {
        // ignore
      }
    });
  } catch {
    // frozen headers object: printing it stays unobserved
  }

  try {
    req.headers = proxy;
    if (req.headers !== proxy) everything = true;
    else {
      undo.push(() => {
        try {
          if (req.headers === proxy) req.headers = original;
        } catch {
          // leave the (now inert) proxy in place
        }
      });
    }
  } catch {
    everything = true; // cannot observe: assume the worst
  }

  // Other views of the same headers cannot be observed per name
  // (read them all first: computing one may itself read another; snapshot
  // own descriptors before reading in case a prototype getter materialises one).
  const otherViews: Array<[string, unknown, PropertyDescriptor | undefined]> = [];
  for (const prop of ["rawHeaders", "headersDistinct"]) {
    try {
      const ownDesc = Object.getOwnPropertyDescriptor(req, prop);
      otherViews.push([prop, req[prop], ownDesc]);
    } catch {
      // ignore
    }
  }
  for (const [prop, value, ownDesc] of otherViews) {
    try {
      if (value === undefined) continue;
      if (ownDesc && !ownDesc.configurable) {
        names.add(HEADER_VIEWS);
        continue;
      }
      const getter = function () {
        if (active) names.add(HEADER_VIEWS);
        return value;
      };
      const setter = function (v: unknown) {
        Object.defineProperty(req, prop, {
          configurable: true,
          writable: true,
          enumerable: ownDesc ? ownDesc.enumerable : true,
          value: v,
        });
      };
      Object.defineProperty(req, prop, {
        configurable: true,
        enumerable: ownDesc ? ownDesc.enumerable : false,
        get: getter,
        set: setter,
      });
      undo.push(() => {
        try {
          if (Object.getOwnPropertyDescriptor(req, prop)?.get !== getter) return;
          if (ownDesc) Object.defineProperty(req, prop, ownDesc);
          else delete req[prop];
        } catch {
          // ignore
        }
      });
    } catch {
      names.add(HEADER_VIEWS);
    }
  }

  active = true;

  return {
    reads: () => ({ all: everything, names }),
    stop() {
      if (!active) return;
      active = false;
      for (const u of undo) u();
    },
  };
}

/** Add the headers a handler read to what the response is known to vary on. */
function withReads(
  vary: VarySnapshot | undefined,
  reads: HeaderReadSnapshot | undefined,
  getRequestHeader: (name: string) => unknown
): VarySnapshot | undefined {
  if (vary === "*" || reads === undefined) return vary;
  const names: string[] = [];
  if (reads.all) names.push(ALL_HEADERS);
  for (const n of reads.names) names.push(n);
  if (names.length === 0) return vary;
  const snap: Record<string, string | null> = Object.assign(Object.create(null), vary ?? {});
  for (const name of names) snap[name] = presentHeaderValue(getRequestHeader(name));
  return snap;
}

// ─── Key helpers ──────────────────────────────────────────────────────

/** Fingerprint of the TLS client certificate, when the connection presented one. */
function tlsClientIdentity(req: any): string | undefined {
  try {
    const socket = req?.socket ?? req?.connection;
    if (socket && typeof socket.getPeerCertificate === "function") {
      const cert = socket.getPeerCertificate();
      return cert?.fingerprint256 || cert?.fingerprint || undefined;
    }
  } catch {
    // not a TLS socket
  }
  return undefined;
}

/**
 * Everything earlier middleware left on the request: any own property that is
 * not a standard request field. The response may depend on it (a resolved
 * tenant, a decoded token, a feature-flag set, ...), and nothing else in the
 * key would capture that.
 */
function attachedRequestState(
  req: any,
  res: any,
  ignored: Set<string>,
  contentIgnored: Set<string> = new Set(),
  stripQuery: Set<string> = DEFAULT_STRIP_QUERY
): unknown[] | undefined {
  if (req === null || typeof req !== "object") return undefined;
  const builtin = builtinRequestKeys();
  const state: unknown[] = [];

  // Every own key: enumerable or not, string or symbol.
  for (const prop of Reflect.ownKeys(req)) {
    if (builtin.has(prop)) continue;
    if (typeof prop === "symbol") {
      const name = prop.description ?? "";
      if ((!builtin.size || req.httpVersionMajor >= 2) && NODE_REQUEST_SYMBOLS.has(name)) continue;
      if (req.httpVersionMajor >= 2 && HTTP2_REQUEST_SYMBOLS.has(name)) continue;
    } else if (STANDARD_REQUEST_PROPS.has(prop) || ignored.has(prop)) {
      continue;
    }
    const value = req[prop];
    if (value === undefined) continue;
    state.push(["req", prop, value]);
  }

  const contentOf = (
    label: string,
    holder: unknown,
    skipKeys?: Set<string>
  ) => {
    if (holder === undefined) return;
    if (holder === null || typeof holder !== "object" ||
        (Object.getPrototypeOf(holder) !== Object.prototype && Object.getPrototypeOf(holder) !== null &&
         !(label === "session" && (holder as { req?: unknown }).req === req))) {
      state.push(["value", label, holder]);
      return;
    }
    // A property named toJSON is data here. It must not get to replace
    // the rest of this holder (including tenant identity) during keying.
    const content = new Map<PropertyKey, unknown>();
    for (const k of Reflect.ownKeys(holder)) {
      if (typeof k === "string" && skipKeys?.has(k)) continue;
      const value = (holder as Record<PropertyKey, unknown>)[k];
      // Express sessions can carry a non-enumerable back-reference to
      // the request. Other hidden fields can identify the tenant.
      if (label === "session" && k === "req" && value === req) continue;
      content.set(k, value);
    }
    if (content.size > 0) state.push(["holder", label, content]);
  };

  // What a session holds can differ between two requests with the same
  // cookie; its `cookie` bookkeeping (expiry clock) says nothing about content.
  if (!contentIgnored.has("session")) contentOf("session", req.session, new Set(["cookie"]));
  // The parsed query normally mirrors the URL, unless middleware rewrote it.
  // Exclude stripped tracking/cache-buster query params so req.query matches URL canonicalization.
  if (!contentIgnored.has("query")) contentOf("query", req.query, stripQuery);
  // res.locals is where Express/Connect middleware conventionally leaves per-request state.
  contentOf("res.locals", res?.locals ?? req.res?.locals);

  return state.length > 0 ? state : undefined;
}

/**
 * True when the request announces a body that nothing has parsed. Once a body
 * parser mounted earlier has run, `req.body` is attached state and is keyed.
 */
function hasUnreadBody(req: any): boolean {
  if (req === null || typeof req !== "object") return false;
  // Read to the end by someone (a body parser marks `_body`; any consumer
  // ends the stream). `req.body` alone proves nothing: parsers set it to {}
  // for content types they skip, without reading anything.
  if (req._body === true || req.readableEnded === true) return false;
  const headers = req.headers;
  if (headers === null || typeof headers !== "object") return false;
  let seenContentLength = false;
  for (const [k, v] of Object.entries(headers)) {
    if (v === undefined) continue;
    const lower = k.toLowerCase();
    if (lower === "transfer-encoding") return true;
    if (lower === "content-length") {
      if (seenContentLength) return true; // duplicate Content-Length: fail closed
      seenContentLength = true;
      if (Array.isArray(v)) {
        if (v.length !== 1) return true;
        const trimmed = String(v[0]).trim();
        if (!/^\d+$/.test(trimmed) || Number(trimmed) > 0) return true;
      } else {
        const trimmed = String(v).trim();
        if (!/^\d+$/.test(trimmed) || Number(trimmed) > 0) return true;
      }
    }
  }
  // HTTP/2 announces a body by not ending the stream with the headers
  if (req.httpVersionMajor >= 2 && req.stream && req.stream.endAfterHeaders === false) return true;
  // Not a real stream (a test double, another framework): go by what is there
  return false;
}

/**
 * The URL the router will match, when earlier middleware rewrote `req.url`
 * so that it no longer follows from the URL the client sent.
 */
function routedUrlPart(req: any): string {
  if (typeof req?.url !== "string" || typeof req.originalUrl !== "string") return "";
  const base = req.baseUrl ?? "";
  if (base + req.url === req.originalUrl) return "";
  // At a mount root Express turns "/api?x=1" into base "/api" + url "/?x=1"
  if (base !== "" && (req.url === "/" || req.url.startsWith("/?")) && base + req.url.slice(1) === req.originalUrl) {
    return "";
  }
  return ` u:${strongHash(req.url)}`;
}

/** Suffix that separates callers identified by something other than a header. */
function identityKeyPart(
  opts: MiddlewareOptions,
  req: any,
  res: any,
  includeTls: boolean,
  ignoredProps: Set<string> = new Set(BOOKKEEPING_REQUEST_PROPS),
  stripQuery: Set<string> = DEFAULT_STRIP_QUERY
): string {
  const tls = includeTls && !opts.ignoreIdentityHeaders ? tlsClientIdentity(req) : undefined;
  const custom = opts.identity ? opts.identity(req) : undefined;

  // What middleware mounted earlier left on the request (body, rewritten query,
  // res.locals, attached properties) stays keyed even when ignoreIdentityHeaders is true.
  try {
    const upstream = includeTls
      ? attachedRequestState(req, res, ignoredProps, new Set(opts.ignoreRequestProps ?? []), stripQuery)
      : undefined;
    if (tls === undefined && custom == null && !upstream) return "";
    const attached = upstream ? stringifyRequest(upstream, MAX_STATE_NODES) : "";
    const named = stringifyRequest([tls ?? null, custom ?? null], MAX_STATE_NODES);
    return ` id:${strongHash(named + attached)}`;
  } catch {
    // A getter may throw a value that cannot itself be inspected or printed.
    throw new UnkeyableRequest();
  }
}

function buildCoalescer(
  coalescerOrOpts: Coalescer | MiddlewareOptions | undefined,
  maybeOpts?: MiddlewareOptions
): {
  coalescer: Coalescer;
  opts: MiddlewareOptions;
} {
  if (coalescerOrOpts instanceof Coalescer) {
    return { coalescer: coalescerOrOpts, opts: maybeOpts ?? {} };
  }
  const opts = coalescerOrOpts ?? {};
  // Keys contain client-chosen URLs: never let the cache grow without bound.
  // HTTP `next()` is single-shot and cannot be re-invoked safely by Coalescer retry.
  return {
    coalescer: new Coalescer({
      ...opts,
      maxEntries: opts.maxEntries ?? DEFAULT_MAX_ENTRIES,
      retry: undefined,
    }),
    opts,
  };
}

function keyOptions(opts: MiddlewareOptions): CanonicalHttpKeyOptions {
  const includeHeaders = [
    // Which site / tenant / scheme the request is for
    ...ROUTING_HEADERS,
    // A 206 or 304 is only a valid answer to a request that asked for it
    ...VARIANT_HEADERS,
    ...(opts.ignoreIdentityHeaders ? [] : IDENTITY_HEADERS),
    ...(opts.includeHeaders ?? []),
  ];
  return { includeHeaders, stripQueryParams: opts.stripQueryParams };
}

// ─── Express / Connect ────────────────────────────────────────────────

/** Node's Buffer (this middleware targets Node servers); typed loosely to avoid requiring @types/node. */
const NodeBuffer: any = (globalThis as any).Buffer;

function toBuffer(chunk: unknown, encoding?: string): Uint8Array {
  if (typeof chunk === "string") return NodeBuffer.from(chunk, encoding || "utf8");
  if (chunk instanceof Uint8Array) return NodeBuffer.from(chunk);
  return NodeBuffer.from(String(chunk));
}

function isResponseGone(res: any): boolean {
  return Boolean(res?.destroyed || res?.closed || res?.writableEnded);
}

function utf8ByteLength(s: string): number {
  return typeof NodeBuffer?.byteLength === "function"
    ? NodeBuffer.byteLength(s, "utf8")
    : new TextEncoder().encode(s).byteLength;
}

/** Measure and snapshot the exact same serialization. Invoking a custom
 * toJSON twice can change the output or bypass the size check. */
function captureFallbackBody(
  kind: "json" | "send",
  body: unknown,
  limit: number
): { body: unknown; size: number } | undefined {
  if (body === undefined) return { body, size: 0 };
  if (kind === "send") {
    if (body === null) return { body, size: 0 };
    if (typeof body === "string") {
      const size = utf8ByteLength(body);
      return size <= limit ? { body, size } : undefined;
    }
    if (ArrayBuffer.isView(body) || body instanceof ArrayBuffer) {
      const size = body.byteLength;
      if (size > limit) return undefined;
      const bytes = ArrayBuffer.isView(body)
        ? new Uint8Array(body.buffer, body.byteOffset, size)
        : new Uint8Array(body);
      return { body: NodeBuffer.from(bytes), size };
    }
  }
  try {
    const json = JSON.stringify(body);
    if (json === undefined) return undefined;
    const size = utf8ByteLength(json);
    return size <= limit ? { body: JSON.parse(json), size } : undefined;
  } catch {
    return undefined;
  }
}

/**
 * Run the real handler for the first ("leader") request. The leader's response
 * goes to its own socket untouched; we only observe what is written so the
 * same response can be replayed to the requests waiting behind it.
 */
function captureLeader(
  req: any,
  res: any,
  next: (err?: any) => void,
  requestHeader: (name: string) => unknown,
  tracker: HeaderReadTracker | undefined,
  maxBodyBytes: number,
  maxCachedBodyBytes: number,
  timeoutMs: number
): Promise<CapturedResponse> {
  return new Promise<CapturedResponse>((resolve, reject) => {
    if (isResponseGone(res)) {
      tracker?.stop();
      resolve({ passthrough: true, retryable: true });
      return;
    }

    const names = [
      "writeHead",
      "flushHeaders",
      "write",
      "end",
      "send",
      "json",
      "setHeader",
      "appendHeader",
      "removeHeader",
      "addTrailers",
    ] as const;
    const orig: Record<string, any> = {};
    const hadOwn: Record<string, boolean> = {};
    const patched: Record<string, any> = {};
    for (const name of names) {
      orig[name] = res[name];
      hadOwn[name] = Object.prototype.hasOwnProperty.call(res, name);
    }

    // Headers already on the response were put there by middleware mounted
    // before this one, for THIS request (request id echo, CORS origin, rate
    // limit counters). Every request gets its own from that middleware, so
    // they are not part of what is handed to others.
    const presetHeaders: HeaderMap = Object.assign(
      Object.create(null),
      typeof res.getHeaders === "function" ? res.getHeaders() : {}
    );

    // Names the handler itself wrote, even if to the value they already had
    const touched = new Set<string>();
    let trailersSent = false;
    let ending = false;
    let finishingFallback = false;

    // Headers given straight to writeHead() never show up in getHeaders()
    const writeHeadHeaders: HeaderMap = Object.create(null);
    const chunks: Uint8Array[] = [];
    let bytes = 0;
    let overflow = false;
    let settled = false;
    // Content-Encoding as the handler set it, before anything below us (e.g. a
    // compression middleware mounted earlier) had a chance to add its own.
    let encodingAtFirstWrite: unknown;
    let sawFirstWrite = false;
    let checkedHeaders = false;

    const restore = () => {
      for (const name of names) {
        // Only undo our own hook. If another middleware has wrapped the method
        // since, leave its wrapper alone: our hook is inert once settled.
        if (patched[name] === undefined || res[name] !== patched[name]) continue;
        if (hadOwn[name]) res[name] = orig[name];
        else delete res[name];
      }
    };

    const settle = () => {
      if (settled) return false;
      settled = true;
      stopTimer();
      if (typeof res.removeListener === "function") res.removeListener("close", onClose);
      restore();
      // Whatever is read from now on (loggers, finish hooks) did not shape the response
      tracker?.stop();
      return true;
    };

    const finish = (captured: CapturedResponse) => {
      if (settle()) resolve(captured);
    };

    const checkEarlyPassthrough = () => {
      if (settled) return;
      const getCurrent = (name: string) => {
        const wh = getHeader(writeHeadHeaders, name);
        if (wh !== undefined) return wh;
        return typeof res.getHeader === "function" ? res.getHeader(name) : undefined;
      };
      const ct = headerValue(getCurrent("content-type"));
      if (/^\s*text\/event-stream\b/i.test(ct)) {
        overflow = true;
        chunks.length = 0;
        finish({ passthrough: true });
        return;
      }
      const clRaw = getCurrent("content-length");
      if (clRaw !== undefined) {
        const declared = Number(Array.isArray(clRaw) ? clRaw[0] : clRaw);
        if (Number.isFinite(declared) && declared > maxBodyBytes) {
          overflow = true;
          chunks.length = 0;
          finish({ passthrough: true });
        }
      }
    };

    const snapshot = (kind: "raw" | "json" | "send", body: any, measuredSize?: number): CapturedResponse => {
      const headers: HeaderMap = Object.assign(
        Object.create(null),
        typeof res.getHeaders === "function" ? res.getHeaders() : {},
        writeHeadHeaders
      );

      if (kind === "raw") {
        // We recorded the bytes the handler wrote. If a Content-Encoding only
        // appeared afterwards, a layer below us encoded them on the way out:
        // our bytes are the unencoded ones, so those headers do not describe them.
        const finalEncoding = getHeader(headers, "content-encoding");
        if (finalEncoding !== undefined && headerValue(encodingAtFirstWrite) !== headerValue(finalEncoding)) {
          for (const k of Object.keys(headers)) {
            const lower = k.toLowerCase();
            if (lower === "content-encoding" || lower === "content-length") delete headers[k];
          }
        }
      }

      // The rules below look at the complete header set; only the stored
      // copy leaves out what earlier middleware set and the handler kept.
      const full: HeaderMap = Object.assign(Object.create(null), headers);
      const get = (name: string) => getHeader(full, name);
      const statusCode = res.statusCode || 200;
      const isEventStream = /^\s*text\/event-stream\b/i.test(headerValue(get("content-type")));
      if (statusCode < 200 || isEventStream) {
        return { passthrough: true };
      }

      for (const k of Object.keys(headers)) {
        const lower = k.toLowerCase();
        // HTTP/2 pseudo-headers (":status") are not headers to set
        if (lower.startsWith(":")) {
          delete headers[k];
          continue;
        }
        if (touched.has(lower) || getHeader(writeHeadHeaders, lower) !== undefined) {
          if (Array.isArray(headers[k])) headers[k] = (headers[k] as string[]).slice();
          continue;
        }
        const before = getHeader(presetHeaders, lower);
        if (before !== undefined && headerValue(before) === headerValue(headers[k])) {
          delete headers[k];
        } else if (Array.isArray(headers[k])) {
          headers[k] = (headers[k] as string[]).slice();
        }
      }
      // Pre-set headers the handler took away again must go for everyone
      const removed = Array.from(new Set([...Object.keys(presetHeaders).map(k => k.toLowerCase()), ...touched]))
        .filter((k) => !k.startsWith(":") && getHeader(full, k) === undefined);
      const size = kind === "raw" ? (body as Uint8Array).length : (measuredSize ?? 0);
      // Trailers are sent after the body and are not captured: a response
      // announcing them cannot be reproduced for anyone else.
      const hasTrailers = trailersSent || get("trailer") !== undefined;
      return {
        statusCode,
        headers,
        removed,
        kind,
        body,
        vary: withReads(varySnapshot(get("vary"), requestHeader), tracker?.reads(), requestHeader),
        personal: isPersonal(get) || hasTrailers,
        cacheable:
          statusCode >= 200 &&
          statusCode < 400 &&
          !hasTrailers &&
          size <= maxCachedBodyBytes &&
          !forbidsCaching(get, Date.now()),
      };
    };

    const captureEncoding = () => {
      if (sawFirstWrite) return;
      sawFirstWrite = true;
      encodingAtFirstWrite =
        writeHeadHeaders["content-encoding"] ??
        (typeof res.getHeader === "function" ? res.getHeader("content-encoding") : undefined);
    };

    const record = (chunk: unknown, encoding: unknown) => {
      if (settled) return;
      captureEncoding();
      if (!checkedHeaders) {
        checkedHeaders = true;
        checkEarlyPassthrough();
        if (settled) return;
      }
      if (overflow || chunk === undefined || chunk === null || typeof chunk === "function") return;
      if (chunk instanceof Uint8Array && chunk.byteLength > maxBodyBytes - bytes) {
        overflow = true;
        chunks.length = 0;
        finish({ passthrough: true });
        return;
      }
      const buf = toBuffer(chunk, typeof encoding === "string" ? encoding : undefined);
      bytes += buf.length;
      if (bytes > maxBodyBytes) {
        overflow = true;
        chunks.length = 0;
        finish({ passthrough: true });
      } else {
        chunks.push(buf);
      }
    };

    // The handler never answered (hung, or its client went away): release the
    // waiting requests so one stuck handler cannot pin the key forever.
    // Ignore close emitted synchronously during/after normal response end().
    const onClose = () => {
      if (!ending && !finishingFallback) finish({ passthrough: true, retryable: true });
    };
    const stopTimer = startTimeout(timeoutMs, () => finish({ passthrough: true }));
    if (typeof res.on === "function") res.on("close", onClose);

    if (typeof orig.writeHead === "function") {
      patched.writeHead = function (this: any, status: unknown, reasonOrHeaders?: unknown, maybeHeaders?: unknown) {
        if (!settled) {
          const given = typeof reasonOrHeaders === "string" ? maybeHeaders : reasonOrHeaders;
          const add = (name: string, value: unknown) => {
            if (value === undefined) return;
            const lower = name.toLowerCase();
            const incoming = Array.isArray(value) ? value.map(String) : String(value);
            const existing = writeHeadHeaders[lower];
            // A name given twice keeps both values (e.g. two Cache-Control lines)
            if (existing === undefined) {
              writeHeadHeaders[lower] = incoming;
            } else {
              const prev = Array.isArray(existing) ? existing : [String(existing)];
              const next = Array.isArray(incoming) ? incoming : [incoming];
              writeHeadHeaders[lower] = [...prev, ...next];
            }
          };
          if (Array.isArray(given)) {
            // [name, value, name, value, ...] or [[name, value], ...]
            const flat = Array.isArray(given[0]) ? (given as unknown[][]).flat() : given;
            for (let i = 0; i + 1 < flat.length; i += 2) add(String(flat[i]), flat[i + 1]);
          } else if (given && typeof given === "object") {
            for (const [k, v] of Object.entries(given as HeaderMap)) {
              add(k, v);
            }
          }
          // Capture Content-Encoding before orig.writeHead runs (e.g. before compression's on-headers hook).
          captureEncoding();
          if (Number(status) === 101) {
            finish({ passthrough: true });
          } else {
            checkedHeaders = true;
            checkEarlyPassthrough();
          }
        }
        return orig.writeHead.apply(this, arguments);
      };
    }

    if (typeof orig.flushHeaders === "function") {
      patched.flushHeaders = function (this: any) {
        // Explicit flushing starts a streaming response even without a
        // Content-Length or an SSE media type. Don't hold its followers.
        finish({ passthrough: true });
        return orig.flushHeaders.apply(this, arguments);
      };
    }

    for (const name of ["setHeader", "appendHeader", "removeHeader"] as const) {
      if (typeof orig[name] !== "function") continue;
      patched[name] = function (this: any, headerName: unknown) {
        if (!settled && typeof headerName === "string") touched.add(headerName.toLowerCase());
        return orig[name].apply(this, arguments);
      };
    }

    if (typeof orig.addTrailers === "function") {
      patched.addTrailers = function (this: any) {
        if (!settled) trailersSent = true;
        return orig.addTrailers.apply(this, arguments);
      };
    }

    if (typeof orig.write === "function") {
      patched.write = function (this: any, chunk: unknown, encoding: unknown) {
        // (HTTP/2's end(chunk) calls write(chunk) itself: count the chunk once)
        if (!ending) record(chunk, encoding);
        return orig.write.apply(this, arguments);
      };
    }

    if (typeof orig.end === "function") {
      patched.end = function (this: any, chunk: unknown, encoding: unknown) {
        record(chunk, encoding);
        let ret: unknown;
        ending = true;
        try {
          ret = orig.end.apply(this, arguments);
        } finally {
          ending = false;
        }
        finish(overflow ? { passthrough: true } : snapshot("raw", NodeBuffer.concat(chunks)));
        return ret;
      };
    }

    // Real frameworks route send()/json() through end(), which is captured
    // above with the final headers. These hooks only matter for response
    // objects whose send()/json() do not call end().
    for (const name of ["send", "json"] as const) {
      if (typeof orig[name] !== "function") continue;
      patched[name] = function (this: any, body: unknown) {
        let ret: unknown;
        finishingFallback = true;
        try {
          ret = orig[name].apply(this, arguments);
        } finally {
          finishingFallback = false;
        }
        if (!settled) {
          const copy = captureFallbackBody(name, body, maxBodyBytes);
          finish(copy ? snapshot(name, copy.body, copy.size) : { passthrough: true });
        }
        return ret;
      };
    }

    for (const name of names) {
      if (patched[name] !== undefined) res[name] = patched[name];
    }

    try {
      const out: unknown = next();
      if (
        out !== null &&
        (typeof out === "object" || typeof out === "function") &&
        typeof (out as PromiseLike<unknown>).then === "function"
      ) {
        (out as PromiseLike<unknown>).then(undefined, (err) => {
          if (settle()) reject(err);
        });
      }
    } catch (err) {
      if (settle()) reject(err);
    }
  });
}

/** Headers that describe one connection or one recipient, and are never copied to another response. */
const NOT_REPLAYED = new Set([
  "connection",
  "keep-alive",
  "transfer-encoding",
  "upgrade",
  "te",
  "trailer",
  "proxy-authenticate",
  "set-cookie",
]);

/** Send a captured response to a request that waited behind the leader. */
function replay(res: any, captured: Exclude<CapturedResponse, Passthrough>): void {
  if (res.headersSent || isResponseGone(res)) return;

  if (typeof res.status === "function") {
    res.status(captured.statusCode);
  } else {
    res.statusCode = captured.statusCode;
  }

  if (typeof res.removeHeader === "function") {
    for (const k of captured.removed ?? []) res.removeHeader(k);
  }
  if (typeof res.setHeader === "function") {
    for (const [k, v] of Object.entries(captured.headers)) {
      if (v === undefined || k.startsWith(":") || NOT_REPLAYED.has(k.toLowerCase())) continue;
      res.setHeader(k, Array.isArray(v) ? v.slice() : v);
    }
  }

  const body = captured.body;
  const payload = body instanceof Uint8Array
    ? NodeBuffer.from(body)
    : body && typeof body === "object" ? JSON.parse(JSON.stringify(body)) : body;

  const call = (...candidates: string[]) => {
    for (const name of candidates) {
      if (typeof res[name] === "function") {
        res[name](payload);
        return;
      }
    }
  };

  if (captured.kind === "raw") call("end", "send");
  else if (captured.kind === "json") call("json", "send", "end");
  else call("send", "json", "end");
}

export type ExpressCoalesceMiddleware = ((req: any, res: any, next: (err?: any) => void) => void) & {
  readonly coalescer: Coalescer;
};

/**
 * Express / Connect compatible middleware.
 *
 * Deduplicates concurrent incoming HTTP requests matching configured methods.
 * Request headers, TLS certificates, and non-standard properties attached to
 * `req`/`res.locals` are included in the key; state kept outside `req`/`res.locals`
 * (e.g. in a `WeakMap` or `AsyncLocalStorage`) must be passed via `identity`.
 */
export function createExpressMiddleware(
  coalescerOrOpts?: Coalescer | MiddlewareOptions,
  maybeOpts?: MiddlewareOptions
): ExpressCoalesceMiddleware {
  const { coalescer, opts } = buildCoalescer(coalescerOrOpts, maybeOpts);
  const methods = new Set((opts.methods || ["GET", "HEAD"]).map((m) => m.toUpperCase()));
  const canonicalOpts = keyOptions(opts);
  const includedInBaseKey = opts.keyGenerator
    ? undefined
    : new Set((canonicalOpts.includeHeaders ?? []).map((h) => h.toLowerCase()));
  const stripQuery = opts.stripQueryParams ? new Set(opts.stripQueryParams) : DEFAULT_STRIP_QUERY;
  const maxBodyBytes = sanitizeByteLimit(opts.maxBodyBytes, 1024 * 1024);
  const maxCachedBodyBytes = Math.min(maxBodyBytes, sanitizeByteLimit(opts.maxCachedBodyBytes, 256 * 1024));
  const handlerTimeoutMs = sanitizeTimeoutMs(opts.handlerTimeoutMs, 30_000);
  const headerMode = opts.headerMode ?? (opts.keyGenerator ? "listed" : "auto");
  const ignored = (opts.ignoreHeaders ?? []).map((h) => h.toLowerCase());
  const explicitInclude = new Set((opts.includeHeaders ?? []).map((h) => h.toLowerCase()));
  const identityNoise = opts.ignoreIdentityHeaders
    ? IDENTITY_HEADERS.filter((h) => !explicitInclude.has(h))
    : [];
  const noise = new Set([...NOISE_HEADERS, ...ignored, ...identityNoise]);
  const untracked = new Set([...CONNECTION_HEADERS, ...ignored]);
  const keyedOnAll = headerMode === "all" ? noise : undefined;
  const ignoredProps = new Set([...BOOKKEEPING_REQUEST_PROPS, ...(opts.ignoreRequestProps ?? [])]);
  const varyIndex = new VaryIndex();
  class HandlerFailure {
    constructor(readonly cause: unknown) {}
  }

  function handle(req: any, res: any, next: (err?: any) => void, isRetry: boolean): void {
    if (isResponseGone(res)) return;

    if (res.headersSent) return next();
    let requestHeader: ReturnType<typeof expressHeaderGetter>;
    try {
      requestHeader = expressHeaderGetter(req, noise, headerMode === "all");
    } catch {
      return next();
    }
    const { method, url, originalUrl, baseUrl } = req;
    const readIdentity = () => identityKeyPart(opts, req, res, !opts.keyGenerator, ignoredProps, stripQuery);
    let identity: string;

    // A request body that no parser has read yet cannot be part of the key:
    // two requests that differ only in their body would look identical.
    if (hasUnreadBody(req)) {
      next();
      return;
    }

    let baseKey: string;
    try {
      baseKey = opts.keyGenerator
        ? opts.keyGenerator(req)
        : canonicalHttpKey(req.method, req.originalUrl || req.url, null, req.headers, canonicalOpts);
      if (!opts.keyGenerator) baseKey += routedUrlPart(req);
      identity = readIdentity();
      baseKey += identity;
      if (headerMode === "all") baseKey += ` a:${headerValue(requestHeader(ALL_HEADERS))}`;
    } catch (err) {
      if (err instanceof UnkeyableRequest) next();
      else next(err);
      return;
    }

    // Key on whatever this route is already known to vary on
    const varied = varyIndex.lookup(baseKey);
    if (varied === "*") {
      next();
      return;
    }
    const key = varied ? variantKey(baseKey, varied, requestHeader) : baseKey;

    // Upstream middleware can mutate a queued request or a waiting follower.
    // In that case run its handler independently, outside the original key.
    const unchanged = () => {
      try {
        return req.method === method && req.url === url && req.originalUrl === originalUrl &&
          req.baseUrl === baseUrl && readIdentity() === identity &&
          expressHeaderGetter(req, noise)(HEADER_SNAPSHOT) === requestHeader(HEADER_SNAPSHOT);
      } catch {
        return false;
      }
    };
    let isLeader = false;

    const followerAbort = new AbortController();
    const onFollowerClose = () => {
      if (!isLeader) followerAbort.abort();
    };
    const detachFollowerClose = () => {
      if (typeof res.removeListener === "function") res.removeListener("close", onFollowerClose);
    };
    if (typeof res.on === "function") res.on("close", onFollowerClose);

    const dedupePromise = coalescer.dedupe<CapturedResponse>(
      key,
      async (_signal, ctx) => {
        if (res.headersSent || !unchanged()) return { passthrough: true };
        isLeader = true;
        detachFollowerClose();
        // A close can race dispatch between selecting the group leader
        // and running its origin callback on the next microtask.
        if (followerAbort.signal.aborted) return { passthrough: true, retryable: true };
        let tracker: HeaderReadTracker | undefined;
        let captured: CapturedResponse;
        try {
          tracker = headerMode === "auto" ? trackHeaderReads(req, untracked) : undefined;
          captured = await captureLeader(
            req, res, next, requestHeader, tracker, maxBodyBytes, maxCachedBodyBytes, handlerTimeoutMs
          );
        } catch (err) {
          tracker?.stop();
          // On SWR refresh, Coalescer resolves dedupe() with the stale value and
          // swallows startInflight rejections, so forward errors to Express here
          // to ensure the refreshing caller's response never hangs.
          if (ctx.revalidating && !res.headersSent && !isResponseGone(res)) next(err);
          throw new HandlerFailure(err);
        } finally {
          tracker?.stop();
        }
        if (!captured.passthrough) {
          // A route answering with per-request responses is not worth
          // queueing behind: remember it like `Vary: *`. Only learn "*" on
          // non-error responses so transient 4xx/5xx errors with no-store/Vary:*
          // cannot permanently poison the route.
          if (captured.personal) {
            if (captured.statusCode < 400) varyIndex.learn(baseKey, "*");
          } else {
            const snap = beyondKey(captured.vary, keyedOnAll, includedInBaseKey);
            if (snap !== "*" || captured.statusCode < 400) varyIndex.learn(baseKey, snap);
          }

          // First sight of what this route depends on: the response cannot
          // be cached under the key it was requested with, so store it
          // under the variant key that later requests will use.
          const learned = varyIndex.lookup(baseKey);
          if (
            !ctx.invalidated &&
            Array.isArray(learned) &&
            captured.cacheable &&
            !captured.personal &&
            !keyCoversVary(captured.vary, varied, keyedOnAll, includedInBaseKey) &&
            keyCoversVary(captured.vary, learned, keyedOnAll, includedInBaseKey)
          ) {
            coalescer.prime(variantKey(baseKey, learned, requestHeader), captured, { onlyIfIdle: true, source: ctx });
          }
        }
        return captured;
      },
      // Per-call rule, so it also applies to a Coalescer instance you passed in
      {
        signal: followerAbort.signal,
        retry: { attempts: 1 },
        shouldCache: (captured) =>
          !captured.passthrough &&
          captured.cacheable &&
          !captured.personal &&
          keyCoversVary(captured.vary, varied, keyedOnAll, includedInBaseKey),
      }
    );

    dedupePromise
      .then((captured) => {
        detachFollowerClose();
        // The leader's handler already answered (or is answering) its own request natively.
        if (isLeader) return;
        if (followerAbort.signal.aborted || isResponseGone(res)) return;

        if (res.headersSent || !unchanged()) return next();
        if (captured.passthrough) {
          if (captured.retryable && !isRetry) {
            // Leader disconnected: re-enter once so surviving followers coalesce behind a single new leader.
            handle(req, res, next, true);
          } else {
            next();
          }
          return;
        }

        if (captured.personal) {
          // Response made for the first request only
          next();
          return;
        }

        if (!varyMatches(captured.vary, requestHeader)) {
          // The response varies on a header this request differs in. The route's
          // Vary is known now, so go round once with the variant key and
          // coalesce with the requests that DO match.
          if (isRetry) next();
          else handle(req, res, next, true);
          return;
        }

        replay(res, captured);
      })
      .catch((err) => {
        detachFollowerClose();
        if (followerAbort.signal.aborted || isResponseGone(res)) return;
        if (err instanceof HandlerFailure && !isLeader) {
          // This handler may have failed before the route's Vary was known.
          void Promise.resolve().then(() => next()).catch(next);
        } else if (!res.headersSent) next(err instanceof HandlerFailure ? err.cause : err);
      });
  }

  const middleware = function coalesceMiddleware(req: any, res: any, next: (err?: any) => void) {
    if (!methods.has(req.method?.toUpperCase())) {
      return next();
    }
    handle(req, res, next, false);
  } as ExpressCoalesceMiddleware;

  Object.defineProperty(middleware, "coalescer", {
    value: coalescer,
    enumerable: true,
    writable: false,
    configurable: false,
  });

  return middleware;
}

// ─── Web standard (Request / Response) ────────────────────────────────

const NULL_BODY_STATUS = new Set([204, 205, 304]);
const WEB_READ_TIMED_OUT = Symbol("timedOut");

/** Internal wrapper signaling that the leader's Web `next()` threw an error. */
class WebLeaderError extends Error {
  readonly causeErr: unknown;
  constructor(causeErr: unknown) {
    // Even inspecting a rejection (a revoked proxy or a throwing message
    // getter) can throw. Always settle the shared promise first.
    super("Leader handler failed");
    this.name = "WebLeaderError";
    this.causeErr = causeErr;
  }
}

function concatBytes(chunks: Uint8Array[], total: number): Uint8Array {
  const out = new Uint8Array(total);
  let at = 0;
  for (const c of chunks) {
    out.set(c, at);
    at += c.byteLength;
  }
  return out;
}

/** A stream that first replays what was already read, then continues with the rest. */
function resumeStream(
  consumed: Uint8Array[],
  reader: ReadableStreamDefaultReader<Uint8Array>,
  pendingRead?: Promise<ReadableStreamReadResult<Uint8Array>>
): ReadableStream<Uint8Array> {
  let index = 0;
  return new ReadableStream<Uint8Array>({
    async pull(controller) {
      if (index < consumed.length) {
        controller.enqueue(consumed[index++]);
        if (index === consumed.length) consumed.length = 0;
        return;
      }
      // The timeout can win while read() is still consuming the next chunk.
      const read = pendingRead ?? reader.read();
      pendingRead = undefined;
      const { done, value } = await read;
      if (done) controller.close();
      else controller.enqueue(value);
    },
    cancel(reason) {
      return reader.cancel(reason);
    },
  });
}

/**
 * Run the real handler for the first ("leader") request and read its body,
 * within a size and time budget.
 *
 * - `shared` rejects when the handler fails, so the breaker observes failures.
 *   Otherwise it resolves with a buffered response or a passthrough marker
 *   (timeout, body too large, event stream).
 * - `leader` is what the first request itself gets back: always its own
 *   handler's response (or error), complete, even when sharing was abandoned.
 */
function captureWebLeader(
  next: () => Promise<Response>,
  requestHeader: (name: string) => unknown,
  maxBodyBytes: number,
  maxCachedBodyBytes: number,
  timeoutMs: number,
  background = false
): { shared: Promise<SharedWebResponse>; leader: Promise<Response> } {
  let resolveShared!: (value: SharedWebResponse) => void;
  let rejectShared!: (err: unknown) => void;
  const shared = new Promise<SharedWebResponse>((resolve, reject) => {
    resolveShared = resolve;
    rejectShared = reject;
  });

  const leader = (async (): Promise<Response> => {
    let timedOut = false;
    let triggerTimeout!: () => void;
    const timeoutReached = new Promise<void>((r) => (triggerTimeout = r));
    const stopTimer = startTimeout(timeoutMs, () => {
      timedOut = true;
      resolveShared({ passthrough: true });
      triggerTimeout();
    });

    try {
      const response = await next();
      if (response.status < 200) {
        if (background && response.body && !response.bodyUsed) {
          void response.body.cancel().catch(() => {});
        }
        resolveShared({ passthrough: true });
        return response;
      }

      const init = { status: response.status, statusText: response.statusText, headers: response.headers };
      const get = (name: string) => response.headers.get(name) ?? undefined;

      const describe = (body: Uint8Array | null): SharedWebResponse => ({
        status: response.status,
        statusText: response.statusText,
        headers: Array.from(response.headers.entries()),
        body,
        vary: varySnapshot(get("vary"), requestHeader),
        personal: isPersonal(get),
        cacheable:
          response.status >= 200 &&
          response.status < 400 &&
          (body?.byteLength ?? 0) <= maxCachedBodyBytes &&
          !forbidsCaching(get, Date.now()),
      });

      if (response.body === null || NULL_BODY_STATUS.has(response.status)) {
        resolveShared(describe(null));
        return response;
      }

      // Never try to buffer something that is endless or known to be too big
      const declared = Number(get("content-length"));
      const isEventStream = /^\s*text\/event-stream/i.test(headerValue(get("content-type")));
      if (isEventStream || declared > maxBodyBytes || response.bodyUsed) {
        if (background && !response.bodyUsed) {
          void response.body.cancel().catch(() => {});
        }
        resolveShared({ passthrough: true });
        return response;
      }

      if (timedOut) {
        if (background) {
          void response.body.cancel().catch(() => {});
        }
        resolveShared({ passthrough: true });
        return response;
      }

      const reader = response.body.getReader();
      const chunks: Uint8Array[] = [];
      let total = 0;
      const timeoutStep = timeoutReached.then((): typeof WEB_READ_TIMED_OUT => WEB_READ_TIMED_OUT);
      const stopSharing = (pendingRead?: Promise<ReadableStreamReadResult<Uint8Array>>) => {
        resolveShared({ passthrough: true });
        if (background) {
          void reader.cancel().catch(() => {});
          return response;
        }
        return new Response(resumeStream(chunks, reader, pendingRead), init);
      };
      for (;;) {
        if (total > maxBodyBytes || timedOut) return stopSharing();
        const readPromise = reader.read();
        const step = await Promise.race([readPromise, timeoutStep]);
        if (step === WEB_READ_TIMED_OUT) return stopSharing(readPromise);
        const { done, value } = step;
        if (done) break;
        if (value) {
          // The producer may reuse its scratch buffer on the next pull.
          // Uint8Array.from also copies Node Buffers, whose slice() aliases.
          chunks.push(Uint8Array.from(value));
          total += value.byteLength;
        }
      }

      const body = concatBytes(chunks, total);
      resolveShared(describe(body));
      if (background) return response;
      return new Response(body.slice() as unknown as BodyInit, init);
    } catch (err) {
      // Surface the failure to Coalescer (for circuitBreaker, metrics, onSettle) via
      // WebLeaderError; waiting followers catch it and run their own handler.
      rejectShared(new WebLeaderError(err));
      throw err;
    } finally {
      stopTimer();
    }
  })();

  // The leader awaits this itself; never let it surface as an unhandled rejection
  leader.catch(() => {});

  return { shared, leader };
}

export type WebCoalesceMiddleware = ((
  req: { method: string; url: string; headers: Headers },
  next: () => Promise<Response>
) => Promise<Response>) & {
  readonly coalescer: Coalescer;
};

// Fetch normalizes only these six methods. Extension methods can have
// different handlers for different spellings.
function webMethod(method: string): string {
  const upper = method.toUpperCase();
  return /^(DELETE|GET|HEAD|OPTIONS|POST|PUT)$/.test(upper) ? upper : method;
}

/**
 * Web Standard middleware: `(req, next) => Promise<Response>`
 * (adapt for Hono, Remix, Next.js, or Workers route handlers).
 */
export function createWebMiddleware(
  coalescerOrOpts?: Coalescer | MiddlewareOptions,
  maybeOpts?: MiddlewareOptions
): WebCoalesceMiddleware {
  const { coalescer, opts } = buildCoalescer(coalescerOrOpts, maybeOpts);
  const methods = new Set((opts.methods || ["GET", "HEAD"]).map(webMethod));
  const canonicalOpts = keyOptions(opts);
  const includedInBaseKey = opts.keyGenerator
    ? undefined
    : new Set((canonicalOpts.includeHeaders ?? []).map((h) => h.toLowerCase()));
  const maxBodyBytes = sanitizeByteLimit(opts.maxBodyBytes, 1024 * 1024);
  const maxCachedBodyBytes = Math.min(maxBodyBytes, sanitizeByteLimit(opts.maxCachedBodyBytes, 256 * 1024));
  const handlerTimeoutMs = sanitizeTimeoutMs(opts.handlerTimeoutMs, 30_000);
  // The handler is a closure we cannot observe, so "auto" means "all" here
  const effectiveHeaderMode = opts.headerMode ?? (opts.keyGenerator ? "listed" : "all");
  const keyAllHeaders = effectiveHeaderMode !== "listed";
  const explicitInclude = new Set((opts.includeHeaders ?? []).map((h) => h.toLowerCase()));
  const identityNoise = opts.ignoreIdentityHeaders
    ? IDENTITY_HEADERS.filter((h) => !explicitInclude.has(h))
    : [];
  const noise = new Set([
    ...NOISE_HEADERS,
    ...(opts.ignoreHeaders ?? []).map((h) => h.toLowerCase()),
    ...identityNoise,
  ]);
  const keyedOnAll = keyAllHeaders ? noise : undefined;
  const varyIndex = new VaryIndex();

  async function handle(
    req: { method: string; url: string; headers: Headers },
    next: () => Promise<Response>,
    isRetry: boolean
  ): Promise<Response> {
    const headersRecord: Record<string, string> = Object.create(null);
    req.headers.forEach((val, key) => {
      headersRecord[key.toLowerCase()] = val;
    });
    const requestHeader = (name: string) =>
      name === ALL_HEADERS
        ? allHeadersHash(Object.entries(headersRecord), noise)
        : headersRecord[name.toLowerCase()];

    let baseKey: string;
    let identity: string;
    try {
      if (opts.keyGenerator) {
        baseKey = opts.keyGenerator(req);
      } else {
        const method = webMethod(req.method);
        baseKey = canonicalHttpKey(method, req.url, null, headersRecord, canonicalOpts);
        // The public helper uppercases all methods for compatibility.
        if (method !== method.toUpperCase()) baseKey += ` method:${method}`;
      }
      identity = identityKeyPart(opts, req, undefined, false);
      baseKey += identity;
      if (keyAllHeaders) baseKey += ` a:${headerValue(requestHeader(ALL_HEADERS))}`;
    } catch (err) {
      if (err instanceof UnkeyableRequest) return next();
      throw err;
    }

    // Key on whatever this route is already known to vary on
    const varied = varyIndex.lookup(baseKey);
    if (varied === "*") {
      return next();
    }
    const key = varied ? variantKey(baseKey, varied, requestHeader) : baseKey;

    const originalURL = req.url;
    const originalMethod = req.method;
    const unchanged = () => {
      if (req.url !== originalURL || req.method !== originalMethod) return false;
      try {
        if (opts.identity && identityKeyPart(opts, req, undefined, false) !== identity) return false;
      } catch {
        return false;
      }
      let fields = 0;
      let equal = true;
      req.headers.forEach((v, k) => {
        if (headersRecord[k.toLowerCase()] !== v) equal = false;
        fields++;
      });
      return equal && fields === Object.keys(headersRecord).length;
    };

    let capture: ReturnType<typeof captureWebLeader> | undefined;
    let shared: SharedWebResponse;

    try {
      shared = await coalescer.dedupe<SharedWebResponse>(
        key,
        async (_signal, ctx) => {
          if (!unchanged()) return { passthrough: true };
          const current = captureWebLeader(
            next,
            requestHeader,
            maxBodyBytes,
            maxCachedBodyBytes,
            handlerTimeoutMs,
            ctx.revalidating
          );
          if (!ctx.revalidating) {
            capture = current;
          }
          const result = await current.shared;
          if (!result.passthrough) {
            if (result.personal) {
              if (result.status < 400) varyIndex.learn(baseKey, "*");
            } else {
              const snap = beyondKey(result.vary, keyedOnAll, includedInBaseKey);
              if (snap !== "*" || result.status < 400) varyIndex.learn(baseKey, snap);
            }

            // First sight of this route's Vary: store the response under the
            // variant key that later requests will use.
            const learned = varyIndex.lookup(baseKey);
            if (
              !ctx.invalidated &&
              Array.isArray(learned) &&
              result.cacheable &&
              !result.personal &&
              !keyCoversVary(result.vary, varied, keyedOnAll, includedInBaseKey) &&
              keyCoversVary(result.vary, learned, keyedOnAll, includedInBaseKey)
            ) {
              coalescer.prime(variantKey(baseKey, learned, requestHeader), result, { onlyIfIdle: true, source: ctx });
            }
          }
          return result;
        },
        {
          retry: { attempts: 1 },
          shouldCache: (result) =>
            !result.passthrough &&
            result.cacheable &&
            !result.personal &&
            keyCoversVary(result.vary, varied, keyedOnAll, includedInBaseKey),
        }
      );
    } catch (err) {
      if (capture) {
        return capture.leader;
      }
      if (err instanceof WebLeaderError) {
        return next();
      }
      throw err;
    }

    // The first request always gets its own handler's response (or error)
    if (capture) {
      return capture.leader;
    }

    if (!unchanged() || shared.passthrough || shared.personal) {
      return next();
    }

    // The response varies on a request header this request differs in: go
    // round once with the variant key, now that the route's Vary is known.
    if (!varyMatches(shared.vary, requestHeader)) {
      return isRetry ? next() : handle(req, next, true);
    }

    const headers = new Headers();
    for (const [name, value] of shared.headers) {
      if (!NOT_REPLAYED.has(name.toLowerCase())) headers.append(name, value);
    }
    return new Response(shared.body ? (shared.body.slice() as unknown as BodyInit) : null, {
      status: shared.status,
      statusText: shared.statusText,
      headers,
    });
  }

  const middleware = async function webMiddleware(
    req: { method: string; url: string; headers: Headers },
    next: () => Promise<Response>
  ): Promise<Response> {
    if (!methods.has(webMethod(req.method))) {
      return next();
    }
    // A request body is a stream that cannot be read here without taking it
    // away from the handler, so it cannot be keyed: answer such requests alone.
    const body = (req as { body?: unknown }).body;
    if (body !== undefined && body !== null) {
      return next();
    }
    return handle(req, next, false);
  } as WebCoalesceMiddleware;

  Object.defineProperty(middleware, "coalescer", {
    value: coalescer,
    enumerable: true,
    writable: false,
    configurable: false,
  });

  return middleware;
}
