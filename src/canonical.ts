/**
 * Canonical URL query normalizer and HTTP request key generator.
 *
 * Normalizes query string parameter ordering and strips cache-busting
 * parameters, WITHOUT changing which resource the path refers to.
 */

import { strongHash, stableStringify } from "./key.js";

export interface CanonicalHttpKeyOptions {
  /** Headers to include in key (all others ignored). If omitted, headers are ignored. */
  includeHeaders?: string[];
  /**
   * Query parameters to strip before keying. Replaces the default list
   * (`_t`, `_`, `nocache`); pass `[]` to strip nothing.
   */
  stripQueryParams?: string[];
}

/**
 * Parameters that only ever exist to defeat caches. Names that commonly carry
 * meaning (`timestamp`, `cb`, ...) are deliberately NOT stripped by default:
 * removing them would make different requests share one response.
 */
export const DEFAULT_STRIP_QUERY = new Set(["_t", "_", "nocache"]);

/**
 * Request headers that identify the caller. Responses must never be shared
 * between requests whose values for these headers differ.
 */
export const IDENTITY_HEADERS: readonly string[] = [
  "authorization",
  "cookie",
  "proxy-authorization",
  "x-api-key",
];

/**
 * Request headers that change WHICH response is sent for the same URL:
 * a `Range` request gets a 206 with part of the body, a conditional request
 * may get an empty 304. Such a response must never be handed to a request
 * that did not ask for it, so these are always part of HTTP keys.
 */
export const VARIANT_HEADERS: readonly string[] = [
  "range",
  "if-range",
  "if-none-match",
  "if-modified-since",
  "if-match",
  "if-unmodified-since",
];

/**
 * Request headers a server commonly uses to decide which site / tenant /
 * scheme a request is for, or to build absolute links in the response.
 * A server-side key that left them out would let a request for one host
 * receive (or poison the cache with) a response built for another.
 */
export const ROUTING_HEADERS: readonly string[] = [
  "host",
  ":authority",
  "forwarded",
  "x-forwarded-host",
  "x-forwarded-proto",
  "x-forwarded-port",
  "x-forwarded-prefix",
  "x-original-url",
  "x-rewrite-url",
];

function decodeParamName(raw: string): string {
  try {
    return decodeURIComponent(raw.replace(/\+/g, " "));
  } catch {
    return raw;
  }
}

/**
 * Normalizes a URL for keying: sorts query parameters by name and strips
 * cache-busting parameters.
 *
 * Absolute HTTP(S) URLs use lowercase scheme and host and default to a
 * slash for an empty path. Empty query pairs are removed, whitespace is
 * percent-encoded and fragments are preserved. Paths keep their case,
 * slashes and dot segments. Equal and bracket-related query names retain
 * their relative order and the original encoding of each pair.
 */
export function normalizeUrlQuery(rawUrl: string, stripParams?: string[]): string {
  const stripSet = stripParams ? new Set(stripParams) : DEFAULT_STRIP_QUERY;

  // A `#...` part is kept as it is. Browsers never send one, but a server
  // does receive it from other clients and may reflect it, so two request
  // targets that differ there must not share a key.
  let rest = rawUrl;
  let fragment = "";
  const hashIdx = rest.indexOf("#");
  if (hashIdx !== -1) {
    fragment = rest.slice(hashIdx);
    rest = rest.slice(0, hashIdx);
  }

  // Absolute URL: scheme and authority are case-insensitive, the rest is not
  // Exclude `\` from authority so `http://example.com\Admin` keeps its path case-sensitive.
  let origin = "";
  const absolute = /^(https?:\/\/)([^/?\\]*)(.*)$/is.exec(rest);
  if (absolute) {
    // Credentials in the authority (`user:pass@`) are case-sensitive; the host is not
    const at = absolute[2].lastIndexOf("@");
    origin =
      absolute[1].toLowerCase() + absolute[2].slice(0, at + 1) + absolute[2].slice(at + 1).toLowerCase();
    rest = absolute[3];
  }

  const queryIdx = rest.indexOf("?");
  let pathname = queryIdx === -1 ? rest : rest.slice(0, queryIdx);
  const rawQuery = queryIdx === -1 ? "" : rest.slice(queryIdx + 1);
  if (absolute && pathname === "") pathname = "/";

  // Sort by decoded parameter name only (stable: repeated names keep their order)
  const params = rawQuery
    .split("&")
    .filter((pair) => pair !== "")
    .map((pair) => {
      const eq = pair.indexOf("=");
      const name = decodeParamName(eq === -1 ? pair : pair.slice(0, eq));
      // `a`, `a[]` and `a[b]` all feed the same parsed value in bracket-aware
      // parsers (qs), where their relative order is significant: sort them as
      // one group and never reorder inside it.
      // (`[a]` and `[a][b]` are spellings of `a` and `a[b]` there.)
      const leading = /^\[([^\]]*)\]/.exec(name);
      const bracket = name.indexOf("[");
      const group = leading ? leading[1] : bracket > 0 ? name.slice(0, bracket) : name;
      return { raw: pair, name, group };
    })
    .filter((p) => !stripSet.has(p.name))
    .sort((a, b) => (a.group < b.group ? -1 : a.group > b.group ? 1 : 0));

  const queryPart = params.length > 0 ? `?${params.map((p) => p.raw).join("&")}` : "";

  // Whitespace cannot occur in a real request target; encoding it keeps the
  // result free of the space that separates key parts.
  return encodeWhitespace(`${origin}${pathname}${queryPart}${fragment}`);
}

function encodeWhitespace(s: string): string {
  return s.replace(/\s/g, (c) => encodeURIComponent(c));
}

/**
 * Hash of the selected request headers, or "" when none of them is present.
 * Values are hashed so credentials never appear inside keys (which end up in
 * logs, metrics callbacks and trace attributes).
 */
export function headerKeyPart(
  headers: Record<string, string | string[] | undefined> | undefined,
  names: readonly string[]
): string {
  if (!headers || names.length === 0) return "";

  const wanted = Array.from(new Set(names.map((n) => n.toLowerCase()))).sort();
  const lowered = new Map<string, string | string[]>();
  for (const [k, v] of Object.entries(headers)) {
    if (v === undefined) continue;
    const lower = k.toLowerCase();
    const existing = lowered.get(lower);
    if (existing === undefined) {
      lowered.set(lower, v);
    } else {
      const prev = Array.isArray(existing) ? existing : [existing];
      const next = Array.isArray(v) ? v : [v];
      lowered.set(lower, [...prev, ...next]);
    }
  }

  const pairs: Array<[string, string | string[]]> = [];
  for (const name of wanted) {
    const val = lowered.get(name);
    if (val !== undefined) pairs.push([name, val]);
  }

  return pairs.length > 0 ? strongHash(stableStringify(pairs)) : "";
}

/**
 * Generates a canonical deduplication key for an HTTP request.
 *
 * Ensures:
 * - `GET /items?b=2&a=1` and `GET /items?a=1&b=2` produce the exact same key.
 * - Headers are allowlisted via `opts.includeHeaders` (omitting `includeHeaders`
 *   ignores ALL headers, including `Authorization` and `Cookie`; pass
 *   `IDENTITY_HEADERS`, `ROUTING_HEADERS`, and `VARIANT_HEADERS` when keying
 *   caller requests).
 * - Non-GET/HEAD bodies are hashed, including the empty string.
 *
 * Shape: `METHOD:url[ h:<hash>][ b:<hash>]`. Parts after the URL are separated
 * by a space, which the normalized URL can never contain, so no URL text can
 * imitate another request's header or body part.
 */
export function canonicalHttpKey(
  method: string,
  url: string,
  body?: string | null,
  headers?: Record<string, string | string[] | undefined>,
  opts?: CanonicalHttpKeyOptions
): string {
  const m = method.toUpperCase();
  const normalizedUrl = normalizeUrlQuery(url, opts?.stripQueryParams);

  const parts: string[] = [`${m}:${normalizedUrl}`];

  // Include only whitelisted headers
  const headerPart = headerKeyPart(headers, opts?.includeHeaders ?? []);
  if (headerPart) {
    parts.push(`h:${headerPart}`);
  }

  // Hash body if present and not a GET/HEAD
  if (body !== undefined && body !== null && m !== "GET" && m !== "HEAD") {
    parts.push(`b:${strongHash(body)}`);
  }

  return parts.join(" ");
}
