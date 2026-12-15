import { describe, it, expect } from "vitest";
import { canonicalHttpKey, normalizeUrlQuery } from "../src/index.js";

describe("Canonical Query Normalizer & Header Sanitizer", () => {
  it("normalizes query parameters regardless of order", () => {
    const u1 = "/api/search?order=desc&page=2&q=laptop";
    const u2 = "/api/search?q=laptop&order=desc&page=2";
    const u3 = "/api/search?page=2&q=laptop&order=desc";

    expect(normalizeUrlQuery(u1)).toBe(normalizeUrlQuery(u2));
    expect(normalizeUrlQuery(u2)).toBe(normalizeUrlQuery(u3));
  });

  it("strips cache-busting and noise parameters", () => {
    const clean = "/api/data?id=10";
    const noisy = "/api/data?id=10&_t=17955210&nocache=1&_=5";

    expect(normalizeUrlQuery(noisy)).toBe(clean);

    // Parameters that usually carry meaning are only stripped on request
    const meaningful = "/api/data?id=10&timestamp=99999&cb=123";
    expect(normalizeUrlQuery(meaningful)).toBe("/api/data?cb=123&id=10&timestamp=99999");
    expect(normalizeUrlQuery(meaningful, ["timestamp", "cb"])).toBe(clean);
  });

  it("canonicalHttpKey produces identical key for reordered queries", () => {
    const keyA = canonicalHttpKey("GET", "/items?limit=10&offset=20");
    const keyB = canonicalHttpKey("GET", "/items?offset=20&limit=10");

    expect(keyA).toBe(keyB);
  });

  it("whitelists specific headers while ignoring dynamic trace headers", () => {
    const headers1 = {
      "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
      "x-request-id": "req-1",
      "accept-language": "en-US",
    };

    const headers2 = {
      "traceparent": "00-different-trace-id-999999999999999-01",
      "x-request-id": "req-2",
      "accept-language": "en-US",
    };

    const key1 = canonicalHttpKey("GET", "/profile", null, headers1, {
      includeHeaders: ["accept-language"],
    });

    const key2 = canonicalHttpKey("GET", "/profile", null, headers2, {
      includeHeaders: ["accept-language"],
    });

    expect(key1).toBe(key2);
  });
});
