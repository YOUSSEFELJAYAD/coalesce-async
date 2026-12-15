import { describe, it, expect, vi } from "vitest";
import { httpKey, grpcKey, compositeKey, simpleHash, stableStringify, strongHash } from "../src/key.js";

describe("key utilities", () => {
  describe("httpKey", () => {
    it("produces METHOD:url for GET", () => {
      expect(httpKey("GET", "https://api.com/users")).toBe(
        "GET:https://api.com/users"
      );
    });

    it("ignores body for GET and HEAD", () => {
      expect(httpKey("GET", "/x", '{"a":1}')).toBe("GET:/x");
      expect(httpKey("HEAD", "/x", '{"a":1}')).toBe("HEAD:/x");
    });

    it("includes body hash for POST", () => {
      const key = httpKey("POST", "/x", '{"a":1}');
      expect(key).toMatch(/^POST:\/x:/);
      // Same body → same key
      expect(httpKey("POST", "/x", '{"a":1}')).toBe(key);
      // Different body → different key
      expect(httpKey("POST", "/x", '{"a":2}')).not.toBe(key);
    });
  });

  describe("grpcKey", () => {
    it("produces grpc:service/method for no payload", () => {
      expect(grpcKey("UserService", "GetUser")).toBe(
        "grpc:UserService/GetUser"
      );
    });

    it("includes payload hash when present", () => {
      const key = grpcKey("UserService", "GetUser", { id: 42 });
      expect(key).toMatch(/^grpc:UserService\/GetUser:/);
      // Same payload → same key
      expect(grpcKey("UserService", "GetUser", { id: 42 })).toBe(key);
    });
  });

  describe("compositeKey", () => {
    it("keeps value keys available without Web Crypto and fails closed on local identities", async () => {
      vi.resetModules();
      const { compositeKey: key } = await import("../src/key.js");
      vi.stubGlobal("crypto", undefined);
      try {
        expect(key("row", { id: 7 })).toBe(compositeKey("row", { id: 7 }));
        expect(() => key(Symbol("local"))).toThrow(/explicit value parts/);
      } finally {
        vi.unstubAllGlobals();
      }
    });

    it("compares own scope fields even when a common JSON formatter omits them", () => {
      const toJSON = () => ({ row: 7 });
      const a = { tenant: "north", row: 7, toJSON };
      const b = { ...a, tenant: "south" };
      expect(stableStringify(a)).toBe(stableStringify(b));
      expect(compositeKey(a)).not.toBe(compositeKey(b));
      expect(compositeKey(a)).toBe(compositeKey({ ...a }));
      const hidden = (scope: string) => Object.defineProperty({ row: 7 }, "scope", { value: scope });
      expect(compositeKey(hidden("a"))).not.toBe(compositeKey(hidden("b")));
    });

    it("preserves ordinary record hashes and tracks visible changes to an opaque instance", () => {
      expect(compositeKey("row", { id: 7, tenant: "north" }))
        .toBe(strongHash(stableStringify(["row", { tenant: "north", id: 7 }])));
      class Scope {
        #id = 1;
        role = "member";
        id() { return this.#id; }
      }
      const scope = new Scope();
      const key = compositeKey(scope);
      expect(compositeKey(scope)).toBe(key);
      expect(compositeKey(new Scope())).not.toBe(key);
      scope.role = "visitor";
      expect(compositeKey(scope)).not.toBe(key);
    });

    it("produces deterministic keys from multiple parts", () => {
      const a = compositeKey("db", "users", { filter: "active" });
      const b = compositeKey("db", "users", { filter: "active" });
      expect(a).toBe(b);
    });

    it("produces different keys for different inputs", () => {
      const a = compositeKey("db", "users");
      const b = compositeKey("db", "orders");
      expect(a).not.toBe(b);
    });
  });

  describe("simpleHash", () => {
    it("returns consistent hex strings", () => {
      expect(simpleHash("hello")).toBe(simpleHash("hello"));
      expect(simpleHash("hello")).not.toBe(simpleHash("world"));
    });
  });
});
