import { describe, it, expect, vi } from "vitest";
import { Coalescer, createExpressMiddleware, createWebMiddleware } from "../src/index.js";

function delay(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

describe("Web Framework Middlewares", () => {
  it("createExpressMiddleware deduplicates concurrent GET requests across callers", async () => {
    const coal = new Coalescer();
    const middleware = createExpressMiddleware(coal);

    let handlerExecutions = 0;
    const fakeHandler = (req: any, res: any) => {
      handlerExecutions++;
      setTimeout(() => {
        res.json({ message: "Hello from controller", rand: Math.random() });
      }, 30);
    };

    // Simulate 3 concurrent Express requests
    function simulateRequest(url: string) {
      return new Promise<any>((resolve) => {
        const req = { method: "GET", url, headers: {} };
        const res: any = {
          statusCode: 200,
          status(code: number) {
            this.statusCode = code;
            return this;
          },
          setHeader() {},
          json(data: any) {
            resolve(data);
          },
          send(data: any) {
            resolve(data);
          },
        };

        middleware(req, res, () => {
          fakeHandler(req, res);
        });
      });
    }

    const [r1, r2, r3] = await Promise.all([
      simulateRequest("/api/v1/stats?b=2&a=1"),
      simulateRequest("/api/v1/stats?a=1&b=2"), // Reordered params -> canonical match
      simulateRequest("/api/v1/stats?a=1&b=2"),
    ]);

    expect(handlerExecutions).toBe(1); // Executed controller only once!
    expect(r1).toEqual(r2);
    expect(r2).toEqual(r3);
  });

  it("createWebMiddleware works with Web Standard Response objects", async () => {
    const coal = new Coalescer();
    const middleware = createWebMiddleware(coal);

    let upstreamCalls = 0;
    async function handler() {
      upstreamCalls++;
      await delay(25);
      return new Response(JSON.stringify({ hello: "world" }), {
        headers: { "Content-Type": "application/json" },
      });
    }

    const req1 = { method: "GET", url: "https://api.test/items", headers: new Headers() };
    const req2 = { method: "GET", url: "https://api.test/items", headers: new Headers() };

    const [res1, res2] = await Promise.all([
      middleware(req1, handler),
      middleware(req2, handler),
    ]);

    expect(upstreamCalls).toBe(1);
    expect(await res1.json()).toEqual({ hello: "world" });
    expect(await res2.json()).toEqual({ hello: "world" });
  });
});
