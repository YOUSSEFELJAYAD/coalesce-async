import { describe, it, expect, vi } from "vitest";
import { coalescedGraphQL, graphqlKey } from "../src/index.js";

function delay(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

describe("GraphQL Wrapper", () => {
  it("graphqlKey normalizes whitespace and serializes variables", () => {
    const q1 = `
      query GetUser($id: ID!) {
        user(id: $id) {
          name
        }
      }
    `;
    const q2 = "query GetUser($id: ID!) { user(id: $id) { name } }";

    const key1 = graphqlKey(q1, { id: "10" }, "GetUser");
    const key2 = graphqlKey(q2, { id: "10" }, "GetUser");

    expect(key1).toBe(key2);
  });

  it("coalesces concurrent identical GraphQL queries", async () => {
    let queryHits = 0;

    const rawClient = {
      async query(req: { query: string; variables?: Record<string, unknown> }) {
        queryHits++;
        await delay(30);
        return { data: { user: { id: req.variables?.id, name: "GraphQL User" } } };
      },
    };

    const client = coalescedGraphQL(rawClient);

    const [q1, q2] = await Promise.all([
      client.query({ query: "{ user { id } }", variables: { id: "42" } }),
      client.query({ query: "{ user { id } }", variables: { id: "42" } }),
    ]);

    expect(queryHits).toBe(1);
    expect(q1).toEqual(q2);
  });
});
