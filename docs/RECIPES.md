# Recipes & Examples

Real-world usage patterns for `coalesce-async`.

---

## Table of Contents

- [Database Query Dedup](#database-query-dedup)
- [Redis Look-Aside Cache](#redis-look-aside-cache)
- [React / Next.js Data Fetching](#react--nextjs-data-fetching)
- [Express Middleware](#express-middleware)
- [API Gateway / BFF](#api-gateway--bff)
- [gRPC Microservice Client](#grpc-microservice-client)
- [Rate-Limit-Friendly Calls](#rate-limit-friendly-calls)
- [WebSocket Reconnection Guard](#websocket-reconnection-guard)
- [File / Asset Loading](#file--asset-loading)
- [Custom Key Strategies](#custom-key-strategies)

---

## Database Query Dedup

The application supplies the SQL and the database driver binds the values.
Keep the statement fixed and pass the values separately. The example assumes
that an ID is globally unique and every caller is allowed the same result.
For tenant-scoped data, include the tenant in both the bound lookup and the
coalescing key, for example `compositeKey("user", tenant, id)`. Include any
other permissions that change which data a caller may read.

The library provides no SQL parser, escaping, parameter binding or access
checks. The [SQLite regressions](../tests/sql-recipes.test.ts) exercise
caller-owned prepared statements, batched reads and write barriers.

When batching, include every result-changing field in the batch key too.
For example, use `keySerializer: item => compositeKey("user", item.tenant, item.id)`
and bind both values in the database lookup. The default batch comparison
retains own fields even when `toJSON()` redacts them. A custom serializer
that drops tenant information can group unrelated lookups before SQL runs.

```ts
import { Coalescer } from "coalesce-async";
import { db } from "./database";

const coal = new Coalescer({
  ttl: 2000, // cache for 2s to absorb read spikes
  onCoalesce: (key, n) =>
    console.log(`DB query deduped: ${key} (${n} waiters)`),
});

export async function getUserById(id: number) {
  return coal.dedupe(`db:user:${id}`, async () => {
    return db.query("SELECT * FROM users WHERE id = $1", [id]);
  });
}

// 50 concurrent requests for user 42 → 1 database query
```

**Cache scope after writes.** A local `mutate` barrier clears the matching
entry on one instance. With `RedisDistributedCoalescer`, a peer's TTL or SWR
entry can still answer. With `resultReuseMs` enabled, Redis can also supply
the previous result after a local eviction.

For reads that must reflect a committed update, advance a shared revision
with the write and have all readers obtain the current committed revision
before choosing a key. Include the authorized tenant and scope as well.

```ts
import { compositeKey } from "coalesce-async";

const revision = await readCommittedRevision(tenant, id);
const key = compositeKey("products", tenant, scope, id, revision);
const product = await distributed.dedupe(key, signal =>
  loadAuthorizedProduct(tenant, scope, id, signal));
```

The application provides the revision lookup and the scoped loader. Readers
using a stale revision can still receive the old value.
Apply the same revision to any separate look-aside cache or invalidate it
after commit. A new revision lets earlier work finish under its original key.

---

## Redis Look-Aside Cache

Prevent multiple cache-miss fetches from hitting the origin simultaneously:

```ts
import { Coalescer } from "coalesce-async";
import { redis } from "./redis";
import { db } from "./database";

const coal = new Coalescer();

export async function getProduct(id: string) {
  // First: check Redis (not deduped — Redis is fast)
  const cached = await redis.get(`product:${id}`);
  if (cached) return JSON.parse(cached);

  // Second: dedupe the database fallback
  const product = await coal.dedupe(`product-miss:${id}`, async () => {
    const data = await db.query("SELECT * FROM products WHERE id = $1", [id]);
    // Populate Redis for next time
    await redis.set(`product:${id}`, JSON.stringify(data), "EX", 300);
    return data;
  });

  return product;
}
```

---

## React / Next.js Data Fetching

Deduplicate data fetching in React components that may render concurrently:

```ts
// lib/api.ts
import { coalescedFetch } from "coalesce-async";

// Single shared instance across the app
export const api = coalescedFetch({ ttl: 1000 });

// components/UserProfile.tsx
export async function UserProfile({ userId }: { userId: string }) {
  // Even if multiple components request the same user simultaneously,
  // only one fetch fires
  const res = await api(`/api/users/${userId}`);
  const user = await res.json();

  return <div>{user.name}</div>;
}
```

**Next.js Server Component:**

```ts
// app/user/[id]/page.tsx
import { api } from "@/lib/api";

export default async function UserPage({ params }: { params: { id: string } }) {
  // Parallel data fetching — user endpoint is called only once even if
  // multiple components on the page need it
  const [userRes, postsRes] = await Promise.all([
    api(`/api/users/${params.id}`),
    api(`/api/users/${params.id}/posts`),
  ]);

  const user = await userRes.json();
  const posts = await postsRes.json();

  return (
    <>
      <UserHeader user={user} />
      <PostList posts={posts} />
    </>
  );
}
```

---

## Express Middleware

Create a middleware that deduplicates upstream API calls:

```ts
import express from "express";
import { Coalescer } from "coalesce-async";

const app = express();
const coal = new Coalescer({
  ttl: 5000,
  onCoalesce: (key, n) => console.log(`Deduped ${key}, ${n} waiters`),
});

// Middleware: dedupe upstream API calls
app.get("/api/users/:id", async (req, res) => {
  try {
    const user = await coal.dedupe(
      `upstream:user:${req.params.id}`,
      (signal) =>
        fetch(`https://upstream-api.com/users/${req.params.id}`, { signal })
          .then((r) => r.json())
    );
    res.json(user);
  } catch (err) {
    res.status(500).json({ error: "Failed to fetch user" });
  }
});

// 100 concurrent requests for /api/users/42
// → 1 upstream call, 100 responses
```

---

## API Gateway / BFF

Backend-for-frontend that aggregates multiple services:

```ts
import { Coalescer, coalescedGrpc } from "coalesce-async";

// Deduplicate HTTP calls to the REST service
const coal = new Coalescer({ ttl: 2000 });

// Deduplicate gRPC calls to the user service
const userClient = coalescedGrpc("myapp.UserService", rawUserClient, {
  ttl: 2000,
});

// Deduplicate gRPC calls to the order service
const orderClient = coalescedGrpc("myapp.OrderService", rawOrderClient);

export async function getUserDashboard(userId: string) {
  // All these may be requested by multiple BFF consumers simultaneously
  const [user, orders, prefs] = await Promise.all([
    userClient.getUser({ id: userId }),
    orderClient.listOrders({ userId }),
    coal.dedupe(`prefs:${userId}`, () =>
      fetch(`https://prefs-api.com/users/${userId}`).then((r) => r.json())
    ),
  ]);

  return { user, orders, prefs };
}
```

---

## gRPC Microservice Client

Deduplicate calls to a downstream gRPC service with TTL and observability:

```ts
import { promisify } from "node:util";
import { coalescedGrpc } from "coalesce-async";
import { ProductServiceClient } from "./generated/product_grpc_pb";
import { credentials } from "@grpc/grpc-js";

const grpcClient = new ProductServiceClient(
  "product-service:50051",
  credentials.createInsecure()
);

// The wrapper shares PROMISES between callers. Generated @grpc/grpc-js
// clients are callback-style, so give it promise-returning methods
// (promise-first clients such as nice-grpc or connectrpc need no adapter).
const rawClient = {
  getProduct: promisify(grpcClient.getProduct.bind(grpcClient)),
  listProducts: promisify(grpcClient.listProducts.bind(grpcClient)),
};

const productService = coalescedGrpc("shop.ProductService", rawClient, {
  methods: ["getProduct", "listProducts"], // reads only: writes must never be shared
  ttl: 5000,     // Product data is relatively stable
  maxInflight: 200,

  onCoalesce(key, waiters) {
    metrics.increment("grpc.coalesced", { service: "ProductService", waiters });
  },

  onSettle(key, durationMs, error) {
    metrics.histogram("grpc.duration", durationMs, {
      service: "ProductService",
      status: error ? "error" : "ok",
    });
  },
});

// Use it exactly like the promisified client:
const product = await productService.getProduct({ id: "SKU-123" });
```

**Forward cancellation explicitly.** The promise adapter above shares
results. Plain `promisify` does not forward cancellation. An incoming grpc-js
server call emits `cancelled` when its client leaves or its deadline expires.
Use a separate controller for each incoming call, including Redis followers.

```ts
const caller = new AbortController();
const cancel = () => caller.abort();
call.once("cancelled", cancel);
try {
  if (call.cancelled) cancel();
  return await distributed.dedupe(scopedKey,
    groupSignal => readProduct(request, groupSignal),
    { signal: caller.signal });
} finally {
  call.removeListener("cancelled", cancel);
}
```

Here `scopedKey` includes the authorized caller scope and request identity.
Only the group signal should cancel the shared operation. For an outgoing
grpc-js call, keep its handle and invoke `cancel()` on group abort, removing
the listener on settlement. See the [runnable incoming-call example](../examples/03-grpc-client.ts)
and [outgoing RPC adapter](../tests/integration/protocol-clients.mjs).
Leaving a Redis wait does not guarantee cancellation of a running SQL query.

---

## Rate-Limit-Friendly Calls

Avoid hitting rate limits on third-party APIs:

```ts
import { Coalescer } from "coalesce-async";

const coal = new Coalescer({
  ttl: 60_000, // Cache responses for 1 minute
  maxInflight: 10, // At most 10 different repos being fetched at once
  overflow: "queue", // ...the rest wait their turn (the default, "reject", fails them)
  maxQueueSize: 500,
});

export async function getGitHubRepo(owner: string, repo: string) {
  return coal.dedupe(`github:${owner}/${repo}`, async (signal) => {
    const res = await fetch(
      `https://api.github.com/repos/${owner}/${repo}`,
      {
        headers: { Authorization: `token ${GITHUB_TOKEN}` },
        signal,
      }
    );
    if (!res.ok) throw new Error(`GitHub API: ${res.status}`);
    return res.json();
  });
}
```

---

## WebSocket Reconnection Guard

Ensure only one reconnection attempt runs at a time:

```ts
import { Coalescer } from "coalesce-async";

const coal = new Coalescer();

async function ensureConnected(ws: WebSocketManager) {
  if (ws.isConnected) return;

  return coal.dedupe("ws:reconnect", async () => {
    console.log("Reconnecting WebSocket...");
    await ws.connect();
    console.log("WebSocket reconnected");
  });
}

// Multiple parts of the app can call this simultaneously
// Only one reconnection attempt runs
await Promise.all([
  ensureConnected(ws),
  ensureConnected(ws),
  ensureConnected(ws),
]);
```

---

## File / Asset Loading

Deduplicate concurrent file reads or asset downloads:

```ts
import { Coalescer } from "coalesce-async";
import { readFile } from "fs/promises";

const coal = new Coalescer({ ttl: 30_000 }); // cache file contents for 30s

export async function loadConfig(path: string) {
  return coal.dedupe(`file:${path}`, async () => {
    const content = await readFile(path, "utf-8");
    return JSON.parse(content);
  });
}

// Asset downloads (e.g., in a build tool)
export async function downloadAsset(url: string) {
  return coal.dedupe(`asset:${url}`, async (signal) => {
    const res = await fetch(url, { signal });
    return res.arrayBuffer();
  });
}
```

---

## Custom Key Strategies

### Which headers are in the key

`coalescedFetch()` already keys on every request header it sends, so callers
with different `Authorization`, `Accept-Language` or `X-Tenant-Id` never share a
response. Only pure tracing headers (`traceparent`, `x-request-id`, ...) are
left out. The two options adjust that:

```ts
import { coalescedFetch } from "coalesce-async";

const fetch = coalescedFetch({
  // a header that never changes the response: stop it splitting the key
  ignoreHeaders: ["x-client-build"],
  // a tracing-style header that DOES change the response here: put it back
  includeHeaders: ["x-request-id"],
});
```

The Express middleware works differently (it tracks which headers your handler
reads); see "Safety defaults" in the README.

### Writing your own `keyFn`

With a `keyFn`, separating callers is entirely your job: nothing is added to
the key for you. Build it from the request as it will really be sent, and
include the method, the full URL and whatever identifies the caller. Hash
secrets with `strongHash` (SHA-256), never with the deprecated 32-bit
`simpleHash`:

```ts
import { coalescedFetch, strongHash } from "coalesce-async";

const fetch = coalescedFetch({
  keyFn(input, init) {
    // new Request() understands every input form (string, URL, Request) and
    // applies `init` the way fetch() does
    const req = new Request(input, init);
    const auth = req.headers.get("authorization") ?? "";
    return `${req.method}:${req.url} auth:${strongHash(auth)}`;
  },
});
```

### Tenant-scoped keys

```ts
const coal = new Coalescer();

function tenantKey(tenantId: string, resource: string, id: string) {
  return `${tenantId}:${resource}:${id}`;
}

await coal.dedupe(
  tenantKey("acme-corp", "user", "42"),
  () => fetchUser("acme-corp", "42")
);
```

### Ignore query params for cache key

Only do this when the query string really does not change the response. Keep
the method and the caller in the key:

```ts
import { coalescedFetch, strongHash } from "coalesce-async";

const fetch = coalescedFetch({
  keyFn(input, init) {
    const req = new Request(input, init);
    const url = new URL(req.url);
    const auth = req.headers.get("authorization") ?? "";
    // method + origin + path (query string dropped) + caller
    return `${req.method}:${url.origin}${url.pathname} auth:${strongHash(auth)}`;
  },
});
```
