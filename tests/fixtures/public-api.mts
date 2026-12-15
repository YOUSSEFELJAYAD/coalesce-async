// Copied outside the checkout. All imports must resolve through the packed entry point.
import * as api from "coalesce-async";

const functions = [
  api.Batcher, api.CircuitBreaker, api.CircuitBreakerOpenError, api.Coalescer,
  api.LruCache, api.MetricsCollector, api.RedisDistributedCoalescer, api.StreamFlight,
  api.TracedCoalescer, api.canonicalHttpKey, api.coalescedFetch, api.coalescedGraphQL,
  api.coalescedGrpc, api.compositeKey, api.createExpressMiddleware, api.createWebMiddleware,
  api.dedupeGrpcCall, api.executeWithRetry, api.graphqlKey, api.grpcKey, api.httpKey,
  api.identityOf, api.normalizeUrlQuery, api.simpleHash, api.stableStringify, api.strongHash,
];
if (functions.some(value => typeof value !== "function")) throw Error("Missing public function");
const headers = [...api.IDENTITY_HEADERS, ...api.ROUTING_HEADERS, ...api.VARIANT_HEADERS];

const overflow: api.OverflowStrategy = "queue";
const retry: api.RetryOptions = { attempts: 2, retryIf: () => false };
const circuitBreaker: api.CircuitBreakerOptions = { failureThreshold: 3 };
const state: api.CircuitState = new api.CircuitBreaker(circuitBreaker).getState();
if (state !== "CLOSED") throw Error("Unexpected initial circuit state");
const config: api.CoalescerOptions = { maxInflight: 2, overflow, retry, circuitBreaker };
const coalescer = new api.Coalescer(config);
const options: api.DedupeOptions<string> = { shouldCache: value => value.length > 0 };
const call = (_signal: AbortSignal, ctx: api.CoalescerContext) => ctx.dedupe("nested", () => "ok");
const value: string = await coalescer.dedupe("outer", call, options);
const metrics: api.CoalescerMetrics = coalescer.getMetrics();
if (value !== "ok" || metrics.originExecutions !== 2) throw Error("Unexpected nested result");

const stream: api.StreamMultiplexerOptions = { replayBuffer: 2, maxPendingChunks: 1 };
const chunks: AsyncIterable<string> = coalescer.dedupeStream("letters", async function* () { yield "a"; }, stream);
for await (const chunk of chunks) if (chunk !== "a") throw Error("Unexpected stream chunk");
const batch: api.BatcherOptions<number, string> = { batchFn: async ids => ids.map(String) };
const results: string[] = await coalescer.createBatcher(batch).loadMany([2, 1, 2]);
if (results.join() !== "2,1,2") throw Error("Unexpected batch order");

const keying: api.CanonicalHttpKeyOptions = { includeHeaders: headers };
const middleware: api.MiddlewareOptions = { ...keying, headerMode: "listed" };
const express: api.ExpressCoalesceMiddleware = api.createExpressMiddleware(coalescer, middleware);
const web: api.WebCoalesceMiddleware = api.createWebMiddleware(coalescer, middleware);
if (express.coalescer !== coalescer || web.coalescer !== coalescer) throw Error("Lost supplied coalescer");
const fetchOptions: api.FetchWrapperOptions = { includeHeaders: ["x-tenant"] };
const readHttp = api.coalescedFetch(fetchOptions, async () => new Response("ok"));
if (await (await readHttp("https://example.test/")).text() !== "ok") throw Error("Fetch adapter failed");
const keyed = api.coalescedFetch({
  keyFn(input) {
    return typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
  },
}, async () => new Response("keyed"));
const compatible: typeof globalThis.fetch = keyed;
const url = new URL("https://example.test/keyed");
for (const input of [url.href, url, new Request(url)]) {
  const response: Response = await compatible(input, { method: "GET" });
  if (await response.text() !== "keyed") throw Error("Fetch input failed");
}

const grpcOptions: api.GrpcWrapperOptions = { methods: ["get"] };
const client = api.coalescedGrpc("demo", { get: async (id: number) => id }, grpcOptions);
if (await client.get(12) !== 12) throw Error("Unexpected unary result");
let runs = 0;
const read = (tenant: string): Promise<string> => {
  const opts: api.DedupeGrpcCallOptions<string> = { ...options, metadata: { tenant } };
  return api.dedupeGrpcCall(coalescer, "demo", "read", {}, async () => {
    runs++;
    return tenant;
  }, opts);
};
const values = await Promise.all([read("a"), read("a"), read("b")]);
if (values.join() !== "a,a,b" || runs !== 2) throw Error("Unexpected sharing");

const document: api.GraphQLDocumentNodeLike = {
  kind: "Document", definitions: [{ kind: "OperationDefinition", operation: "query" }],
};
const request: api.GraphQLRequest = { query: document };
const gqlOptions: api.GraphQLWrapperOptions = { ttl: 100 };
const gql: api.GraphQLClientLike = { query: async req => req.query };
if (await api.coalescedGraphQL(gql, gqlOptions).query(request) !== document) throw Error("GraphQL adapter failed");

// Compile-time integration contracts. No external services in the consumer test.
export function compose(
  redis: api.RedisCommandClient, subscriberRedis: api.RedisSubscriberClient, combined: api.RedisClientLike,
  asyncContext: api.AsyncContextLike, span: api.SpanLike,
) {
  const distributed: api.RedisDistributedCoalescerOptions = { redis, subscriberRedis, asyncContext };
  const tracer: api.TracerLike = { startSpan: () => span };
  const tracing: api.TracingOptions = { tracer, spanNamePrefix: "test" };
  return [
    new api.RedisDistributedCoalescer(distributed),
    new api.RedisDistributedCoalescer({ redis: combined }),
    new api.TracedCoalescer(coalescer, tracing),
  ];
}
