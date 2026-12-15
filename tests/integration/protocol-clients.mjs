// Run separately with the locally available client SDKs. See docs/TEST-COVERAGE.md.
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { test } from "node:test";
import { promisify } from "node:util";
import {
  Coalescer, TracedCoalescer, coalescedGrpc, dedupeGrpcCall, coalescedGraphQL, graphqlKey,
} from "../../dist/index.js";

const require = createRequire(import.meta.url);

async function grpcFixture(t, handlers) {
  const grpc = require("@grpc/grpc-js");
  const encode = value => Buffer.from(JSON.stringify(value));
  const decode = bytes => JSON.parse(bytes.toString());
  const service = {};
  for (const method of Object.keys(handlers)) {
    service[method] = {
      path: "/catalog.Items/" + method[0].toUpperCase() + method.slice(1),
      requestStream: method === "sum" || method === "echo",
      responseStream: method === "list" || method === "echo",
      requestSerialize: encode, requestDeserialize: decode, responseSerialize: encode, responseDeserialize: decode,
    };
  }
  const server = new grpc.Server();
  server.addService(service, handlers);
  t.after(() => server.forceShutdown());
  const port = await promisify(server.bindAsync.bind(server))("127.0.0.1:0", grpc.ServerCredentials.createInsecure());
  const Client = grpc.makeGenericClientConstructor(service, "catalog.Items");
  const transport = new Client("127.0.0.1:" + port, grpc.credentials.createInsecure(), { "grpc.enable_retries": 0 });
  t.after(() => transport.close());
  const metadata = tenant => {
    const value = new grpc.Metadata();
    value.set("tenant", tenant);
    return value;
  };
  return { transport, metadata };
}

// The application bridges the library's group signal to the transport's cancel method.
function cancellableRead(c, transport, meta, request, signal) {
  return dedupeGrpcCall(c, "catalog.Items", "Read", request, group => new Promise((resolve, reject) => {
    const call = transport.read(request, meta, (error, response) => {
      group.removeEventListener("abort", cancel);
      if (error) reject(error);
      else resolve(response);
    });
    const cancel = () => call.cancel();
    group.addEventListener("abort", cancel, { once: true });
  }), { metadata: meta, signal });
}

test("unary gRPC over loopback HTTP/2 preserves metadata, retries and caller cancellation", { timeout: 10000 }, async t => {
  const grpc = require("@grpc/grpc-js");
  const calls = [];
  const started = Promise.withResolvers();
  const resume = Promise.withResolvers();
  let transient = true;
  const { transport, metadata } = await grpcFixture(t, {
    read(call, callback) {
      const tenant = call.metadata.get("tenant")[0];
      const { id } = call.request;
      calls.push({ tenant, id });
      if (id === 2 && transient) {
        transient = false;
        return callback({ code: grpc.status.UNAVAILABLE, details: "try again" });
      }
      if (id === 3) {
        started.resolve();
        return void resume.promise.then(() => callback(null, { tenant, id }));
      }
      callback(null, { tenant, id });
    },
  });
  t.after(() => resume.resolve());
  const unary = promisify(transport.read.bind(transport));
  const client = coalescedGrpc("catalog.Items", { read: unary }, {
    methods: ["read"], ttl: 5000,
    retry: { attempts: 2, backoffMs: 0, retryIf: err => err.code === grpc.status.UNAVAILABLE },
  });
  const read = (tenant, id) => client.read({ id }, metadata(tenant));
  const a = { tenant: "north", id: 1 };
  const b = { tenant: "south", id: 1 };
  assert.deepEqual(await Promise.all([read("north", 1), read("north", 1), read("south", 1)]), [a, a, b]);
  assert.deepEqual(await read("north", 1), a);
  assert.equal(calls.length, 2);
  assert.deepEqual(calls.map(call => call.tenant).sort(), ["north", "south"]);
  const recovered = { tenant: "north", id: 2 };
  assert.deepEqual(await Promise.all([read("north", 2), read("north", 2)]), [recovered, recovered]);
  assert.deepEqual(calls.slice(2), [recovered, recovered]);

  const c = new Coalescer();
  const ctrl = new AbortController();
  const invoke = signal => cancellableRead(c, transport, metadata("west"), { id: 3 }, signal);
  const leaving = invoke(ctrl.signal);
  const staying = invoke();
  await started.promise;
  ctrl.abort();
  await assert.rejects(leaving, { name: "AbortError" });
  resume.resolve();
  assert.deepEqual(await staying, { tenant: "west", id: 3 });
  assert.deepEqual(calls.slice(4), [{ tenant: "west", id: 3 }]);
});

test("the last departing waiter cancels the actual RPC and a later read starts fresh", { timeout: 10000 }, async t => {
  const started = Promise.withResolvers();
  const cancelled = Promise.withResolvers();
  let calls = 0;
  const { transport, metadata } = await grpcFixture(t, {
    read(call, callback) {
      if (++calls === 1) {
        call.once("cancelled", () => cancelled.resolve());
        started.resolve();
        return;
      }
      callback(null, call.request);
    },
  });
  const cache = new Coalescer({ ttl: 5000 });
  const read = signal => cancellableRead(cache, transport, metadata("east"), { id: 4 }, signal);
  const a = new AbortController(), b = new AbortController();
  const first = read(a.signal), last = read(b.signal);
  await started.promise;
  a.abort();
  await assert.rejects(first, { name: "AbortError" });
  assert.equal(cache.entries()[0].waiters, 1);
  b.abort();
  await assert.rejects(last, { name: "AbortError" });
  await cancelled.promise;
  assert.equal(calls, 1);
  assert.equal(cache.cacheSize, 0);
  assert.deepEqual(await read(), { id: 4 });
  assert.deepEqual(await read(), { id: 4 });
  assert.equal(calls, 2);
});

test("a denied unary RPC is shared only within its scope, never retried or cached", { timeout: 10000 }, async t => {
  const { status } = require("@grpc/grpc-js");
  const calls = [];
  const { transport, metadata } = await grpcFixture(t, {
    read(call, callback) {
      const tenant = call.metadata.get("tenant")[0];
      calls.push(tenant);
      if (tenant === "north") return callback({ code: status.PERMISSION_DENIED, details: "unavailable to tenant" });
      callback(null, { tenant });
    },
  });
  const client = coalescedGrpc("catalog.Items", { read: promisify(transport.read.bind(transport)) }, {
    ttl: 5000, retry: { attempts: 3, retryIf: err => err.code === status.UNAVAILABLE },
  });
  const read = tenant => client.read({ id: 5 }, metadata(tenant));
  const denied = () => assert.rejects(read("north"), { code: status.PERMISSION_DENIED });
  const [, , allowed] = await Promise.all([denied(), denied(), read("south")]);
  assert.deepEqual(allowed, { tenant: "south" });
  assert.deepEqual(calls.slice().sort(), ["north", "south"]);
  await denied();
  assert.deepEqual(await read("south"), allowed);
  assert.deepEqual(calls.slice().sort(), ["north", "north", "south"]);
});

test("gRPC streaming calls retain independent transport handles despite a methods allowlist", { timeout: 10000 }, async t => {
  let lists = 0, sums = 0, echoes = 0;
  const { transport } = await grpcFixture(t, {
    list(call) {
      const stream = ++lists;
      call.write({ stream, id: call.request.id });
      call.write({ stream, id: call.request.id + 1 });
      call.end();
    },
    sum(call, callback) {
      sums++;
      let total = 0;
      call.on("data", row => { total += row.value; });
      call.on("end", () => callback(null, { total }));
    },
    echo(call) {
      echoes++;
      call.on("data", row => call.write(row));
      call.on("end", () => call.end());
    },
  });
  const client = coalescedGrpc("catalog.Items", transport, { methods: ["list", "sum", "echo"] });
  const list = async () => {
    const rows = [];
    for await (const row of client.list({ id: 7 })) rows.push(row);
    return rows;
  };
  const results = await Promise.all([list(), list()]);
  assert.equal(lists, 2);
  assert.deepEqual(results.map(rows => rows[0].stream).sort(), [1, 2]);
  for (const rows of results) {
    assert.deepEqual(rows.map(row => row.id), [7, 8]);
    assert.equal(rows[0].stream, rows[1].stream);
  }
  const sum = values => new Promise((resolve, reject) => {
    const stream = client.sum((error, result) => error ? reject(error) : resolve(result.total));
    for (const value of values) stream.write({ value });
    stream.end();
  });
  assert.deepEqual(await Promise.all([sum([1, 2]), sum([3, 4])]), [3, 7]);
  assert.equal(sums, 2);
  const echo = async values => {
    const stream = client.echo();
    for (const value of values) stream.write({ value });
    stream.end();
    const received = [];
    for await (const row of stream) received.push(row.value);
    return received;
  };
  assert.deepEqual(await Promise.all([echo([1, 2]), echo([3, 4])]), [[1, 2], [3, 4]]);
  assert.equal(echoes, 2);
});

test("GraphQL executes scoped parsed reads, re-runs partial errors and passes mutations through", async () => {
  const { buildSchema, execute, parse } = require("graphql");
  const schema = buildSchema("type Query { viewer: String catalog: String! } type Mutation { edit: Int }");
  let reads = 0, edits = 0;
  const rootValue = {
    catalog: "public",
    viewer(_args, context) {
      reads++;
      if (context.tenant === "unknown") throw Error("unknown tenant");
      return context.tenant;
    },
    edit() { return ++edits; },
  };
  const client = coalescedGraphQL({
    query: async ({ query, context }) => execute({ schema, document: query, contextValue: context, rootValue }),
  }, { ttl: 5000 });
  const read = tenant => client.query({ query: parse("query Profile { viewer catalog }"), context: { tenant } });
  assert.equal(graphqlKey(parse("{viewer}")), graphqlKey(parse("  { viewer }")));
  const values = await Promise.all([read("north"), read("north"), read("south")]);
  assert.deepEqual(values.map(result => result.data.viewer), ["north", "north", "south"]);
  assert.equal((await read("south")).data.viewer, "south");
  assert.equal(reads, 2);
  for (let i = 0; i < 2; i++) {
    const partial = await read("unknown");
    assert.equal(partial.errors[0].message, "unknown tenant");
    assert.equal(partial.data.viewer, null);
    assert.equal(partial.data.catalog, "public");
  }
  assert.equal(reads, 4);
  const edit = () => client.query({ query: parse("mutation { edit }") });
  const changes = await Promise.all([edit(), edit()]);
  assert.deepEqual(changes.map(result => result.data.edit).sort(), [1, 2]);
});

test("OpenTelemetry exports one span per caller for joins, hits and failures", async () => {
  const { BasicTracerProvider, InMemorySpanExporter, SimpleSpanProcessor } = require("@opentelemetry/sdk-trace-base");
  const exporter = new InMemorySpanExporter();
  const provider = new BasicTracerProvider({ spanProcessors: [new SimpleSpanProcessor(exporter)] });
  try {
    const tracer = provider.getTracer("local-consumer");
    const c = new TracedCoalescer(new Coalescer({ ttl: 5000 }), { tracer });
    let count = 0;
    const read = () => c.dedupe("item", () => ++count);
    assert.deepEqual(await Promise.all([read(), read(), read()]), [1, 1, 1]);
    assert.equal(await read(), 1);
    await assert.rejects(c.dedupe("error", () => { throw Error("synthetic"); }), /synthetic/);
    await provider.forceFlush();
    const spans = exporter.getFinishedSpans();
    assert.equal(spans.length, 5);
    assert.equal(spans.filter(s => s.attributes["coalesce.is_shared_result"]).length, 3);
    assert.equal(spans.filter(s => s.attributes["coalesce.is_origin_executor"]).length, 2);
    assert.equal(spans.filter(s => s.attributes["coalesce.is_cache_hit"]).length, 1);
    assert.equal(spans.filter(s => s.status.code === 2).length, 1);
  } finally {
    await provider.shutdown();
  }
});

test("unary gRPC respects metadata visibility when the caller spreads array properties", { timeout: 10000 }, async t => {
  let calls = 0;
  const { transport, metadata } = await grpcFixture(t, {
    read(call, done) {
      calls++;
      done(null, { tenant: call.metadata.get("tenant")[0] });
    },
  });
  const raw = {
    read: (request, options) => new Promise((resolve, reject) => {
      const { tenant = "default" } = { ...options };
      transport.read(request, metadata(tenant), (error, response) => error ? reject(error) : resolve(response.tenant));
    }),
  };
  const pair = client => Promise.all([true, false].map(enumerable =>
    client.read({ id: 1 }, Object.defineProperty([], "tenant", { value: "north", enumerable }))));
  assert.deepEqual(await pair(raw), ["north", "default"]);
  assert.equal(calls, 2);
  calls = 0;
  assert.deepEqual(await pair(coalescedGrpc("catalog.Items", raw, { methods: ["read"] })), ["north", "default"]);
  assert.equal(calls, 2);
});

test("validated GraphQL selections with inherited names execute and cache separately", async () => {
  const { buildSchema, parse, validate, execute } = require("graphql");
  const schema = buildSchema("type Query { alpha: String, beta: String }");
  const [a, b] = ["alpha", "beta"].map(field => {
    const query = parse("{ " + field + " }");
    const selection = query.definitions[0].selectionSet.selections[0];
    selection.name = Object.create(selection.name);
    assert.deepEqual(validate(schema, query), []);
    return { query };
  });
  let calls = 0;
  const client = coalescedGraphQL({
    async query({ query: document }) {
      calls++;
      const result = await execute({ schema, document, rootValue: { alpha: "A", beta: "B" } });
      assert.equal(result.errors, undefined);
      return { ...result.data };
    },
  }, { ttl: 5000 });
  assert.deepEqual(await Promise.all([client.query(a), client.query(b)]), [{ alpha: "A" }, { beta: "B" }]);
  assert.deepEqual(await client.query(b), { beta: "B" });
  assert.equal(calls, 2);
});
