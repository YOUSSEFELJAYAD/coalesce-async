// Run separately with the locally available client SDKs. See docs/TEST-COVERAGE.md.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { EventEmitter } from "node:events";
import { createRequire } from "node:module";
import { test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { RedisDistributedCoalescer } from "../../dist/index.js";
import { startRedisServer, waitUntilReady } from "../helpers/resp-redis.ts";

const require = createRequire(import.meta.url);

// Same option and message conversions as the node-redis adapter in docs/API.md.
function fromNodeRedis(client, subscriber) {
  const events = new EventEmitter();
  return {
    redis: {
      get: key => client.get(key),
      set: (key, value, mode, duration, flag) =>
        client.set(key, value, { expiration: { type: mode, value: duration }, condition: flag }),
      publish: (channel, message) => client.publish(channel, message),
      eval: (script, numKeys, ...args) =>
        client.eval(script, { keys: args.slice(0, numKeys), arguments: args.slice(numKeys) }),
      del: key => client.del(key),
      pexpire: (key, ms) => client.pExpire(key, ms),
      incr: key => client.incr(key),
    },
    subscriberRedis: Object.assign(events, {
      subscribe: channel =>
        subscriber.subscribe(channel, (message, from) => events.emit("message", from, message)),
      unsubscribe: channel => subscriber.unsubscribe(channel),
    }),
  };
}

async function withClients({ createIo, createNode, wrap = opts => new RedisDistributedCoalescer(opts) }, run) {
  // Register each socket before the next constructor or duplicate() can fail.
  await using resources = new AsyncDisposableStack();
  const errors = [];
  function track(client, dispose) {
    resources.adopt(client, dispose);
    client.on("error", err => errors.push(err));
    return client;
  }
  const disconnect = client => client.disconnect();
  const destroy = client => { if (client.isOpen) return client.destroy(); };
  const io = track(createIo(), disconnect);
  const ioSub = track(io.duplicate(), disconnect);
  const node = track(createNode(), destroy);
  const nodeSub = track(node.duplicate(), destroy);

  // Close wrappers before supplied sockets, including on partial setup. Drain
  // the list once so we can also check socket ownership after normal shutdown.
  const wrappers = [];
  async function closeWrappers() {
    const results = await Promise.allSettled(wrappers.splice(0).map(async wrapper => wrapper.close()));
    const failures = results.filter(r => r.status === "rejected").map(r => r.reason);
    if (failures.length) throw new AggregateError(failures, "Redis wrapper shutdown failed");
  }
  resources.defer(closeWrappers);
  const prefix = "interop:" + randomUUID() + ":";
  const adapter = fromNodeRedis(node, nodeSub);
  const opts = { prefix, pollIntervalMs: 5000 };
  const a = wrap({ redis: io, subscriberRedis: ioSub, ...opts });
  wrappers.push(a);
  const b = wrap({ ...adapter, ...opts });
  wrappers.push(b);
  await Promise.all([io.ping(), ioSub.ping(), node.connect(), nodeSub.connect()]);
  await run({ a, b, io, ioSub, adapter, prefix });
  await closeWrappers();
  assert.deepEqual(await io.pubsub("NUMSUB", prefix + "pub:north", prefix + "pub:south"),
    [prefix + "pub:north", 0, prefix + "pub:south", 0]);
  const clients = [io, ioSub, node, nodeSub];
  assert.deepEqual(await Promise.all(clients.map(client => client.ping())), Array(4).fill("PONG"));
  assert.deepEqual(errors, []);
}

test("ioredis and node-redis can each lead and follow on the same Redis instance", { timeout: 30000 }, async t => {
  const { Redis } = require("ioredis");
  const { createClient } = require("redis");
  const server = startRedisServer();
  assert.ok(server, "Provide a disposable REDIS_TEST_PORT or cache redis:7-alpine");
  try {
    await waitUntilReady(server.port);
    const url = "redis://127.0.0.1:" + server.port;
    await withClients({
      createIo: () => new Redis(url, { retryStrategy: () => null }),
      createNode: () => createClient({ url, socket: { reconnectStrategy: false } }),
    }, async ({ a, b, io, ioSub, adapter, prefix }) => {
      for (const [key, leader, follower, command, subscriber] of [
        ["north", a, b, adapter.redis, adapter.subscriberRedis],
        ["south", b, a, io, ioSub],
      ]) {
        const gate = Promise.withResolvers();
        const started = Promise.withResolvers();
        const value = { tenant: key, label: "Été, 春", quantity: 0 };
        const channel = prefix + "pub:" + key;
        let calls = 0;
        const run = () => { calls++; started.resolve(); return gate.promise; };
        const first = leader.dedupe(key, run);
        await Promise.race([started.promise, first]);
        const messages = [];
        subscriber.once("message", from => messages.push(from));
        // SUBSCRIBE alone can race the follower's first result lookup. Observe that
        // real GET returning empty before releasing the leader to publish.
        const waiting = Promise.withResolvers();
        const get = command.get.bind(command);
        const observed = t.mock.method(command, "get", async keyName => {
          const result = await get(keyName);
          if (keyName.startsWith(prefix + key + ":result:") && result === null) waiting.resolve(true);
          return result;
        });
        const results = Promise.all([first, follower.dedupe(key, run), follower.dedupe(key, run)]);
        try {
          const ready = await Promise.race([waiting.promise, results, delay(3000, false, { ref: false })]);
          assert.equal(ready, true, "follower did not enter the result wait");
          assert.deepEqual(await io.pubsub("NUMSUB", channel), [channel, 1]);
        } finally {
          observed.mock.restore();
          gate.resolve(value);
        }
        assert.deepEqual(await results, [value, value, value]);
        assert.equal(calls, 1);
        assert.deepEqual(messages, [channel]);
      }
    });
  } finally {
    server.stop();
  }
});

// Inject failures without starting Redis or loading either SDK.
function fakeClients(closed) {
  const client = name => Object.assign(new EventEmitter(), {
    duplicate: () => client(name + "Sub"),
    ping() { return "PONG"; },
    connect() { this.isOpen = true; },
    isOpen: false,
    destroy() { closed.push(name); },
    disconnect() { closed.push(name); },
  });
  return { createIo: () => client("io"), createNode: () => client("node") };
}

test("Redis cleanup disconnects auto-connected clients when a later client constructor fails", async () => {
  const closed = [];
  const setup = new Error("client construction");
  const clients = fakeClients(closed);
  clients.createNode = () => { throw setup; };
  await assert.rejects(withClients(clients, assert.fail), error => error === setup);
  assert.deepEqual(closed, ["ioSub", "io"]);
});

test("Redis cleanup closes the first wrapper when the second constructor fails", async () => {
  const closed = [];
  const setup = new Error("wrapper construction");
  let count = 0;
  const wrap = () => {
    if (++count === 2) throw setup;
    return { close() { closed.push("first"); } };
  };
  await assert.rejects(withClients({ ...fakeClients(closed), wrap }, assert.fail), error => error === setup);
  // Neither node-redis client has been connected yet.
  assert.deepEqual(closed, ["first", "ioSub", "io"]);
});

test("Redis cleanup awaits both failing wrappers and disconnects all four open clients", async () => {
  const closed = [];
  const first = new Error("synchronous close");
  const second = new Error("asynchronous close");
  const wrappers = [
    { close() { closed.push("first"); throw first; } },
    { async close() { await delay(1); closed.push("second"); throw second; } },
  ];
  const clients = { ...fakeClients(closed), wrap: () => wrappers.shift() };
  await assert.rejects(withClients(clients, () => {}), error => {
    assert.ok(error instanceof AggregateError);
    assert.deepEqual(error.errors, [first, second]);
    return true;
  });
  assert.deepEqual(closed, ["first", "second", "nodeSub", "node", "ioSub", "io"]);
});

test("Redis cleanup preserves a test failure and keeps disconnecting after a client throws", async () => {
  const closed = [];
  const original = new Error("test failed");
  const cleanup = new Error("disconnect failed");
  const clients = fakeClients(closed);
  const node = clients.createNode();
  node.destroy = () => { closed.push("node"); throw cleanup; };
  const wrap = () => ({ close() { closed.push("wrapper"); } });
  await assert.rejects(withClients({ ...clients, createNode: () => node, wrap }, () => { throw original; }), error => {
    assert.equal(error.error, cleanup);
    assert.equal(error.suppressed, original);
    return true;
  });
  assert.deepEqual(closed, ["wrapper", "wrapper", "nodeSub", "node", "ioSub", "io"]);
});
