import assert from "node:assert/strict";
import { AsyncLocalStorage } from "node:async_hooks";
import { setImmediate } from "node:timers/promises";
import { Coalescer, type AsyncContextLike } from "../../src/coalescer.js";

async function discard(asyncContext?: AsyncContextLike) {
  const owner = new Coalescer({ ttl: 60_000, asyncContext });
  const value = new Uint8Array(1024);
  await owner.dedupe("outer", async () => {
    // The expiry timer is created inside the origin's active async frame.
    owner.prime("nested", value);
    assert(owner.hasCached("nested"));
  });
  return [new WeakRef(owner), new WeakRef(value)];
}

for (const context of [undefined, new AsyncLocalStorage()]) {
  const refs = await discard(context);
  for (let i = 0; i < 12; i++) {
    // A WeakRef target stays alive until the end of its current job.
    await setImmediate();
    globalThis.gc!();
    if (refs.every(ref => ref.deref() === undefined)) break;
  }
  const mode = context ? "injected" : "default";
  assert(refs[0].deref() === undefined, `Timer retained owner with ${mode} context`);
  assert(refs[1].deref() === undefined, `Timer retained value with ${mode} context`);
}
