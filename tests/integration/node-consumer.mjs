// Uses real Node declarations from the project or NODE_PATH. See docs/TEST-COVERAGE.md.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createRequire } from "node:module";
import { dirname, resolve } from "node:path";
import { test } from "node:test";
import { withPackedConsumer } from "../helpers/packed-consumer.ts";

test("packed declarations compile with Node globals and no DOM library", () => {
  const require = createRequire(import.meta.url);
  const typeRoots = dirname(dirname(require.resolve("@types/node/package.json")));
  withPackedConsumer(cwd => {
    const files = execFileSync(resolve("node_modules/.bin/tsc"), [
      "--strict", "--target", "es2022", "--module", "nodenext", "--lib", "es2022",
      "--typeRoots", typeRoots, "--types", "node", "--noEmit", "--listFiles", "consumer.mts",
    ], { cwd, encoding: "utf8" }).replaceAll("\\", "/");
    assert.match(files, /\/coalesce-async\/dist\/fetch-wrapper\.d\.ts$/m);
    assert.match(files, /\/@types\/node\/(?:ts[\d.]+\/)?index\.d\.ts$/m);
    assert.doesNotMatch(files, /\/lib\.dom\.d\.ts$/m);
  });
});
