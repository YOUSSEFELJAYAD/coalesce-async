import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { expect, it } from "vitest";
import { withPackedConsumer } from "./helpers/packed-consumer.js";

it("shares portable keys across processes and confines opaque identities to one module", () => {
  withPackedConsumer((cwd) => {
    const inspect = () => JSON.parse(execFileSync(process.execPath, ["--input-type=module", "-e", `
      import { compositeKey, graphqlKey, grpcKey } from "coalesce-async";
      class Scope { #value = 1; }
      const scope = new Scope();
      const row = { tenant: "north", id: 7 };
      console.log(JSON.stringify({
        portable: [compositeKey("row", row), compositeKey(Symbol.for("row")),
          grpcKey("db", "get", row), graphqlKey("{row}", row)],
        local: [compositeKey(scope), compositeKey({ nested: [scope] }), compositeKey(() => 1),
          compositeKey(Symbol("row")), compositeKey({ [Symbol("row")]: true }),
          grpcKey("db", "get", scope), graphqlKey("{row}", { scope })],
      }));
    `], { cwd, encoding: "utf8" })) as { portable: string[]; local: string[] };
    const a = inspect(), b = inspect();
    expect(a.portable).toEqual(b.portable);
    for (const [i, key] of a.local.entries()) expect(key).not.toBe(b.local[i]);
  });
}, 15_000);

it("packs the MIT license, ESM entry point and declarations for a DOM TypeScript consumer", () => {
  withPackedConsumer((cwd, dest) => {
    const manifest = JSON.parse(readFileSync(join(dest, "package.json"), "utf8"));
    expect(manifest.license).toBe("MIT");
    const license = readFileSync(join(dest, "LICENSE"), "utf8");
    expect(license).toBe(readFileSync(resolve("LICENSE"), "utf8"));
    expect(license).toContain("Permission is hereby granted, free of charge");
    expect(license).toContain('THE SOFTWARE IS PROVIDED "AS IS"');

    const files = execFileSync(resolve("node_modules/.bin/tsc"), [
      "--strict", "--target", "es2022", "--module", "nodenext", "--lib", "es2022,dom",
      "--typeRoots", "./node_modules/@types", "--listFiles", "consumer.mts",
    ], { cwd, encoding: "utf8" }).replaceAll("\\", "/");
    expect(files).toMatch(/\/lib\.dom\.d\.ts$/m);
    expect(files).not.toContain("/@types/node/");
    execFileSync(process.execPath, ["consumer.mjs"], { cwd });
  });
}, 15_000);
