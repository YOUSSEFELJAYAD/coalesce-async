import { execFileSync } from "node:child_process";
import { copyFileSync, mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

// Compile outside the checkout so imports must use the packed declarations.
export function withPackedConsumer(check: (cwd: string, dest: string) => void): void {
  const cwd = mkdtempSync(join(tmpdir(), "coalesce-consumer-"));
  try {
    const tarball = execFileSync("npm", [
      "pack", "--silent", "--ignore-scripts", "--pack-destination", cwd,
    ], { encoding: "utf8" }).trim();
    const dest = join(cwd, "node_modules", "coalesce-async");
    mkdirSync(dest, { recursive: true });
    execFileSync("tar", ["-xzf", join(cwd, tarball), "-C", dest, "--strip-components", "1"]);
    copyFileSync(resolve("tests/fixtures/public-api.mts"), join(cwd, "consumer.mts"));
    check(cwd, dest);
  } finally {
    rmSync(cwd, { recursive: true, force: true });
  }
}
