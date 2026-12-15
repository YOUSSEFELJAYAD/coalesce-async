import { execFileSync } from "node:child_process";
import { expect, it } from "vitest";

it("counts only answered dedupe calls when both Redis workloads are unavailable", () => {
  const output = execFileSync(process.execPath, ["--expose-gc", "--import", "tsx", "stress/stress-1m.ts"], {
    encoding: "utf8",
    timeout: 10_000,
    env: {
      ...process.env,
      // Simulate a machine with neither a Redis port nor Docker for this child only.
      PATH: "", REDIS_TEST_PORT: undefined,
      BURSTS: "2", BURST_SIZE: "3", PODS: "2", PER_POD: "4", ROUNDS: "2", SAME_POD_ROUNDS: "2",
    },
  });
  expect(output.match(/SKIPPED: no Redis/g)).toHaveLength(2);
  expect(output).toMatch(/^6 dedupe calls answered in one Node process\. No HTTP traffic\.$/m);
  expect(output).toContain("RESULT: completed checks passed, Redis coverage incomplete");
  expect(output).not.toMatch(/all checks passed|requests\/s/);
}, 15_000);
