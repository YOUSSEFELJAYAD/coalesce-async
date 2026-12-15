import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { startRedisServer } from "./helpers/resp-redis.js";

// Model Docker commands only. Never start a real container for a failure test.
const exec = vi.hoisted(() => vi.fn<(program: string, args: string[]) => string>());
vi.mock("node:child_process", () => ({ execFileSync: exec }));

describe("disposable Redis test server lifecycle", () => {
  beforeEach(() => {
    vi.stubEnv("REDIS_TEST_PORT", undefined);
    exec.mockReset().mockReturnValue("fixture-id\n");
    exec.mockReturnValueOnce("image").mockReturnValueOnce("fixture-id\n");
  });
  afterEach(() => { vi.unstubAllEnvs(); });

  it("skips Docker startup when the local image list is empty", () => {
    exec.mockReset().mockReturnValueOnce("\n");
    expect(startRedisServer()).toBeNull();
    expect(exec).toHaveBeenCalledOnce();
    expect(exec.mock.calls[0][1]).toEqual(["image", "ls", "--quiet", "redis:7-alpine"]);
  });

  it("allows a skip if the Docker executable is missing", () => {
    const missing = Object.assign(new Error("docker missing"), { code: "ENOENT" });
    exec.mockReset().mockImplementationOnce(() => { throw missing; });
    expect(startRedisServer()).toBeNull();
    expect(exec).toHaveBeenCalledOnce();
  });

  it.each([{ code: "EACCES" }, { code: "ETIMEDOUT" }, { status: 1 }])(
    "reports an image lookup failure %j without starting a container", details => {
      const error = Object.assign(new Error("image lookup failed"), details);
      exec.mockReset().mockImplementationOnce(() => { throw error; });
      expect(startRedisServer).toThrow(expect.objectContaining({
        cause: error, message: expect.stringMatching(/Redis image/),
      }));
      expect(exec).toHaveBeenCalledOnce();
    }
  );

  it.each(["", " ", "abc", "0", "-1", "1.5", "65536", "0x18eb", "1e3", " 6379", "6379 "])(
    "rejects REDIS_TEST_PORT=%j without falling back to Docker", value => {
      vi.stubEnv("REDIS_TEST_PORT", value);
      expect(startRedisServer).toThrow(/REDIS_TEST_PORT.*1.*65535/);
      expect(exec).not.toHaveBeenCalled();
    }
  );

  it.each([1, 49161, 65535])("leaves an externally supplied test server on port %i alone", port => {
    vi.stubEnv("REDIS_TEST_PORT", String(port));
    const server = startRedisServer();
    expect(server?.port).toBe(port);
    server!.stop();
    expect(exec).not.toHaveBeenCalled();
  });

  it("reports both failures when container removal also fails", () => {
    const lookup = new Error("port lookup failed"), cleanup = new Error("cleanup failed");
    exec.mockImplementationOnce(() => { throw lookup; }).mockImplementationOnce(() => { throw cleanup; });
    expect(startRedisServer).toThrow(expect.objectContaining({ errors: [lookup, cleanup] }));
  });

  it("reports an unexpected Docker startup failure instead of marking the suite skipped", () => {
    exec.mockReset().mockReturnValueOnce("image").mockImplementationOnce(() => { throw new Error("run failed"); });
    expect(startRedisServer).toThrow("run failed");
    expect(exec).toHaveBeenCalledTimes(2);
  });

  it("removes the started container if Docker cannot discover its port", () => {
    exec.mockImplementationOnce(() => { throw new Error("port lookup failed"); });
    expect(startRedisServer).toThrow("port lookup failed");
    expect(exec.mock.calls.map(([program, args]) => [program, ...args.slice(0, 1)])).toEqual([
      ["docker", "image"], ["docker", "run"], ["docker", "port"], ["docker", "rm"],
    ]);
    expect(exec.mock.calls[3][1]).toEqual(["rm", "-f", "fixture-id"]);
  });

  it.each(["", "invalid", "127.0.0.1:0", "127.0.0.1:65536"])(
    "cleans up on a malformed or unusable Docker mapping %j", mapping => {
      exec.mockReturnValueOnce(mapping);
      expect(startRedisServer).toThrow(/port mapping/);
      expect(exec.mock.calls[3][1]).toEqual(["rm", "-f", "fixture-id"]);
    }
  );

  it("keeps the container until stop and removes it once", () => {
    exec.mockReturnValueOnce("127.0.0.1:49160\n");
    const server = startRedisServer();
    expect(server?.port).toBe(49160);
    expect(exec.mock.calls[1][1]).toContain("--pull=never");
    expect(exec).toHaveBeenCalledTimes(3);
    server!.stop();
    server!.stop();
    expect(exec).toHaveBeenCalledTimes(4);
    expect(exec.mock.calls[3][1]).toEqual(["rm", "-f", "fixture-id"]);
  });
});
