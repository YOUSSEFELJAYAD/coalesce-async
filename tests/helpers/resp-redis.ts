/**
 * Minimal Redis client over a raw TCP socket (RESP2), for end-to-end tests
 * against a real Redis server without adding a client library dependency.
 * Implements the RedisClientLike surface used by RedisDistributedCoalescer.
 */
import { EventEmitter } from "node:events";
import { createConnection, type Socket } from "node:net";
import { execFileSync } from "node:child_process";

type Reply = string | number | null | Error | Reply[];

function parse(buf: Buffer, at: number): [Reply, number] | null {
  const eol = buf.indexOf("\r\n", at);
  if (eol === -1) return null;
  const line = buf.toString("utf8", at + 1, eol);
  const next = eol + 2;

  switch (String.fromCharCode(buf[at])) {
    case "+":
      return [line, next];
    case "-":
      return [new Error(line), next];
    case ":":
      return [Number(line), next];
    case "$": {
      const len = Number(line);
      if (len === -1) return [null, next];
      if (buf.length < next + len + 2) return null;
      return [buf.toString("utf8", next, next + len), next + len + 2];
    }
    case "*": {
      const count = Number(line);
      if (count === -1) return [null, next];
      const items: Reply[] = [];
      let pos = next;
      for (let i = 0; i < count; i++) {
        const item = parse(buf, pos);
        if (!item) return null;
        items.push(item[0]);
        pos = item[1];
      }
      return [items, pos];
    }
    default:
      throw new Error(`Unexpected RESP type byte: ${buf[at]}`);
  }
}

export class RespRedis extends EventEmitter {
  private readonly sock: Socket;
  private buf: Buffer = Buffer.alloc(0);
  private readonly pending: Array<{ resolve: (v: any) => void; reject: (e: Error) => void }> = [];

  constructor(
    private readonly port: number,
    private readonly host = "127.0.0.1"
  ) {
    super();
    this.sock = createConnection({ port, host });
    this.sock.on("data", (chunk) => this.onData(chunk));
    this.sock.on("error", (err) => {
      for (const p of this.pending.splice(0)) p.reject(err);
    });
  }

  private onData(chunk: Buffer): void {
    this.buf = Buffer.concat([this.buf, chunk]);
    let at = 0;
    for (;;) {
      const parsed = parse(this.buf, at);
      if (!parsed) break;
      at = parsed[1];
      const reply = parsed[0];
      if (Array.isArray(reply) && reply[0] === "message") {
        this.emit("message", reply[1], reply[2]);
        continue;
      }
      const waiter = this.pending.shift();
      if (!waiter) continue;
      if (reply instanceof Error) waiter.reject(reply);
      else waiter.resolve(reply);
    }
    this.buf = this.buf.subarray(at);
  }

  command(...args: Array<string | number>): Promise<any> {
    return new Promise((resolve, reject) => {
      this.pending.push({ resolve, reject });
      let out = `*${args.length}\r\n`;
      for (const a of args) {
        const s = String(a);
        out += `$${Buffer.byteLength(s)}\r\n${s}\r\n`;
      }
      this.sock.write(out);
    });
  }

  get(key: string): Promise<string | null> {
    return this.command("GET", key);
  }
  set(key: string, value: string, mode: "PX" | "EX", duration: number, flag: "NX" | "XX"): Promise<string | null> {
    return this.command("SET", key, value, mode, duration, flag);
  }
  publish(channel: string, message: string): Promise<number> {
    return this.command("PUBLISH", channel, message);
  }
  subscribe(channel: string): Promise<unknown> {
    return this.command("SUBSCRIBE", channel);
  }
  unsubscribe(channel: string): Promise<unknown> {
    return this.command("UNSUBSCRIBE", channel);
  }
  eval?(script: string, numKeys: number, ...args: string[]): Promise<unknown> {
    return this.command("EVAL", script, numKeys, ...args);
  }
  del?(key: string): Promise<unknown> {
    return this.command("DEL", key);
  }
  pexpire?(key: string, ms: number): Promise<unknown> {
    return this.command("PEXPIRE", key, ms);
  }
  incr?(key: string): Promise<number> {
    return this.command("INCR", key);
  }
  duplicate(): RespRedis {
    return new RespRedis(this.port, this.host);
  }

  /** Hide optional commands, to exercise the fallbacks against a real server. */
  without(...methods: Array<"eval" | "del" | "pexpire" | "incr">): this {
    for (const m of methods) (this as any)[m] = undefined;
    return this;
  }

  close(): void {
    this.sock.destroy();
  }
}

export interface RedisServer {
  port: number;
  stop(): void;
}

const IMAGE = "redis:7-alpine";

function docker(...args: string[]): string {
  return execFileSync("docker", args, { encoding: "utf8", stdio: ["ignore", "pipe", "ignore"], timeout: 30_000 }).trim();
}

/**
 * A real Redis to test against: REDIS_TEST_PORT if set, otherwise a throwaway
 * Docker container (only if the image is already present locally; nothing is
 * pulled). Only a missing Docker CLI or an empty image list permits a skip.
 */
export function startRedisServer(): RedisServer | null {
  const supplied = process.env.REDIS_TEST_PORT;
  if (supplied !== undefined) {
    const port = Number(supplied);
    if (!/^\d+$/.test(supplied) || !Number.isInteger(port) || port < 1 || port > 65535) {
      throw new RangeError("REDIS_TEST_PORT must be a decimal integer from 1 to 65535");
    }
    return { port, stop() {} };
  }

  // A successful empty listing distinguishes an absent tag from a failed lookup.
  try {
    if (!docker("image", "ls", "--quiet", IMAGE)) return null;
  } catch (cause) {
    if ((cause as NodeJS.ErrnoException)?.code === "ENOENT") return null;
    throw new Error(`Failed to check for the local Redis image ${IMAGE}`, { cause });
  }

  const id = docker("run", "-d", "--rm", "--pull=never", "-p", "127.0.0.1::6379", IMAGE);
  let stopped = false;
  const stop = () => {
    if (stopped) return;
    docker("rm", "-f", id);
    stopped = true;
  };
  try {
    const mapping = docker("port", id, "6379/tcp");
    const port = Number(/^127\.0\.0\.1:(\d+)$/.exec(mapping)?.[1]);
    if (!Number.isInteger(port) || port < 1 || port > 65535) {
      throw new Error("Invalid Redis container port mapping");
    }
    return { port, stop };
  } catch (error) {
    try {
      stop();
    } catch (cleanupError) {
      throw new AggregateError([error, cleanupError], "Redis port discovery and container cleanup both failed");
    }
    throw error;
  }
}

export async function waitUntilReady(port: number, timeoutMs = 15_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const client = new RespRedis(port);
    try {
      const pong = await Promise.race([
        client.command("PING"),
        new Promise((_, reject) => setTimeout(() => reject(new Error("ping timeout")), 500)),
      ]);
      if (pong === "PONG") return;
    } catch {
      // not up yet
    } finally {
      client.close();
    }
    if (Date.now() > deadline) throw new Error(`Redis on port ${port} did not become ready`);
    await new Promise((r) => setTimeout(r, 100));
  }
}
