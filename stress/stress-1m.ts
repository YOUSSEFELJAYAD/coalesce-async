/**
 * Three workloads of one million dedupe() calls each at default sizes.
 * Run with npm run stress. One Node process simulates upstream work with
 * timers. The harness sends no HTTP traffic.
 *
 * Part 1 uses 5,000 local bursts of 200 callers, each burst on its own key.
 * Part 2 uses ten coalescer instances with separate Redis connections for
 * 500 rounds of 200 calls per instance. Part 3 uses one for 5,000 rounds.
 * The Redis checks allow up to 5% extra executions across all rounds.
 *
 * Parts 2 and 3 need a real Redis: REDIS_TEST_PORT, or Docker with the
 * redis:7-alpine image. They are skipped (and say so) when there is none.
 *
 * Sizes can be overridden: BURSTS, BURST_SIZE, PODS, PER_POD, ROUNDS,
 * SAME_POD_ROUNDS.
 */
import { Coalescer, RedisDistributedCoalescer } from "../src/index.js";
import { RespRedis, startRedisServer, waitUntilReady } from "../tests/helpers/resp-redis.js";

const num = (name: string, fallback: number) => Number(process.env[name] ?? fallback);
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const mb = (bytes: number) => `${(bytes / 1024 / 1024).toFixed(1)} MiB`;
const fmt = (n: number) => n.toLocaleString("en-US");
const heap = () => {
  (globalThis as { gc?: () => void }).gc?.();
  return process.memoryUsage().heapUsed;
};

let failed = false;
const check = (ok: boolean, message: string) => {
  console.log(`  ${ok ? "PASS" : "FAIL"}  ${message}`);
  if (!ok) failed = true;
};

// ─── Part 1: single process ────────────────────────────────────────────

async function singleProcess() {
  const BURSTS = num("BURSTS", 5_000);
  const BURST_SIZE = num("BURST_SIZE", 200);
  const IN_FLIGHT = 100; // bursts running at the same time
  const total = BURSTS * BURST_SIZE;

  console.log(`\nPart 1: one Coalescer, ${fmt(total)} dedupe calls (${fmt(BURSTS)} bursts of ${BURST_SIZE} identical calls)`);

  const coalescer = new Coalescer();
  let executions = 0;
  let wrong = 0;
  let answered = 0;
  const heapBefore = heap();
  let heapPeak = heapBefore;
  const started = performance.now();

  const burst = async (id: number) => {
    const key = `order:${id}`;
    const load = async () => {
      executions++;
      await sleep(1 + (id % 3)); // the "database"
      return { id, payload: `order ${id}` };
    };
    const callers = Array.from({ length: BURST_SIZE }, () => coalescer.dedupe(key, load));
    for (const value of await Promise.all(callers)) {
      answered++;
      if (value.id !== id) wrong++;
    }
  };

  for (let next = 0; next < BURSTS; next += IN_FLIGHT) {
    const wave: Promise<void>[] = [];
    for (let id = next; id < Math.min(BURSTS, next + IN_FLIGHT); id++) wave.push(burst(id));
    await Promise.all(wave);
    heapPeak = Math.max(heapPeak, process.memoryUsage().heapUsed);
  }

  const seconds = (performance.now() - started) / 1000;
  const heapAfter = heap();
  const metrics = coalescer.getMetrics();

  console.log(`  ${fmt(answered)} answered in ${seconds.toFixed(2)} s  (${fmt(Math.round(answered / seconds))} calls/s)`);
  console.log(`  function executions: ${fmt(executions)}  (${fmt(total - executions)} calls saved, ${metrics.efficiencyPercentage}% of calls shared)`);
  console.log(`  heap: ${mb(heapBefore)} before, ${mb(heapPeak)} peak, ${mb(heapAfter)} after`);
  check(answered === total, `every one of the ${fmt(total)} callers was answered`);
  check(wrong === 0, "no caller received another burst's value");
  check(executions === BURSTS, `exactly one execution per burst (${fmt(executions)} for ${fmt(BURSTS)} bursts)`);
  check(coalescer.size === 0 && coalescer.queueSize === 0, "nothing left in flight or queued");

  return { answered, seconds, executions, heapPeak, heapAfter, heapBefore };
}

// ─── Part 2: ten pods on one Redis ─────────────────────────────────────

async function cluster(part: string, PODS: number, PER_POD: number, ROUNDS: number) {
  const perRound = PODS * PER_POD;
  const total = perRound * ROUNDS;

  console.log(
    `\n${part}: ${PODS} ${PODS === 1 ? "instance" : "instances"} x ${PER_POD} identical calls, ${fmt(ROUNDS)} rounds = ${fmt(total)} dedupe calls with Redis coordination`
  );

  const server = startRedisServer();
  if (!server) {
    console.log("  SKIPPED: no Redis (set REDIS_TEST_PORT, or `docker pull redis:7-alpine`)");
    return undefined;
  }

  const clients: RespRedis[] = [];
  let pods: RedisDistributedCoalescer[] = [];
  const connect = () => {
    const c = new RespRedis(server.port);
    clients.push(c);
    return c;
  };

  try {
    await waitUntilReady(server.port);
    // One "pod" = its own coalescer with its own command and subscriber connections
    const prefix = `stress-${Date.now()}:`; // the same for every pod: one cluster
    pods = Array.from(
      { length: PODS },
      () =>
        new RedisDistributedCoalescer({
          redis: connect(),
          subscriberRedis: connect(),
          prefix,
          pollIntervalMs: 20,
        })
    );

    let executions = 0;
    let wrong = 0;
    let stale = 0;
    let answered = 0;
    let mostPerRound = 0;
    let roundsWithOneExecution = 0;
    const roundMs: number[] = [];
    const heapBefore = heap();
    let heapPeak = heapBefore;
    const started = performance.now();

    for (let round = 0; round < ROUNDS; round++) {
      let executionsThisRound = 0;
      const load = async () => {
        executions++;
        executionsThisRound++;
        await sleep(5); // the shared upstream call
        return { round, computedAt: performance.now() };
      };

      const askedAt = performance.now();
      const callers: Promise<{ round: number; computedAt: number }>[] = [];
      for (const pod of pods) {
        for (let i = 0; i < PER_POD; i++) callers.push(pod.dedupe("report:today", load));
      }
      for (const value of await Promise.all(callers)) {
        answered++;
        if (value.round !== round) wrong++;
        if (value.computedAt < askedAt) stale++;
      }
      roundMs.push(performance.now() - askedAt);
      mostPerRound = Math.max(mostPerRound, executionsThisRound);
      if (executionsThisRound === 1) roundsWithOneExecution++;
      if (round % 50 === 0) heapPeak = Math.max(heapPeak, process.memoryUsage().heapUsed);
    }

    const seconds = (performance.now() - started) / 1000;
    const heapAfter = heap();
    roundMs.sort((a, b) => a - b);
    const pct = (p: number) => roundMs[Math.min(roundMs.length - 1, Math.floor(roundMs.length * p))].toFixed(1);

    console.log(`  ${fmt(answered)} answered in ${seconds.toFixed(2)} s  (${fmt(Math.round(answered / seconds))} calls/s)`);
    console.log(`  function executions: ${fmt(executions)} for ${fmt(ROUNDS)} rounds  (${fmt(total - executions)} calls saved)`);
    console.log(`  rounds executed exactly once: ${fmt(roundsWithOneExecution)} of ${fmt(ROUNDS)}; most executions in one round: ${mostPerRound}`);
    console.log(`  round time (${fmt(perRound)} callers, 5 ms of work): median ${pct(0.5)} ms, p95 ${pct(0.95)} ms, p99 ${pct(0.99)} ms`);
    console.log(`  heap: ${mb(heapBefore)} before, ${mb(heapPeak)} peak, ${mb(heapAfter)} after`);
    check(answered === total, `every one of the ${fmt(total)} callers was answered`);
    check(wrong === 0, "no caller received another round's result");
    check(stale === 0, "no result predates the start of its round");
    // How often a round ran more than once is reported, not judged: a pod
    // whose request reaches Redis just as the work finishes runs it again
    // rather than accept a result that might predate its request. That costs
    // an execution, never correctness. What must hold is that it stays rare.
    check(executions <= ROUNDS * 1.05, `repeat executions stayed rare (${fmt(executions - ROUNDS)} extra in ${fmt(ROUNDS)} rounds)`);

    return { answered, seconds, executions, rounds: ROUNDS, roundsWithOneExecution, mostPerRound };
  } finally {
    try {
      await Promise.all(pods.map(pod => pod.close()));
    } finally {
      for (const c of clients) c.close();
      server.stop();
    }
  }
}

console.log(`coalesce-async stress test  (Node ${process.version}, ${process.platform} ${process.arch})`);
const local = await singleProcess();
const multi = await cluster("Part 2", num("PODS", 10), num("PER_POD", 200), num("ROUNDS", 500));
const single = await cluster("Part 3", 1, num("PER_POD", 200), num("SAME_POD_ROUNDS", 5_000));
const answered = local.answered + (multi?.answered ?? 0) + (single?.answered ?? 0);
console.log(`\n${fmt(answered)} dedupe calls answered in one Node process. No HTTP traffic.`);
const coverage = multi && single ? "all checks passed" : "completed checks passed, Redis coverage incomplete";
console.log(failed ? "RESULT: FAILED" : `RESULT: ${coverage}`);
process.exitCode = failed ? 1 : 0;
