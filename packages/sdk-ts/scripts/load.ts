/**
 * HTTP + SSE load test for the daemon.
 *
 * The Rust harness (`crates/stress`) drives the engine in-process; this drives the face over
 * the network, where the costs are different: one SQLite connection behind a mutex, a
 * per-request journal read, and SSE streams polling it every 300 ms.
 *
 *   ESCAPEMENT_URL=http://127.0.0.1:7416 \
 *   ESCAPEMENT_TOKEN=$(cat $DATA_DIR/token) bun run scripts/load.ts
 */

import { Escapement, EscapementError, type Entry } from "../src/index.ts";

// Bun provides `process`; declaring it keeps this package dependency-free for type checking.
declare const process: {
  env: Record<string, string | undefined>;
  exit(code: number): never;
  exitCode?: number;
};

type Sample = { ms: number; status: string; path: string };

const baseUrl = process.env.ESCAPEMENT_URL ?? "http://127.0.0.1:7411";
const token = process.env.ESCAPEMENT_TOKEN ?? "";
const agentsWanted = Number(process.env.ESCAPEMENT_LOAD_AGENTS ?? 20);
const readFlood = Number(process.env.ESCAPEMENT_LOAD_READS ?? 300);
const concurrency = Number(process.env.ESCAPEMENT_LOAD_CONCURRENCY ?? 24);
const phases = (process.env.ESCAPEMENT_LOAD_PHASES ?? "read,deliver,sse,start").split(",");

if (!token) {
  console.error("ESCAPEMENT_TOKEN is required (read it from $DATA_DIR/token)");
  process.exit(2);
}

const client = new Escapement({ token, baseUrl, timeoutMs: 60_000 });
const samples: Sample[] = [];
const failures: string[] = [];

function record(path: string, started: number, status: string) {
  samples.push({ path, status, ms: Number(performance.now() - started) });
}

function summarise(values: number[]) {
  if (values.length === 0) return null;
  const sorted = [...values].sort((a, b) => a - b);
  const at = (p: number) => sorted[Math.round((sorted.length - 1) * p)];
  return {
    count: sorted.length,
    mean_ms: Number((sorted.reduce((a, b) => a + b, 0) / sorted.length).toFixed(1)),
    p50_ms: Number(at(0.5)!.toFixed(1)),
    p95_ms: Number(at(0.95)!.toFixed(1)),
    max_ms: Number(sorted[sorted.length - 1]!.toFixed(1)),
  };
}

/** Run `tasks` with at most `limit` in flight. */
async function pool<T>(items: T[], limit: number, run: (item: T, index: number) => Promise<void>) {
  let next = 0;
  const workers = Array.from({ length: Math.min(limit, items.length) }, async () => {
    while (next < items.length) {
      const index = next++;
      await run(items[index]!, index);
    }
  });
  await Promise.all(workers);
}

async function timed(path: string, run: () => Promise<unknown>) {
  const started = performance.now();
  try {
    await run();
    record(path, started, "ok");
  } catch (error) {
    const status = error instanceof EscapementError ? `http_${error.status}` : "network";
    record(path, started, status);
    failures.push(`${path}: ${error instanceof Error ? error.message : String(error)}`);
  }
}

// ------------------------------------------------------------------ setup

const agents = await client.listAgents({ limit: 100 });
if (agents.items.length === 0) {
  console.error("no agents in this data dir; run the Rust harness first");
  process.exit(2);
}
const sessions = agents.items.slice(0, 12).map((agent) => agent.session.id);
const target = agents.items.slice(0, Math.min(agentsWanted, agents.items.length));

const streamed: number[] = [];
let resumes: Entry[] = [];

// ------------------------------------------------------------------ 1. read flood

if (phases.includes("read")) {
  console.log(
    `read flood: ${readFlood} requests, concurrency ${concurrency}, ${sessions.length} sessions`,
  );

const reads: Array<() => Promise<unknown>> = [];
for (let index = 0; index < readFlood; index++) {
  const session = sessions[index % sessions.length]!;
  switch (index % 6) {
    case 0:
      reads.push(() => client.listAgents({ limit: 20 }));
      break;
    case 1:
      reads.push(() => client.getSession(session));
      break;
    case 2:
      reads.push(() => client.entries(session, { limit: 500 }));
      break;
    case 3:
      reads.push(() => client.entries(session, { from_seq: 100, limit: 50 }));
      break;
    case 4:
      reads.push(() => client.usage(session));
      break;
    default:
      reads.push(() => client.getAgent(agents.items[index % agents.items.length]!.id));
  }
}
await pool(reads, concurrency, (read) => timed("/read", read));
}

// ------------------------------------------------------------------ 2. deliver flood

if (phases.includes("deliver")) {
  console.log(`deliver flood: ${target.length} agents x 5 deliveries, concurrency ${concurrency}`);
const deliveries = target.flatMap((agent) => [1, 2, 3, 4, 5].map(() => agent));
await pool(deliveries, concurrency, (agent) =>
  timed("/deliver", async () => {
    const ack = await client.deliver(agent.id, {
      inject: "turn",
      content: [{ type: "text", text: "queued by the load test; do not answer yet" }],
    });
    if (!ack.delivery_id) throw new Error("deliver returned no ack");
  }),
);
}

// ------------------------------------------------------------------ 3. SSE tail

if (phases.includes("sse")) {
  console.log("sse: 4 concurrent tails from seq 0 and one resume");
  const sse = target.slice(0, 4);
await Promise.all(
  sse.map(async (agent) => {
    const controller = new AbortController();
    let seen = 0;
    let last = -1;
    for await (const entry of client.stream(agent.session.id, { signal: controller.signal })) {
      if (entry.seq <= last) failures.push(`sse out of order on ${agent.session.id}`);
      last = entry.seq;
      seen += 1;
      if (seen >= agent.session.last_seq + 1) break;
    }
    controller.abort();
    streamed.push(seen);
  }),
);

// Resume from the middle: the daemon must replay from there and not from zero.
const resumed = sse[0]!;
const controller = new AbortController();
for await (const entry of client.stream(resumed.session.id, {
  fromSeq: resumed.session.last_seq,
  signal: controller.signal,
})) {
  resumes.push(entry);
  break;
}
controller.abort();
if (resumes.length === 0) failures.push("resume from last_seq produced no event");
}

// ------------------------------------------------------------------ 4. start + poll

if (phases.includes("start")) {

console.log("start: 3 agents run while 8 clients poll their journals");
const runners = target.slice(0, 3);
const stops = runners.map((agent) =>
  timed("/start", () => client.start(agent.id)).then(() => agent),
);
const started = await Promise.all(stops);
const polling = started.map(async (agent) => {
  const from = agent.session.last_seq;
  const { value } = await client.waitFor(agent.session.id, from, (entry) =>
    entry.kind === "run.end" ? entry : undefined,
  );
  const outcome = (value.event as { status?: string }).status;
  if (outcome !== "completed") failures.push(`run on ${agent.id} ended ${outcome}`);
});
await Promise.all(polling);
}

// ------------------------------------------------------------------ report

const byPath = new Map<string, number[]>();
const statuses = new Map<string, number>();
for (const sample of samples) {
  if (!byPath.has(sample.path)) byPath.set(sample.path, []);
  byPath.get(sample.path)!.push(sample.ms);
  statuses.set(sample.status, (statuses.get(sample.status) ?? 0) + 1);
}

const report = {
  base_url: baseUrl,
  requests: samples.length,
  concurrency,
  statuses: Object.fromEntries([...statuses].sort((a, b) => a[0].localeCompare(b[0]))),
  latency: Object.fromEntries([...byPath].map(([path, values]) => [path, summarise(values)])),
  sse_events: streamed,
  sse_resume_events: resumes.length,
  failures,
};

console.log(JSON.stringify(report, null, 2));
if (failures.length > 0) {
  console.error(`${failures.length} failure(s)`);
  process.exitCode = 1;
}
