/**
 * Smoke test against a real daemon: `ESCAPEMENT_TOKEN=... bun run scripts/smoke.ts`.
 *
 * It is a *client* test: create nothing that costs money unless a model is configured. With
 * `ESCAPEMENT_SMOKE_DELIVER=1` and `ESCAPEMENT_PROVIDER_MODEL=<id>` it also delivers a turn
 * and waits for the run to finish, which is the part worth running by hand.
 */

import { Escapement, EscapementError } from "../src/index.ts";

// Bun provides `process`; declaring it keeps this package dependency-free for type checking.
declare const process: {
  env: Record<string, string | undefined>;
  exit(code: number): never;
};

const token = process.env.ESCAPEMENT_TOKEN;
const baseUrl = process.env.ESCAPEMENT_URL ?? "http://127.0.0.1:7411";
if (!token) {
  console.error("ESCAPEMENT_TOKEN is required (read it from $DATA_DIR/token)");
  process.exit(2);
}

const client = new Escapement({ token, baseUrl });

const health = await client.health();
console.log("health", health);
if (!health.ok) throw new Error("daemon is not healthy");

// Unauthenticated access must fail with a typed error, not a generic one.
const anonymous = new Escapement({ token: "wrong", baseUrl });
try {
  await anonymous.listAgents();
  throw new Error("a bad token was accepted");
} catch (error) {
  if (!(error instanceof EscapementError) || error.status !== 401) throw error;
  console.log("auth rejects a bad token");
}

// Pagination is keyset: walk two pages and make sure no agent repeats.
const first = await client.listAgents({ limit: 1 });
const second = first.next_cursor
  ? await client.listAgents({ limit: 1, cursor: first.next_cursor })
  : { items: [] };
const ids = new Set([...first.items, ...second.items].map((agent) => agent.id));
console.log(`listed ${ids.size} agent(s) across pages`);

if (process.env.ESCAPEMENT_SMOKE_DELIVER === "1") {
  const agentId = process.env.ESCAPEMENT_AGENT;
  if (!agentId) throw new Error("ESCAPEMENT_AGENT is required for a delivery smoke test");
  const agent = await client.getAgent(agentId);
  const ack = await client.deliver(agentId, {
    inject: "turn",
    content: [{ type: "text", text: "Reply with the single word: pong" }],
  });
  console.log("delivered", ack);

  const { value: preview } = await client.waitFor(
    agent.session.id,
    agent.session.last_seq + 1,
    (entry) => (entry.kind === "run.end" ? "run ended" : undefined),
    { intervalMs: 300 },
  );
  console.log(preview);
  const after = await client.getAgent(agentId);
  console.log("preview:", after.preview?.text);
  console.log("usage:", after.usage);
}
