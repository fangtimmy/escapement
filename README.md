# escapement

A multi-agent loop runtime: it owns agents, append-only session journals, run loops,
input delivery, execution environments and usage accounting. It knows nothing about what
an agent is *for* — that belongs to the business layer that drives it.

The contract is in [`docs/spec/core.md`](docs/spec/core.md). This README is the short
version: how to run it, and why the shape is what it is.

## The one rule

**The session journal is the only source of truth.** Agents, running processes,
containers, in-memory state and caches are all derived and disposable: kill the daemon
mid-turn and the next start replays the journal and records the interrupted turn as
interrupted. Nothing is invented to make a crash look clean.

Everything else follows from that:

- every write is a journal append, validated *before* it is persisted, applied in memory
  only after the write succeeds;
- reads are projections of the journal (messages, status, usage), never a second store;
- interrupted text stays visible in the journal but out of the next model request;
  a half-streamed tool call is never executed.

## Shape

```text
crates/escapement    library: journal, compile, engine, and optional HTTP + SSE
crates/escapementd   standalone startup for the same HTTP + SSE router
crates/stress        load and stability harness (in-process; drives a real gateway)
docs/spec/core.md    the contract (boundaries, events, invariants, endpoints)
docs/decisions.md    every choice the spec left open, and what it costs
docs/stress.md       what broke under load, and what was done about it
docs/upgrading.md    how hosts that run escapementd (or link the crate) move to a new build
packages/sdk-ts      dependency-free TypeScript client + network load test
```

Two data flows, and only two:

- **business → core**: an outbox + idempotent `POST /agents/{id}/deliver` (deduped by
  `delivery.id`).
- **core → business**: nothing is pushed. Business pulls journal entries by `seq`. The
  SSE stream feeds a UI; it is not a delivery channel for logic.

External tool side effects run in business-owned MCP servers. The core journals an
idempotency key before the call and never automatically re-sends it. Journal replay
and rewind do not undo business side effects.

The default tool surface is a single `codemode` tool: the model writes a short
JavaScript program and calls the built-ins and MCP tools from it as `await tools.*`.
Only what the script emits (`text()`, `image()`, `console.log()`, `return`) goes back
to the model, and MCP tools are never projected directly. Scripts run in an embedded
QuickJS sandbox for at most five minutes, with at most 1000 nested calls and 8 in flight;
nested calls execute in parallel. Set `code_mode: false` to restore direct tool calls. See spec §7.1.

## Run it

```sh
cargo build --release
ESCAPEMENT_DATA_DIR=~/.local/share/escapement ./target/release/escapementd
```

```text
escapementd listening on http://127.0.0.1:7411
data dir: /home/you/.local/share/escapement
token file: /home/you/.local/share/escapement/token
```

Data layout:

```text
escapement.db          SQLite (WAL): provider_models, agents, sessions, entries, inbox
token                  bearer token, created once on first start
workspaces/<agent>/    one workspace per agent; the local environment's root
tool-output/<session>/ spilled full tool output (never a source of truth)
```

A round trip, against any OpenAI-compatible gateway:

```sh
TOKEN=$(cat ~/.local/share/escapement/token)
H="Authorization: Bearer $TOKEN"

# 1. freeze one provider model (metadata is fetched here, once)
curl -s -H "$H" -H 'content-type: application/json' \
  -d '{"base_url":"http://127.0.0.1:3425/v1","api_key":"sk-...","model":"gpt-5"}' \
  http://127.0.0.1:7411/provider-models

# 2. create an agent (its session and config events are created with it)
curl -s -H "$H" -H 'content-type: application/json' \
  -d '{"name":"solver","instructions":"You are a solver.","provider_model":1}' \
  http://127.0.0.1:7411/agents

# 3. deliver input; 202 means accepted, not done
curl -s -H "$H" -H 'content-type: application/json' \
  -d '{"inject":"turn","content":[{"type":"text","text":"hello"}]}' \
  http://127.0.0.1:7411/agents/ag_.../deliver

# 4. read facts (or tail them: GET /sessions/se_.../stream)
curl -s -H "$H" "http://127.0.0.1:7411/sessions/se_.../events?from_seq=0"
```

A **turn** is one model request. A **step** is that turn plus all its tool calls. A
**run** is one or more steps. The existing `inject: "turn"` schedules input for a new
run; `inject: "step"` lands after the current tool batch, before the next model request.
`inject: "preempt"` can interrupt a model turn or interruptible tool before steering
the same run. `cancel` stops the run and leaves queued work for the next wake.
After daemon restart, `start` or a new run-opening delivery recovers the journal
before processing the backlog; tool calls are never replayed.

## Embed the HTTP API

Enable the `http` feature on the `escapement` dependency and use Axum 0.8.
Pass an initialized `Arc<Engine<HttpFactory>>` to the same router `escapementd` uses:

```rust
use escapement::http::{Auth, router};

let app = host_router.nest("/escapement", router(engine, Auth::Bearer(token)));
```

Routes are relative to the mount point (for example `/escapement/health`). The router
opens no listener and does not manage the database directory or shutdown. The host
must ensure exclusive ownership of the data directory before clearing stale running
statuses after a restart, as `escapementd` does. Use `Auth::HostManaged` only when the
host protects the mounted API itself; `Auth::Bearer` leaves only health public within
the mount.

## Journal

The journal is the only source of truth. Each completed assistant turn is one durable
`assistant.end` entry (`event.type: "assistant_finished"`) carrying its text, reasoning and
tool calls together; streamed deltas are never journaled. `/events` and `/stream` read that
sequence, while `GET /sessions/{id}/live` sends temporary frames without SSE IDs; after a
`gap` or a reconnect, reconcile with durable events. A crash before settlement may lose
partial text, not the recorded start of the attempt. The journal compacts between settled
model steps, including inside a long run; a failed summary never replaces existing context.
Control is uniform: `step`, `preempt` and rewind all work. `step`/`preempt` require an open
run (otherwise 409) and are rejected rather than carried into the next run. Rewind truncates
the journal, so `seq` is a position, not an identity: after a head shrink, resume by
re-reading `/events` or `/stream`. Use `POST /agents/{id}/steer` with
`{run, id?, content, source?}` to guide a specific active run (`run` is its `run.start`
sequence); it is an alias for `deliver {inject:"step"}`. A new steer for an ended run
conflicts; an accepted but unapplied steer is rejected in the journal if that run is
cancelled or interrupted. `POST /agents` accepts an optional client `id`
(`ag_[A-Za-z0-9_-]{1,56}`); repeating the request returns the original agent with
`created: false` (200) and the same session instead of forking history. There is exactly
one format (`format_version: 2`): journals
written by older format-1 daemons are refused on open, and older daemons cannot replay this
one. Back up or export old sessions before upgrading.

## TypeScript client

`packages/sdk-ts` is a dependency-free client: agents, delivery, journal reads, and an SSE
tail. It holds no state of its own — the runtime is the state holder, so the client only
shapes requests and parses responses.

```ts
import { Escapement } from "@escapement/sdk";

const client = new Escapement({ token });
const agent = await client.createAgent({ name: "solver", instructions: "…", provider_model: 1 });
const ack = await client.deliver(agent.id, {
  inject: "turn",
  content: [{ type: "text", text: "hello" }],
});

// wait on journal facts, not on the 202
const { value } = await client.waitFor(agent.session.id, agent.session.last_seq + 1, (entry) =>
  entry.kind === "run.end" ? entry : undefined,
);

for await (const entry of client.stream(agent.session.id, { fromSeq: 0 })) {
  if (entry.event.type === "tool_end") {
    console.log(entry.event.call, entry.event.status);
  }
}
```

`bun run typecheck` checks it; `bun run smoke` exercises it against a running daemon
(`ESCAPEMENT_TOKEN`, optional `ESCAPEMENT_SMOKE_DELIVER=1` to deliver a real turn).

The SDK exports `EventEntry` (also named `Entry`) and `Event` from the generated
contract for both `/events` and SSE frames. Narrow on `entry.event.type`; `entry.kind`
remains the dotted label used to filter events. After changing Rust event types, run
`bun install --frozen-lockfile` and `bun run generate:events` in `packages/sdk-ts`.
Commit both the generated JSON Schema and TypeScript. CI runs
`bun run generate:events --check` to detect drift.

### Session tools and prompts

Register a business-owned Streamable HTTP MCP server for one session:

```ts
const agent = await client.createAgent({
  name: "ticket-assistant",
  provider_model: 1,
  instructions: "You are a ticket assistant.",
  compaction_prompt: "Keep ticket IDs, user commitments, and open items.",
  mcp_servers: {
    tickets: {
      transport: "streamable_http",
      url: "https://tools.example.com/mcp",
      allowed_tools: ["lookup"],
    },
  },
});

await client.patchAgent(agent.id, {
  instructions: "Confirm before changing a ticket.",
  compaction_prompt: null, // reset to the default
  mcp_servers: {},         // remove MCP servers; keep built-in tools
});
```

Changes are atomic and only accepted when that session is idle. Omitting a field leaves it
alone; sending `mcp_servers` replaces the whole map and rediscovers the selected tools. The
journal holds the resulting catalog, so reconnecting or restarting does not change what the
model sees. MCP server implementations need only the standard MCP protocol. See
[the session format](docs/spec/core.md#74-会话级-mcp) for routing, bearer-token references,
and idempotency metadata. MCP stdio is planned, not implemented.

## Status

Done: journal + invariants, compile, SQLite store, run loop, steering, cancellation,
crash recovery, compaction (automatic and on request), rewind to a checkpoint, image
normalization at ingress, the four tools (`read/write/edit/bash`, pi parameter names), the
local and docker environments,
HTTP + SSE, spill retention and `purge_session`, session-scoped MCP registration, and
tests for the journal, loop, HTTP MCP transport, and Docker (skipped if no image is
available).

Under load ([`docs/stress.md`](docs/stress.md)): 24 concurrent agents, 240 turns, zero
failures; SIGKILL mid-tool recovered from the journal alone; 20 concurrent deliveries with
one id collapse to one; and a 300k-context session that read a real 22 MB source tree until
it compacted at 299k and came back down to 34k. Four real bugs were found that way (a
quadratic replay, a runner spin that starved the daemon, a non-atomic idempotency gate, and
a compaction trigger that lagged a turn) — all fixed, with regression tests.

Audited by four independent read-only reviewers (invariants, concurrency, simplicity,
contract, security) at the end: that pass added the compaction-shape invariants (a summary
must be produced by a real `compact` run, a floor may only land on a `user.message`), made
`cancel` stick instead of re-running the queue, repaired the crash window between `inject`
and `run.start`, kept history readable after `DELETE /agents/{id}`, added a single-instance
lock on the data directory, and removed ~130 lines of unreachable API.

Not done, on purpose: async tools, blobs, agent-to-agent messaging, remote environments,
Postgres, prompt caching — see spec §13 for the trigger that would un-defer each one.
