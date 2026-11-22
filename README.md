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
- an interrupted assistant keeps its text and drops its reasoning and tool calls, because
  a half-streamed tool call is not a fact you can act on.

## Shape

```text
crates/escapement    library: session, journal, compile, store, tools, environment, engine
crates/escapementd   daemon: HTTP + SSE over the engine
crates/stress        load and stability harness (in-process; drives a real gateway)
docs/spec/core.md    the contract (boundaries, events, invariants, endpoints)
docs/decisions.md    every choice the spec left open, and what it costs
docs/stress.md       what broke under load, and what was done about it
packages/sdk-ts      dependency-free TypeScript client + network load test
```

Two data flows, and only two:

- **business → core**: an outbox + idempotent `POST /agents/{id}/deliver` (deduped by
  `delivery.id`).
- **core → business**: nothing is pushed. Business pulls journal entries by `seq`. The
  SSE stream feeds a UI; it is not a delivery channel for logic.

Tool side effects run in the business process, not here, and carry a core-computed
`idempotency_key = sha256(session_id, call_seq, call_index)` so a retry after a crash is
safe on their side.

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

`inject` is `turn`, `step` or `preempt`: a turn opens a run, a step lands before the next
request, a preempt also lands at the next turn boundary. `cancel` is separate, because
stopping is not the same as inserting.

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
  console.log(entry.seq, entry.kind);
}
```

`bun run typecheck` checks it; `bun run smoke` exercises it against a running daemon
(`ESCAPEMENT_TOKEN`, optional `ESCAPEMENT_SMOKE_DELIVER=1` to deliver a real turn).

## Status

Done: journal + invariants, compile, SQLite store, run loop, steering, cancellation,
crash recovery, compaction (automatic and on request), rewind to a checkpoint, image
normalization at ingress, the four tools (`read/write/edit/bash`, pi parameter names), the
local and docker environments,
HTTP + SSE, spill retention and `purge_session`, 74 tests (including docker ones that
skip when no image is available), and an end-to-end run against a real gateway.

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
