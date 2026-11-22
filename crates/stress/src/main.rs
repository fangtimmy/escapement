//! Stress and stability harness for the runtime.
//!
//! It drives the real engine against a real OpenAI-compatible gateway (deepseek by default),
//! because the interesting failures — provider latency, reasoning streams, cancellation racing
//! a tool, thirty turns of history — do not happen against a mock.
//!
//! Phases:
//!
//! * `synthetic`   — no network: replay cost against journals of 100 / 1k / 5k / 20k entries.
//! * `concurrency` — many agents, several turns each, all in flight at once.
//! * `long`        — one agent, many turns: journal growth, latency drift, replay cost.
//! * `compaction`  — a model row with a small context window so real summaries are produced.
//! * `storm`       — deliver a long command and cancel it at random offsets, repeatedly.
//! * `durability`  — reopen the database cold, replay every session, check integrity.
//!
//! Every phase ends by replaying the sessions it touched: a run that "succeeded" but left a
//! journal that cannot be reopened is a failure, and this is the only place that shows it.
//!
//! Run with:
//!
//! ```text
//! ESCAPEMENT_STRESS_API_KEY=… cargo run --release -p escapement-stress -- \
//!     --data-dir /tmp/esc-stress --out /tmp/report.json
//! ```

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use escapement::provider::ModelInfo;
use escapement::runtime::{CreateAgent, Delivery, Engine, HttpFactory, now};
use escapement::session::{
    COMPILE_VERSION, Capabilities, Content, Event, FORMAT_VERSION, Finish, Inject, Outcome,
    Purpose, RequestSnapshot, ResponseMeta, Session, compile,
};
use escapement::store::{AgentRow, Store};
use escapement::{Error, Limits, Result};
use serde_json::{Value, json};

// ----------------------------------------------------------------------------- options

struct Options {
    data_dir: PathBuf,
    base_url: String,
    api_key: String,
    model: String,
    agents: usize,
    turns: usize,
    /// Source tree the `bigctx` phase reads from.
    project: String,
    out: Option<PathBuf>,
    phases: Vec<String>,
}

impl Options {
    fn parse() -> Options {
        let mut options = Options {
            data_dir: std::env::temp_dir().join("escapement-stress"),
            base_url: std::env::var("ESCAPEMENT_STRESS_BASE_URL")
                .unwrap_or_else(|_| "http://127.0.0.1:3425/v1".into()),
            api_key: std::env::var("ESCAPEMENT_STRESS_API_KEY").unwrap_or_default(),
            model: std::env::var("ESCAPEMENT_STRESS_MODEL")
                .unwrap_or_else(|_| "chainreactors/deepseek-v4.1-flash".into()),
            agents: 8,
            turns: 6,
            project: std::env::var("ESCAPEMENT_STRESS_PROJECT").unwrap_or_else(|_| {
                "/home/timmy/.bun/install/global/node_modules/@earendil-works/pi-coding-agent/dist"
                    .into()
            }),
            out: None,
            phases: Vec::new(),
        };
        let args: Vec<String> = std::env::args().skip(1).collect();
        let mut index = 0;
        while index < args.len() {
            let arg = &args[index];
            match arg.as_str() {
                "--data-dir" => {
                    index += 1;
                    options.data_dir = PathBuf::from(&args[index]);
                }
                "--base-url" => {
                    index += 1;
                    options.base_url = args[index].clone();
                }
                "--api-key" => {
                    index += 1;
                    options.api_key = args[index].clone();
                }
                "--model" => {
                    index += 1;
                    options.model = args[index].clone();
                }
                "--agents" => {
                    index += 1;
                    options.agents = args[index].parse().expect("--agents");
                }
                "--project" => {
                    index += 1;
                    options.project = args[index].clone();
                }
                "--turns" => {
                    index += 1;
                    options.turns = args[index].parse().expect("--turns");
                }
                "--out" => {
                    index += 1;
                    options.out = Some(PathBuf::from(&args[index]));
                }
                phase if !phase.starts_with('-') => options.phases.push(phase.to_string()),
                other => panic!("unknown argument {other}"),
            }
            index += 1;
        }
        if options.phases.is_empty() {
            options.phases = vec![
                "synthetic".into(),
                "concurrency".into(),
                "long".into(),
                "compaction".into(),
                "storm".into(),
                "durability".into(),
            ];
        }
        if options.api_key.is_empty() && options.wants_network() {
            panic!("set ESCAPEMENT_STRESS_API_KEY (or --api-key)");
        }
        options
    }

    fn wants(&self, phase: &str) -> bool {
        self.phases.iter().any(|wanted| wanted == phase)
    }

    fn wants_network(&self) -> bool {
        self.phases.iter().any(|phase| phase != "synthetic")
    }
}

// ------------------------------------------------------------------------------- stats

#[derive(Default)]
struct Samples(Vec<f64>);

impl Samples {
    fn push(&mut self, value: f64) {
        self.0.push(value);
    }

    fn merge(&mut self, other: Samples) {
        self.0.extend(other.0);
    }

    fn len(&self) -> usize {
        self.0.len()
    }

    fn summary(&self) -> Value {
        if self.0.is_empty() {
            return json!(null);
        }
        let mut values = self.0.clone();
        values.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let at = |p: f64| {
            let index = ((values.len() - 1) as f64 * p).round() as usize;
            values[index]
        };
        let sum: f64 = values.iter().sum();
        json!({
            "count": values.len(),
            "mean_ms": round(sum / values.len() as f64),
            "p50_ms": round(at(0.50)),
            "p95_ms": round(at(0.95)),
            "max_ms": round(values[values.len() - 1]),
        })
    }
}

fn round(value: f64) -> f64 {
    (value * 10.0).round() / 10.0
}

// ----------------------------------------------------------------------------- helpers

fn provider_row(
    store: &Store,
    base_url: &str,
    api_key: &str,
    model: &str,
    context_window: u32,
    tag: &str,
) -> i64 {
    // One row per (model, shape): the phases need the same model with a different context
    // window, and rows are immutable, so the difference has to live in the metadata.
    let metadata = json!({
        "id": model,
        "context_window": context_window,
        "max_output_tokens": 2048,
        "reasoning": true,
        "tool_call": true,
        "modalities": { "input": ["text", "image"] },
        "pricing": { "prompt": "0.0000002", "completion": "0.0000008" },
        "escapement_stress": { "tag": tag },
    });
    let hash = escapement::provider::snapshot_hash(base_url, api_key, model, &metadata);
    store
        .upsert_provider_model(base_url, api_key, model, &metadata, &hash, &now())
        .expect("provider model")
}

async fn make_agent(
    engine: &Engine<HttpFactory>,
    name: &str,
    provider_model: i64,
    instructions: &str,
) -> AgentRow {
    engine
        .create_agent(CreateAgent {
            name: name.into(),
            instructions: instructions.into(),
            provider_model,
            reasoning: None,
            tools: None,
            mcp_servers: Default::default(),
            compaction_prompt: None,
            cwd: None,
            environment: None,
        })
        .await
        .expect("create agent")
}

/// One delivery + one run, measured. Returns the wall time and the new head seq.
async fn turn(
    engine: &Arc<Engine<HttpFactory>>,
    agent: &str,
    text: &str,
) -> Result<(Duration, u64)> {
    let session_id = engine.agent(agent)?.session_id;
    let start = Instant::now();
    engine.deliver(
        agent,
        Delivery {
            id: None,
            inject: Inject::Turn,
            content: vec![Content::text(text)],
            source: Some("stress".into()),
        },
    )?;
    engine.run(agent).await?;
    let elapsed = start.elapsed();
    let head = engine.store().last_seq(&session_id)?;
    Ok((elapsed, head))
}

/// Replay a session and project it. If this fails the journal is no longer a fact.
fn verify(engine: &Engine<HttpFactory>, agent: &str) -> Result<()> {
    let session = engine.load(agent)?;
    if !session.state().is_boundary() {
        return Err(Error::InvalidArgument(
            "session is not at a turn/run boundary".into(),
        ));
    }
    let provider_model = session
        .state()
        .provider_model_id()
        .ok_or_else(|| Error::InvalidArgument("session has no provider model".into()))?;
    let metadata = engine
        .store()
        .get_provider_model(provider_model)?
        .ok_or(Error::NotFound)?
        .metadata;
    let info = ModelInfo::from_metadata(&metadata);
    compile(
        session.entries(),
        session.state(),
        info.capabilities,
        info.max_output_tokens,
        &Limits::default(),
    )?;
    Ok(())
}

fn entry_kinds(engine: &Engine<HttpFactory>, agent: &str) -> BTreeMap<String, usize> {
    let mut counts = BTreeMap::new();
    if let Ok(session) = engine.load(agent) {
        for entry in session.entries() {
            *counts.entry(entry.event.kind().to_string()).or_insert(0) += 1;
        }
    }
    counts
}

fn db_sizes(data_dir: &Path) -> Value {
    let size = |name: &str| {
        std::fs::metadata(data_dir.join(name))
            .map(|metadata| metadata.len())
            .unwrap_or(0)
    };
    json!({
        "db_bytes": size("escapement.db"),
        "wal_bytes": size("escapement.db-wal"),
        "shm_bytes": size("escapement.db-shm"),
    })
}

// ------------------------------------------------------------------------------ phases

/// Replay cost as a journal grows. No network: this isolates the one O(history) path a
/// caller pays on every delivery, since `Engine::deliver` replays the session to detect
/// duplicate delivery ids.
fn synthetic(data_dir: &Path, report: &mut Value) {
    // Fresh journals each run: this phase measures replay, not accumulation.
    for suffix in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(data_dir.join(format!("synthetic.db{suffix}")));
    }
    let store = Store::open(data_dir.join("synthetic.db")).expect("store");
    let limits = Limits::default();
    let mut scaling = Vec::new();

    for target in [100usize, 1_000, 5_000, 20_000] {
        let session_id = format!("se_synth_{target}");
        let at = now();
        let mut session =
            Session::create(&session_id, "/tmp", &at, limits.clone()).expect("create");
        store
            .insert_session(
                &session_id,
                &format!("ag_synth_{target}"),
                FORMAT_VERSION,
                &at,
            )
            .expect("session row");
        for event in [
            Event::ProviderModelChanged { provider_model: 1 },
            Event::ReasoningChanged { effort: None },
            Event::InstructionsChanged {
                text: "be brief".into(),
            },
            Event::ToolsChanged {
                mcp_servers: Default::default(),
                tools: vec![],
            },
        ] {
            session.append(event, at.clone()).expect("config");
        }
        let config = session.state().config().expect("config refs");

        while session.entries().len() < target {
            let user = session
                .append(
                    Event::UserMessage {
                        content: vec![Content::text("synthetic turn")],
                        source: None,
                        delivery: None,
                    },
                    at.clone(),
                )
                .expect("user");
            let run = session
                .append(Event::RunStart { compact: false }, at.clone())
                .expect("run start");
            let assistant = session
                .append(
                    Event::AssistantStart {
                        run,
                        purpose: Purpose::Reply,
                        context: user,
                        config,
                        request: RequestSnapshot {
                            compile_version: COMPILE_VERSION,
                            provider_model: 1,
                            max_output_tokens: 1024,
                            context_window: 100_000,
                            capabilities: Capabilities {
                                tools: false,
                                images: false,
                                reasoning: false,
                            },
                        },
                    },
                    at.clone(),
                )
                .expect("assistant start");
            for _ in 0..40 {
                session
                    .append(
                        Event::AssistantDelta {
                            assistant,
                            text: "padding padding padding".into(),
                        },
                        at.clone(),
                    )
                    .expect("delta");
            }
            session
                .append(
                    Event::AssistantEnd {
                        assistant,
                        status: Outcome::Completed,
                        finish: Some(Finish::Stop),
                        calls: vec![],
                        response: ResponseMeta::default(),
                        elapsed_ms: None,
                    },
                    at.clone(),
                )
                .expect("assistant end");
            session
                .append(
                    Event::RunEnd {
                        run,
                        status: Outcome::Completed,
                        elapsed_ms: None,
                    },
                    at.clone(),
                )
                .expect("run end");
        }
        for entry in session.entries() {
            store.append_entry(&session_id, entry).expect("append");
        }

        let entries = session.entries().len();
        let mut samples = Samples::default();
        for _ in 0..5 {
            let start = Instant::now();
            let stored = store.all_entries(&session_id).expect("read");
            let replayed = Session::open(&session_id, stored, limits.clone()).expect("open");
            samples.push(start.elapsed().as_secs_f64() * 1000.0);
            std::hint::black_box(replayed.last_seq());
        }
        scaling.push(json!({
            "entries": entries,
            "replay_ms": samples.summary(),
        }));
        println!(
            "synthetic: {entries} entries replayed in {:?}",
            samples.summary()
        );
    }
    report["synthetic"] = json!({ "replay_scaling": scaling });
}

/// Many agents, several turns each, concurrently.
async fn concurrency(options: &Options, engine: &Arc<Engine<HttpFactory>>, report: &mut Value) {
    let provider = provider_row(
        engine.store(),
        &options.base_url,
        &options.api_key,
        &options.model,
        300_000,
        "wide",
    );
    let prompts = [
        "In one short sentence: what does an append-only journal buy you?",
        "In one short sentence: why is a tool call a journal fact rather than a side effect?",
        "Answer with a single digit: how many states does an effect have (None/Applied/Unknown)?",
        "In one short sentence: what should happen to a half-streamed tool call after a crash?",
        "In one short sentence: why must a summary never be written on a failed compaction?",
        "Answer in three words: what does 202 Accepted mean here?",
    ];

    let started = Instant::now();
    let mut tasks = Vec::new();
    for index in 0..options.agents {
        let engine = engine.clone();
        let turns = options.turns;
        tasks.push(tokio::spawn(async move {
            let agent = make_agent(
                &engine,
                &format!("conc-{index}"),
                provider,
                "Be terse. Answer in one line.",
            )
            .await;
            let mut samples = Samples::default();
            let mut failures = Vec::new();
            for turn_index in 0..turns {
                let prompt = format!(
                    "{} (agent {index}, turn {turn_index})",
                    prompts[turn_index % prompts.len()]
                );
                match turn(&engine, &agent.id, &prompt).await {
                    Ok((elapsed, _)) => samples.push(elapsed.as_secs_f64() * 1000.0),
                    Err(error) => {
                        failures.push(error.to_string());
                        break;
                    }
                }
            }
            let verified = verify(&engine, &agent.id).map_err(|error| error.to_string());
            (agent.id, samples, failures, verified)
        }));
    }

    let mut samples = Samples::default();
    let mut failures = Vec::new();
    let mut replay_failures = Vec::new();
    let mut agents = 0;
    for task in tasks {
        let (agent, agent_samples, agent_failures, verified) = task.await.expect("join");
        samples.merge(agent_samples);
        failures.extend(agent_failures);
        if let Err(error) = verified {
            replay_failures.push(format!("{agent}: {error}"));
        }
        agents += 1;
    }
    let wall = started.elapsed().as_secs_f64();
    report["concurrency"] = json!({
        "agents": options.agents,
        "turns_each": options.turns,
        "turns_done": samples.len(),
        "wall_s": round(wall),
        "turns_per_s": round(samples.len() as f64 / wall),
        "turn_latency": samples.summary(),
        "failures": failures,
        "replay_failures": replay_failures,
        "agents_used": agents,
        "model": options.model,
    });
    println!(
        "concurrency: {} agents x {} turns in {:.1}s, {} failures, {} replay failures",
        options.agents,
        options.turns,
        wall,
        failures.len(),
        replay_failures.len()
    );
}

/// One agent, many turns: latency drift and journal growth.
async fn long(options: &Options, engine: &Arc<Engine<HttpFactory>>, report: &mut Value) {
    let provider = provider_row(
        engine.store(),
        &options.base_url,
        &options.api_key,
        &options.model,
        300_000,
        "long",
    );
    let agent = make_agent(
        engine,
        "long-runner",
        provider,
        "Be terse. You are in a stability test; answer in one or two lines.",
    )
    .await;
    let mut samples = Samples::default();
    let mut replay = Samples::default();
    let mut failures = Vec::new();
    let mut growth = Vec::new();

    for index in 0..options.turns {
        let prompt = format!(
            "Turn {index}: give me one distinct sentence about write-ahead logging. Do not repeat earlier turns."
        );
        match turn(engine, &agent.id, &prompt).await {
            Ok((elapsed, head)) => {
                samples.push(elapsed.as_secs_f64() * 1000.0);
                growth.push(json!({ "turn": index, "last_seq": head }));
            }
            Err(error) => {
                failures.push(format!("turn {index}: {error}"));
                break;
            }
        }
        // What `deliver` pays on every call: a full replay of the session.
        let start = Instant::now();
        if engine.load(&agent.id).is_ok() {
            replay.push(start.elapsed().as_secs_f64() * 1000.0);
        }
    }

    let counts = entry_kinds(engine, &agent.id);
    let verified = verify(engine, &agent.id);
    report["long"] = json!({
        "turns": options.turns,
        "journal": growth,
        "entry_kinds": counts,
        "turn_latency": samples.summary(),
        "replay_ms": replay.summary(),
        "failures": failures,
        "replay_ok": verified.is_ok(),
        "replay_error": verified.err().map(|error| error.to_string()),
    });
    println!(
        "long: {} turns, entries {:?}, p50 {:?}, replay p50 {:?}",
        samples.len(),
        counts.values().sum::<usize>(),
        samples.summary()["p50_ms"],
        replay.summary()["p50_ms"]
    );
}

/// Force compaction with deliberately small budgets.
async fn compaction(options: &Options, store: &Arc<Store>, report: &mut Value) {
    // The trigger needs the conversation to exceed `keep_recent_tokens`: with the default
    // 20k there would be nothing to summarise until a session is enormous and expensive, so
    // the phase runs a second engine with tight budgets instead of a huge bill.
    let limits = Limits {
        reserve_tokens: 500,
        keep_recent_tokens: 800,
        ..Limits::default()
    };
    let engine = Arc::new(Engine::with_store(
        store.clone(),
        HttpFactory,
        limits.clone(),
        &options.data_dir,
    ));
    let provider = provider_row(
        store,
        &options.base_url,
        &options.api_key,
        &options.model,
        4_000,
        "narrow",
    );
    let agent = make_agent(
        &engine,
        "compactor",
        provider,
        "Be terse. Answer in two or three sentences.",
    )
    .await;

    let mut failures = Vec::new();
    let mut turns = Vec::new();
    let filler = "Unrelated detail for the record: ".to_owned()
        + &"lorem ipsum dolor sit amet consectetur ".repeat(20);
    for index in 0..options.turns {
        let prompt = format!(
            "Turn {index}. {filler} Now answer in one sentence: what is invariant {index}?"
        );
        match turn(&engine, &agent.id, &prompt).await {
            Ok((elapsed, head)) => {
                let session = engine.load(&agent.id).expect("load");
                turns.push(json!({
                    "turn": index,
                    "ms": round(elapsed.as_secs_f64() * 1000.0),
                    "last_seq": head,
                    "floor": session.state().floor(),
                    "compactions": session.state().latest_compaction().is_some(),
                    "summary_chars": session.state().latest_compaction().map(|info| info.summary.len()),
                }));
            }
            Err(error) => {
                failures.push(format!("turn {index}: {error}"));
                break;
            }
        }
    }

    let verified = verify(&engine, &agent.id);
    let session = engine.load(&agent.id).expect("load");
    let compactions: Vec<Value> = session
        .entries()
        .iter()
        .filter_map(|entry| match &entry.event {
            Event::CompactionEnd {
                status,
                summary,
                elapsed_ms,
                ..
            } => Some(json!({
                "status": status,
                "elapsed_ms": elapsed_ms,
                "summary_chars": summary.as_ref().map(|text| text.chars().count()),
                "summary_head": summary.as_ref().map(|text| text.chars().take(80).collect::<String>()),
            })),
            _ => None,
        })
        .collect();
    report["compaction"] = json!({
        "context_window": 4_000,
        "reserve_tokens": 500,
        "keep_recent_tokens": 800,
        "turns": turns,
        "compaction_events": compactions,
        "final_floor": session.state().floor(),
        "failures": failures,
        "replay_ok": verified.is_ok(),
        "replay_error": verified.err().map(|error| error.to_string()),
    });
    println!(
        "compaction: {} events, floor {}, turns {}",
        compactions.len(),
        session.state().floor(),
        turns.len()
    );
}

/// Deliver a slow command and cancel it at a random offset, repeatedly.
async fn storm(options: &Options, engine: &Arc<Engine<HttpFactory>>, report: &mut Value) {
    let provider = provider_row(
        engine.store(),
        &options.base_url,
        &options.api_key,
        &options.model,
        300_000,
        "storm",
    );
    let rounds = 3;
    let started = Instant::now();
    let mut tasks = Vec::new();
    for index in 0..options.agents.min(6) {
        let engine = engine.clone();
        tasks.push(tokio::spawn(async move {
            let agent = make_agent(
                &engine,
                &format!("storm-{index}"),
                provider,
                "Be terse. Use bash when asked.",
            )
            .await;
            let mut cancellations = 0;
            let mut recoveries = 0;
            let mut failures = Vec::new();
            for round in 0..rounds {
                let prompt = format!(
                    "Round {round}: use bash to run `sleep 20 && echo finished`, then report."
                );
                let runner = engine.clone();
                let agent_id = agent.id.clone();
                let run = tokio::spawn(async move {
                    let delivered = runner.deliver(
                        &agent_id,
                        Delivery {
                            id: None,
                            inject: Inject::Turn,
                            content: vec![Content::text(prompt)],
                            source: Some("storm".into()),
                        },
                    );
                    if let Err(error) = delivered {
                        return Err(error.to_string());
                    }
                    runner
                        .run(&agent_id)
                        .await
                        .map_err(|error| error.to_string())
                });

                let offset = 1_500 + (index as u64 * 400 + round as u64 * 300);
                tokio::time::sleep(Duration::from_millis(offset)).await;
                engine.cancel(&agent.id);
                match run.await.expect("join") {
                    Ok(()) => cancellations += 1,
                    Err(error) if error.contains("cancel") || error.contains("interrupt") => {
                        cancellations += 1;
                    }
                    Err(error) => failures.push(error),
                }
                // The agent must be usable immediately afterwards.
                match turn(&engine, &agent.id, "Say ok.").await {
                    Ok(_) => recoveries += 1,
                    Err(error) => failures.push(format!("recovery after round {round}: {error}")),
                }
            }
            let verified = verify(&engine, &agent.id).map_err(|error| error.to_string());
            (agent.id, cancellations, recoveries, failures, verified)
        }));
    }

    let mut cancellations = 0;
    let mut recoveries = 0;
    let mut failures = Vec::new();
    let mut replay_failures = Vec::new();
    let mut effects: BTreeMap<String, usize> = BTreeMap::new();
    for task in tasks {
        let (agent, agent_cancellations, agent_recoveries, agent_failures, verified) =
            task.await.expect("join");
        cancellations += agent_cancellations;
        recoveries += agent_recoveries;
        failures.extend(agent_failures);
        if let Err(error) = verified {
            replay_failures.push(format!("{agent}: {error}"));
        }
        if let Ok(session) = engine.load(&agent) {
            for entry in session.entries() {
                if let Event::ToolEnd { effect, .. } = &entry.event {
                    *effects.entry(format!("{effect:?}")).or_insert(0) += 1;
                }
            }
        }
    }
    report["storm"] = json!({
        "agents": options.agents.min(6),
        "rounds": rounds,
        "wall_s": round(started.elapsed().as_secs_f64()),
        "cancellations": cancellations,
        "recoveries": recoveries,
        "tool_effects": effects,
        "failures": failures,
        "replay_failures": replay_failures,
    });
    println!(
        "storm: {} cancellations, {} recoveries, {} failures",
        cancellations,
        recoveries,
        failures.len()
    );
}

/// Cold start: reopen the database, replay everything, check integrity.
fn durability(data_dir: &Path, report: &mut Value) {
    let started = Instant::now();
    let reopened = Store::open(data_dir.join("escapement.db")).expect("reopen store");
    let (agents, _) = reopened.list_agents(None, 200, None).expect("list agents");
    let mut replay = Vec::new();
    let mut failures = Vec::new();
    let mut total_entries = 0usize;
    for agent in &agents {
        let entries = reopened.all_entries(&agent.session_id).unwrap_or_default();
        total_entries += entries.len();
        match Session::open(&agent.session_id, entries, Limits::default()) {
            Ok(session) => replay.push(json!({
                "agent": agent.id,
                "status": agent.status,
                "entries": session.entries().len(),
                "boundary": session.state().is_boundary(),
                "compacted": session.state().latest_compaction().is_some(),
            })),
            Err(error) => failures.push(format!("{}: {error}", agent.id)),
        }
    }
    let integrity = reopened.integrity_check().unwrap_or(false);
    let stuck: Vec<&str> = agents
        .iter()
        .filter(|agent| agent.status == "running")
        .map(|agent| agent.id.as_str())
        .collect();
    report["durability"] = json!({
        "agents": agents.len(),
        "entries": total_entries,
        "replay_ms": round(started.elapsed().as_secs_f64() * 1000.0),
        "integrity_ok": integrity,
        "agents_left_running": stuck,
        "replay": replay,
        "failures": failures,
    });
    println!(
        "durability: {} agents, {} entries, integrity {}, replay failures {}, left running {}",
        agents.len(),
        total_entries,
        integrity,
        failures.len(),
        stuck.len()
    );
}

/// One agent reads a real source tree until the context window is under real pressure.
///
/// The other phases run on prompts of a few hundred tokens; this one is the only place where
/// 300k of context, the summariser, and the provider's own limits interact. Each turn makes
/// the model `read` one large file, so context grows in 50 KiB steps until compaction fires.
async fn bigctx(options: &Options, engine: &Arc<Engine<HttpFactory>>, report: &mut Value) {
    let provider = escapement::runtime::resolve_provider_model(
        engine.store(),
        &options.base_url,
        &options.api_key,
        &options.model,
    )
    .await
    .expect("resolve provider model");
    let metadata = engine
        .store()
        .get_provider_model(provider)
        .expect("row")
        .expect("row")
        .metadata;
    let info = ModelInfo::from_metadata(&metadata);

    let files = big_files(Path::new(&options.project), 2_000);
    if files.is_empty() {
        report["bigctx"] = json!({ "error": "no large files under --project" });
        return;
    }
    println!(
        "bigctx: {} files >= 20 KiB under {} (largest {} KiB), window {}",
        files.len(),
        options.project,
        files.first().map(|(size, _)| size / 1024).unwrap_or(0),
        info.context_window
    );

    let existing = match engine.store().list_agents(None, 200, None) {
        Ok((agents, _)) => agents.into_iter().find(|agent| agent.name == "bigctx"),
        Err(_) => None,
    };
    let agent = if let Some(agent) = existing {
        agent
    } else {
        engine
            .create_agent(CreateAgent {
                name: "bigctx".into(),
                instructions: "You read source code. Answer every request in at most two \
                               sentences. Never write, edit, or run commands."
                    .into(),
                provider_model: provider,
                reasoning: None,
                tools: None,
                mcp_servers: Default::default(),
                compaction_prompt: None,
                cwd: Some(options.project.clone()),
                environment: None,
            })
            .await
            .expect("create agent")
    };

    // Files already read are facts in the journal, so a second invocation continues the same
    // session instead of starting over: the interesting state (200k of context) is expensive
    // to build and cheap to keep.
    let already_read = read_paths(engine, &agent.id);
    let files: Vec<(u64, String)> = files
        .into_iter()
        .filter(|(_, path)| !already_read.contains(path))
        .collect();
    println!("bigctx: {} files left to read in this session", files.len());

    let mut turns = Vec::new();
    let mut failures = Vec::new();
    let mut total_prompt_tokens = 0u64;
    // Three files per turn: one `read` adds at most 50 KiB, so a one-file turn moves the
    // needle by ~15k tokens at best and the cheapest way to reach real context pressure is
    // batching real reads rather than padding with synthetic text.
    let batches: Vec<Vec<(u64, String)>> = files
        .chunks(3)
        .take(options.turns)
        .map(|chunk| chunk.to_vec())
        .collect();
    for (index, batch) in batches.iter().enumerate() {
        let list = batch
            .iter()
            .map(|(_, path)| format!("- {path}"))
            .collect::<Vec<_>>()
            .join("\n");
        let prompt = format!(
            "Read each of these files with the read tool:\n{list}\nThen give one short sentence \
             per file describing what it is for."
        );
        let session_before = engine.load(&agent.id).expect("load");
        let compactions_before = session_before
            .entries()
            .iter()
            .filter(|entry| matches!(entry.event, Event::CompactionEnd { .. }))
            .count();
        let started = Instant::now();
        let result = turn(engine, &agent.id, &prompt).await;
        let elapsed = started.elapsed();
        match result {
            Ok(_) => {}
            Err(error) => {
                failures.push(format!(
                    "turn {index} ({} files: {}): {error}",
                    batch.len(),
                    batch[0].1
                ));
                break;
            }
        }
        let session = engine.load(&agent.id).expect("load");
        let (prompt_tokens, output_tokens) = last_usage(&session);
        total_prompt_tokens += prompt_tokens;
        let compactions = session
            .entries()
            .iter()
            .filter(|entry| matches!(entry.event, Event::CompactionEnd { .. }))
            .count();
        let summary_chars = session
            .state()
            .latest_compaction()
            .map(|info| info.summary.chars().count());
        turns.push(json!({
            "turn": index,
            "files": batch.iter().map(|(_, path)| path.clone()).collect::<Vec<_>>(),
            "file_bytes": batch.iter().map(|(size, _)| size).sum::<u64>(),
            "ms": round(elapsed.as_secs_f64() * 1000.0),
            "prompt_tokens": prompt_tokens,
            "output_tokens": output_tokens,
            "context_tokens": escapement::session::context_tokens(session.entries(), session.state().floor()),
            "entries": session.entries().len(),
            "floor": session.state().floor(),
            "compactions": compactions,
            "compacted_this_turn": compactions > compactions_before,
            "summary_chars": summary_chars,
        }));
        println!(
            "  turn {index}: {prompt_tokens} prompt tokens, floor {}, compactions {compactions}, {:.1}s",
            session.state().floor(),
            elapsed.as_secs_f64()
        );
        // One extra turn after the first compaction, to prove the loop still works with a
        // summary in the request instead of the raw history.
        if compactions > 0 && index + 1 < options.turns {
            let follow = "In one sentence: what did you read first, and did it get summarised?";
            let _ = turn(engine, &agent.id, follow).await;
        }
    }

    let session = engine.load(&agent.id).expect("load");
    let verified = verify(engine, &agent.id);
    let compactions: Vec<Value> = session
        .entries()
        .iter()
        .filter_map(|entry| match &entry.event {
            Event::CompactionEnd {
                status, summary, ..
            } => Some(json!({
                "status": status,
                "summary_chars": summary.as_ref().map(|text| text.chars().count()),
            })),
            _ => None,
        })
        .collect();
    report["bigctx"] = json!({
        "project": options.project,
        "context_window": info.context_window,
        "max_output_tokens": info.max_output_tokens,
        "turns": turns,
        "total_prompt_tokens": total_prompt_tokens,
        "compaction_events": compactions,
        "final_floor": session.state().floor(),
        "final_prompt_tokens": last_usage(&session).0,
        "failures": failures,
        "replay_ok": verified.is_ok(),
        "replay_error": verified.err().map(|error| error.to_string()),
    });
    println!(
        "bigctx: {} turns, {} compactions, final floor {}, prompt tokens total {}",
        turns.len(),
        compactions.len(),
        session.state().floor(),
        total_prompt_tokens
    );
}

/// Absolute paths the model has already read, taken from its own tool calls.
fn read_paths(engine: &Engine<HttpFactory>, agent: &str) -> std::collections::HashSet<String> {
    let mut paths = std::collections::HashSet::new();
    if let Ok(session) = engine.load(agent) {
        for entry in session.entries() {
            if let Event::AssistantEnd { calls, .. } = &entry.event {
                for call in calls {
                    if call.name == "read"
                        && let Some(path) =
                            call.arguments.get("path").and_then(|path| path.as_str())
                    {
                        paths.insert(path.to_string());
                    }
                }
            }
        }
    }
    paths
}

/// Prompt and output tokens from the newest usage report, in that order.
fn last_usage(session: &Session) -> (u64, u64) {
    for entry in session.entries().iter().rev() {
        if let Event::UsageReport { report, .. } = &entry.event {
            return (
                report.input_tokens + report.cache_read_tokens,
                report.output_tokens,
            );
        }
    }
    (0, 0)
}

/// Files big enough to matter, largest first, at most `limit` of them.
fn big_files(root: &Path, limit: usize) -> Vec<(u64, String)> {
    fn walk(dir: &Path, out: &mut Vec<(u64, String)>, depth: usize) {
        if depth > 12 {
            return;
        }
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(metadata) = entry.metadata() else {
                continue;
            };
            if metadata.is_dir() {
                walk(&path, out, depth + 1);
            } else if metadata.is_file() {
                let size = metadata.len();
                if size >= 20 * 1024 {
                    out.push((size, path.display().to_string()));
                }
            }
        }
    }
    let mut files = Vec::new();
    walk(root, &mut files, 0);
    files.sort_by_key(|(size, _)| std::cmp::Reverse(*size));
    files.truncate(limit);
    files
}

// -------------------------------------------------------------------------------- main

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let options = Options::parse();
    std::fs::create_dir_all(&options.data_dir).expect("data dir");
    let mut report = json!({
        "started_at": now(),
        "base_url": options.base_url,
        "model": options.model,
        "agents": options.agents,
        "turns": options.turns,
        "data_dir": options.data_dir.display().to_string(),
    });

    if options.wants("synthetic") {
        synthetic(&options.data_dir, &mut report);
    }

    let store = Arc::new(Store::open(options.data_dir.join("escapement.db")).expect("store"));
    let engine = Arc::new(Engine::with_store(
        store.clone(),
        HttpFactory,
        Limits::default(),
        &options.data_dir,
    ));

    if options.wants("concurrency") {
        concurrency(&options, &engine, &mut report).await;
    }
    if options.wants("long") {
        long(&options, &engine, &mut report).await;
    }
    if options.wants("compaction") {
        compaction(&options, &store, &mut report).await;
    }
    if options.wants("storm") {
        storm(&options, &engine, &mut report).await;
    }
    if options.wants("bigctx") {
        bigctx(&options, &engine, &mut report).await;
    }

    report["files"] = db_sizes(&options.data_dir);
    if options.wants("durability") {
        durability(&options.data_dir, &mut report);
    }
    report["finished_at"] = json!(now());

    let text = serde_json::to_string_pretty(&report).unwrap();
    if let Some(path) = options.out {
        std::fs::write(&path, &text).expect("write report");
        println!("report written to {}", path.display());
    } else {
        println!("{text}");
    }
}
