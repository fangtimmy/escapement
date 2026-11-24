//! End-to-end loop behaviour with a scripted backend: no network, no model, no sleep.
//! These tests assert on journal facts, because that is the only thing a caller can
//! trust (accepted ≠ completed).

#[path = "support/mcp.rs"]
mod mcp;

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use escapement::provider::{Cancel, ChatBackend, Completion, Delta, StreamSink};
use escapement::runtime::{
    BackendFactory, CreateAgent, Delivery, Engine, now, resolve_provider_model,
};
use escapement::session::{
    Call, Content, Effect, Event, Finish, Inject, Outcome, ToolOutcome, UsageReport,
};
use escapement::store::{ProviderModelRow, Store};
use escapement::{Error, Limits};
use serde_json::json;

#[derive(Clone, Debug, Default)]
struct Scripted {
    text: String,
    calls: Vec<Call>,
    /// Reported prompt size, which is what drives the compaction trigger.
    prompt_tokens: u64,
    /// Simulate a provider-side cancellation from inside the stream.
    cancel: bool,
    wait_for_cancel: bool,
    release: Option<Arc<tokio::sync::Notify>>,
    /// Override the normal terminal reason (including a clean EOF without one).
    finish_override: Option<Option<Finish>>,
    /// Simulate a provider failure.
    fail: bool,
    /// A provider error with a specific message, for retry classification.
    fail_with: Option<String>,
    /// Whether `fail_with` is a retryable transport failure (as the gateway would
    /// classify a timeout/429/5xx) rather than a validation failure.
    fail_transient: bool,
}

type Hook = Arc<dyn Fn(u32) + Send + Sync>;

struct FakeFactory {
    script: Arc<Mutex<VecDeque<Scripted>>>,
    requests: Arc<Mutex<Vec<serde_json::Value>>>,
    hook: Arc<Mutex<Option<Hook>>>,
}

struct FakeBackend {
    script: Arc<Mutex<VecDeque<Scripted>>>,
    requests: Arc<Mutex<Vec<serde_json::Value>>>,
    hook: Arc<Mutex<Option<Hook>>>,
}

impl BackendFactory for FakeFactory {
    type Backend = FakeBackend;

    fn build(&self, _row: &ProviderModelRow) -> escapement::Result<FakeBackend> {
        Ok(FakeBackend {
            script: self.script.clone(),
            requests: self.requests.clone(),
            hook: self.hook.clone(),
        })
    }
}

impl ChatBackend for FakeBackend {
    #[allow(clippy::manual_async_fn)]
    fn stream<'a>(
        &'a self,
        request: escapement::session::CompiledRequest,
        mut sink: StreamSink<'a>,
        cancel: Cancel,
    ) -> impl std::future::Future<Output = escapement::Result<Completion>> + Send + 'a {
        async move {
            let body = request.to_body("fake", true);
            self.requests.lock().unwrap().push(body);
            let turn = self.script.lock().unwrap().pop_front().unwrap_or_default();
            let hook = self.hook.lock().unwrap().clone();
            if let Some(hook) = hook {
                hook(self.requests.lock().unwrap().len() as u32 - 1);
            }
            if turn.cancel || turn.wait_for_cancel {
                if turn.cancel {
                    cancel.cancel();
                }
                cancel.wait().await;
                return Err(Error::Cancelled);
            }
            if let Some(release) = &turn.release {
                release.notified().await;
            }
            if let Some(message) = &turn.fail_with {
                return Err(if turn.fail_transient {
                    Error::Transient(message.clone())
                } else {
                    Error::Upstream(message.clone())
                });
            }
            if turn.fail {
                return Err(Error::Upstream("scripted failure".into()));
            }
            for chunk in split(&turn.text) {
                (sink.on_delta)(Delta::Text(chunk.to_string()));
            }
            let finish = turn.finish_override.unwrap_or({
                Some(if turn.calls.is_empty() {
                    Finish::Stop
                } else {
                    Finish::ToolCalls
                })
            });
            Ok(Completion {
                text: turn.text,
                reasoning: String::new(),
                calls: turn.calls,
                finish,
                usage: Some(UsageReport {
                    input_tokens: turn.prompt_tokens,
                    output_tokens: 7,
                    ..Default::default()
                }),
                response: Default::default(),
            })
        }
    }
}

fn png_bytes(width: u32, height: u32) -> Vec<u8> {
    let image = image::RgbImage::from_fn(width, height, |x, y| {
        image::Rgb([(x % 256) as u8, (y % 256) as u8, ((x + y) % 256) as u8])
    });
    let mut buffer = Vec::new();
    image
        .write_to(
            &mut std::io::Cursor::new(&mut buffer),
            image::ImageFormat::Png,
        )
        .unwrap();
    buffer
}

fn png_part(width: u32, height: u32) -> Content {
    Content::Image {
        mime_type: "image/png".into(),
        data: base64::Engine::encode(
            &base64::engine::general_purpose::STANDARD,
            png_bytes(width, height),
        ),
        detail: None,
    }
}

fn decode(data: &str) -> Vec<u8> {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD
        .decode(data)
        .unwrap()
}

fn split(text: &str) -> Vec<&str> {
    if text.is_empty() {
        return Vec::new();
    }
    let mid = text.len() / 2;
    let mut parts = Vec::new();
    let mut index = 0;
    for part in text.split_inclusive(char::is_whitespace) {
        if parts.is_empty() && index + part.len() >= mid {
            parts.push(&text[..index + part.len()]);
            parts.push(&text[index + part.len()..]);
            return parts;
        }
        index += part.len();
    }
    vec![text]
}

fn store_with_model(store: &Store, context_window: u32, images: bool) -> i64 {
    store
        .upsert_provider_model(
            "http://fake/v1",
            "key",
            "fake-model",
            &json!({
                "id": "fake-model",
                "context_window": context_window,
                "max_output_tokens": 4096,
                "reasoning": false,
                "tool_call": true,
                "modalities": { "input": if images { json!(["text", "image"]) } else { json!(["text"]) } },
                "pricing": { "prompt": "0.000001", "completion": "0.000002" }
            }),
            if images { "hash-fake-images" } else { "hash-fake" },
            &now(),
        )
        .unwrap()
}

struct Harness {
    store: Arc<Store>,
    engine: Arc<Engine<FakeFactory>>,
    requests: Arc<Mutex<Vec<serde_json::Value>>>,
    hook: Arc<Mutex<Option<Hook>>>,
    agent: String,
    provider_model: i64,
    dir: std::path::PathBuf,
}

impl Harness {
    async fn new(script: Vec<Scripted>) -> Harness {
        Harness::with_window(100_000, script).await
    }

    async fn with_window(context_window: u32, script: Vec<Scripted>) -> Harness {
        Harness::with_limits(context_window, Limits::default(), script).await
    }

    async fn with_limits(context_window: u32, limits: Limits, script: Vec<Scripted>) -> Harness {
        Harness::with_capabilities(context_window, false, limits, script).await
    }

    async fn with_capabilities(
        context_window: u32,
        images: bool,
        limits: Limits,
        script: Vec<Scripted>,
    ) -> Harness {
        Harness::with_format(context_window, images, limits, script).await
    }

    async fn with_format(
        context_window: u32,
        images: bool,
        limits: Limits,
        script: Vec<Scripted>,
    ) -> Harness {
        let dir = std::env::temp_dir().join(format!(
            "escapement-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let store = Arc::new(Store::in_memory().unwrap());
        let provider_model = store_with_model(&store, context_window, images);
        let script = Arc::new(Mutex::new(VecDeque::from(script)));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let hook: Arc<Mutex<Option<Hook>>> = Arc::new(Mutex::new(None));
        let engine = Arc::new(Engine::with_store(
            store.clone(),
            FakeFactory {
                script,
                requests: requests.clone(),
                hook: hook.clone(),
            },
            limits,
            &dir,
        ));
        let agent = engine
            .create_agent(CreateAgent {
                format_version: None,
                id: None,
                name: "test".into(),
                instructions: "You are a test agent.".into(),
                provider_model,
                reasoning: None,
                tools: None,
                code_mode: Some(false),
                mcp_servers: Default::default(),
                compaction_prompt: None,
                cwd: Some(dir.join("workspace").display().to_string()),
                environment: None,
            })
            .await
            .unwrap();
        Harness {
            store,
            engine,
            requests,
            hook,
            agent: agent.id,
            provider_model,
            dir,
        }
    }

    /// Install a callback that runs at the start of each request, before the scripted
    /// response is produced. Used to inject deliveries mid-run without sleeping.
    fn on_turn(&self, hook: impl Fn(u32) + Send + Sync + 'static) {
        *self.hook.lock().unwrap() = Some(Arc::new(hook));
    }

    async fn run(&self) {
        self.engine.run(&self.agent).await.unwrap();
    }

    fn deliver(&self, inject: Inject, text: &str) -> String {
        self.engine
            .enqueue(
                &self.agent,
                Delivery {
                    id: None,
                    inject,
                    content: vec![Content::text(text)],
                    source: Some("test".into()),
                },
            )
            .unwrap()
            .delivery_id
    }

    /// Ask for a compaction. Carries no content: the summary is the model's, not ours.
    fn compact(&self) {
        self.engine
            .enqueue(
                &self.agent,
                Delivery {
                    id: None,
                    inject: Inject::Compact,
                    content: Vec::new(),
                    source: Some("test".into()),
                },
            )
            .unwrap();
    }

    fn journal(&self) -> escapement::Session {
        self.engine.load(&self.agent).unwrap()
    }

    fn kinds(&self) -> Vec<&'static str> {
        self.journal()
            .entries()
            .iter()
            .map(|entry| entry.event.kind())
            .collect()
    }

    fn agent_row(&self) -> escapement::store::AgentRow {
        self.engine.agent(&self.agent).unwrap()
    }

    async fn with_code_mode(self) -> Harness {
        self.engine
            .patch_agent(
                &self.agent,
                escapement::runtime::PatchAgent {
                    code_mode: Some(true),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        self
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[tokio::test]
async fn a_single_turn_reply_is_journalled_end_to_end() {
    let harness = Harness::new(vec![Scripted {
        text: "hello there".into(),
        ..Default::default()
    }])
    .await;
    harness.deliver(Inject::Turn, "hi");
    harness.run().await;

    let journal = harness.journal();
    assert!(journal.state().is_boundary());
    assert_eq!(journal.state().run(), None);
    let kinds = harness.kinds();
    assert!(kinds.contains(&"user.message"));
    assert!(kinds.contains(&"run.start"));
    assert!(kinds.contains(&"assistant.start"));
    assert!(kinds.contains(&"assistant.end"));
    assert!(kinds.contains(&"run.end"));

    // The tail of the journal is a completed run with a completed turn.
    let last = journal.entries().last().unwrap();
    assert!(matches!(
        last.event,
        Event::RunEnd {
            status: Outcome::Completed,
            ..
        }
    ));

    let agent = harness.agent_row();
    assert_eq!(agent.status, "idle");
    assert_eq!(agent.preview.unwrap().text, "hello there");
    // The inbox was consumed by the journal write.
    assert!(
        harness
            .store
            .pending(&harness.agent, None)
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn dependencies_are_never_duplicated() {
    let harness = Harness::new(vec![Scripted {
        text: "ok".into(),
        ..Default::default()
    }])
    .await;
    let id = harness.deliver(Inject::Turn, "hi");
    let ack = harness
        .engine
        .enqueue(
            &harness.agent,
            Delivery {
                id: Some(id.clone()),
                inject: Inject::Turn,
                content: vec![Content::text("hi")],
                source: None,
            },
        )
        .unwrap();
    assert!(ack.duplicate);
    assert_eq!(
        harness.store.pending(&harness.agent, None).unwrap().len(),
        1
    );
}

#[tokio::test]
async fn tool_calls_run_inside_the_workspace_and_land_in_the_journal() {
    let harness = Harness::new(vec![
        Scripted {
            text: String::new(),
            calls: vec![Call {
                name: "bash".into(),
                arguments: json!({ "command": "echo hi > out.txt && cat out.txt" }),
                wire_id: "w1".into(),
            }],
            ..Default::default()
        },
        Scripted {
            text: "done".into(),
            ..Default::default()
        },
    ])
    .await;
    harness.deliver(Inject::Turn, "run it");
    harness.run().await;

    let journal = harness.journal();
    let mut tool_text = None;
    for entry in journal.entries() {
        if let Event::ToolEnd {
            status, content, ..
        } = &entry.event
        {
            assert_eq!(*status, ToolOutcome::Completed);
            tool_text = content
                .first()
                .and_then(|part| part.as_text())
                .map(str::to_string);
        }
    }
    assert!(tool_text.unwrap().contains("hi"));

    // Two requests: the second one carries the tool result.
    let requests = harness.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    let second = serde_json::to_string(&requests[1]["messages"]).unwrap();
    assert!(second.contains("\"role\":\"tool\""));
    assert!(second.contains("hi"));
}

#[tokio::test]
async fn a_step_delivery_lands_at_the_next_turn_boundary() {
    let harness = Harness::new(vec![
        Scripted {
            text: "first".into(),
            calls: vec![Call {
                name: "bash".into(),
                arguments: json!({ "command": "true" }),
                wire_id: "w1".into(),
            }],
            ..Default::default()
        },
        Scripted {
            text: "second".into(),
            ..Default::default()
        },
    ])
    .await;

    // Queue a `Step` while the first request is in flight: it must not touch that
    // request, and must land before the second one.
    let store = harness.store.clone();
    let agent = harness.agent.clone();
    harness.on_turn(move |turn| {
        if turn == 0 {
            store
                .enqueue(
                    &agent,
                    &escapement::store::StoredDelivery {
                        id: "step-1".into(),
                        inject: Inject::Step,
                        content: vec![Content::text("steer")],
                        source: None,
                        accepted_at: now(),
                    },
                )
                .unwrap();
        }
    });

    harness.deliver(Inject::Turn, "go");
    harness.run().await;

    let requests = harness.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    let first = serde_json::to_string(&requests[0]["messages"]).unwrap();
    let second = serde_json::to_string(&requests[1]["messages"]).unwrap();
    assert!(first.contains("go"));
    assert!(
        !first.contains("steer"),
        "step injected into the in-flight request"
    );
    assert!(second.contains("steer"), "step lost at the turn boundary");
}

#[path = "support/runner.rs"]
mod runner;

#[tokio::test]
async fn a_cancelled_turn_ends_interrupted() {
    let harness = Harness::new(vec![Scripted {
        text: "thinking".into(),
        cancel: true,
        ..Default::default()
    }])
    .await;
    let delivery = harness.deliver(Inject::Turn, "hi");
    // A cancelled run reports `cancelled` to the caller; the half-written turn inside it is
    // `interrupted`, which is the part a reader cares about.
    let outcome = harness.engine.run(&harness.agent).await;
    assert!(matches!(outcome, Err(Error::Cancelled)), "{outcome:?}");

    let journal = harness.journal();
    assert!(journal.state().is_boundary());
    let mut interrupted_assistant = false;
    let mut cancelled_run = false;
    for entry in journal.entries() {
        match &entry.event {
            Event::AssistantFinished { status, .. } if *status == Outcome::Interrupted => {
                interrupted_assistant = true;
            }
            Event::RunEnd { status, .. } if *status == Outcome::Cancelled => {
                cancelled_run = true;
            }
            _ => {}
        }
    }
    assert!(interrupted_assistant && cancelled_run);
    // The delivery was consumed (it produced the turn); a *second* preempt delivery
    // would still be waiting. Nothing is left over here.
    assert!(
        harness
            .store
            .pending(&harness.agent, None)
            .unwrap()
            .is_empty()
    );
    assert_eq!(journal.state().run(), None);
    let _ = delivery;
}

#[tokio::test]
async fn a_client_supplied_agent_id_is_idempotent() {
    let h = Harness::new(Vec::new()).await;
    let input = |id: &str| CreateAgent {
        format_version: None,
        id: Some(id.into()),
        name: "retry-safe".into(),
        instructions: "You are a test agent.".into(),
        provider_model: h.provider_model,
        reasoning: None,
        tools: None,
        code_mode: Some(false),
        mcp_servers: Default::default(),
        compaction_prompt: None,
        cwd: Some(h.dir.join("idempotent").display().to_string()),
        environment: None,
    };
    let (first, created) = h
        .engine
        .create_agent_idempotent(input("ag_repeat"))
        .await
        .unwrap();
    assert!(created);
    assert_eq!(first.id, "ag_repeat");
    let entries = h.store.all_entries(&first.session_id).unwrap().len();
    let (again, created) = h
        .engine
        .create_agent_idempotent(input("ag_repeat"))
        .await
        .unwrap();
    assert!(!created);
    assert_eq!(again.id, first.id);
    assert_eq!(again.session_id, first.session_id);
    assert_eq!(
        h.store.all_entries(&first.session_id).unwrap().len(),
        entries
    );

    // A different body under the same id still returns the original agent.
    let (different, created) = h
        .engine
        .create_agent_idempotent(CreateAgent {
            name: "other".into(),
            ..input("ag_repeat")
        })
        .await
        .unwrap();
    assert!(!created);
    assert_eq!(different.name, "retry-safe");

    let error = h
        .engine
        .create_agent_idempotent(input("bad/id"))
        .await
        .unwrap_err();
    assert!(matches!(error, Error::InvalidArgument(_)), "{error:?}");
}

#[tokio::test]
async fn a_transient_stream_failure_is_retried() {
    let h = Harness::new(vec![
        Scripted {
            fail_with: Some("provider stream error: connection lost mid-reply".into()),
            fail_transient: true,
            ..Default::default()
        },
        Scripted {
            text: "recovered".into(),
            ..Default::default()
        },
    ])
    .await;
    h.deliver(Inject::Turn, "hi");
    h.run().await;
    let journal = h.journal();
    assert_eq!(
        journal
            .entries()
            .iter()
            .filter(|entry| matches!(entry.event, Event::RunStart { .. }))
            .count(),
        1
    );
    assert_eq!(
        journal
            .entries()
            .iter()
            .filter(|entry| matches!(
                entry.event,
                Event::AssistantFinished {
                    status: Outcome::Failed,
                    ..
                }
            ))
            .count(),
        1
    );
    assert!(matches!(
        journal.entries().last().unwrap().event,
        Event::RunEnd {
            status: Outcome::Completed,
            ..
        }
    ));
    assert_eq!(h.requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn a_transient_failure_stops_after_three_attempts_and_keeps_each_reason() {
    let h = Harness::new(vec![
        Scripted {
            fail_with: Some("gateway returned 503 Service Unavailable".into()),
            fail_transient: true,
            ..Default::default()
        },
        Scripted {
            fail_with: Some("gateway returned 503 Service Unavailable".into()),
            fail_transient: true,
            ..Default::default()
        },
        Scripted {
            fail_with: Some("gateway returned 503 Service Unavailable".into()),
            fail_transient: true,
            ..Default::default()
        },
        Scripted {
            text: "must not be reached".into(),
            ..Default::default()
        },
    ])
    .await;
    h.deliver(Inject::Turn, "hi");
    let error = h.engine.run(&h.agent).await.unwrap_err();
    assert!(matches!(error, Error::Transient(_)), "{error:?}");
    assert_eq!(h.requests.lock().unwrap().len(), 3);
    let journal = h.journal();
    let failed = journal
        .entries()
        .iter()
        .filter_map(|entry| match &entry.event {
            Event::AssistantFinished {
                status: Outcome::Failed,
                response,
                ..
            } => Some(response.error.as_deref()),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(failed.len(), 3);
    assert!(
        failed
            .iter()
            .all(|error| error.is_some_and(|text| text.contains("503"))),
        "{failed:?}"
    );
}

#[tokio::test]
async fn a_non_transient_failure_is_not_retried_even_when_its_text_looks_transient() {
    let h = Harness::new(vec![
        Scripted {
            fail_with: Some("connection lost while reading the request".into()),
            fail_transient: false,
            ..Default::default()
        },
        Scripted {
            text: "must not be reached".into(),
            ..Default::default()
        },
    ])
    .await;
    h.deliver(Inject::Turn, "hi");
    let error = h.engine.run(&h.agent).await.unwrap_err();
    assert!(matches!(error, Error::Upstream(_)), "{error:?}");
    assert_eq!(h.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn a_failed_attempt_records_the_transport_error() {
    let h = Harness::new(vec![
        Scripted {
            fail_with: Some("connection reset by peer".into()),
            fail_transient: true,
            ..Default::default()
        },
        Scripted {
            text: "recovered".into(),
            ..Default::default()
        },
    ])
    .await;
    h.deliver(Inject::Turn, "hi");
    h.run().await;
    let journal = h.journal();
    let reason = journal
        .entries()
        .iter()
        .find_map(|entry| match &entry.event {
            Event::AssistantFinished {
                status: Outcome::Failed,
                response,
                ..
            } => response.error.clone(),
            _ => None,
        });
    assert!(
        reason
            .as_ref()
            .is_some_and(|text| text.contains("connection reset")),
        "{reason:?}"
    );
}

#[tokio::test]
async fn compile_at_rebuilds_the_request_a_recorded_turn_saw() {
    let h = Harness::new(vec![
        Scripted {
            text: "first reply".into(),
            ..Default::default()
        },
        Scripted {
            text: "second reply".into(),
            ..Default::default()
        },
    ])
    .await;
    h.deliver(Inject::Turn, "first question");
    h.run().await;
    h.deliver(Inject::Turn, "second question");
    h.run().await;
    let journal = h.journal();
    let first = journal
        .entries()
        .iter()
        .find(|entry| matches!(entry.event, Event::AssistantStart { .. }))
        .unwrap()
        .seq;
    let compiled = escapement::session::compile_at(&journal, first).unwrap();
    let request = serde_json::to_string(&compiled.messages).unwrap();
    assert!(request.contains("first question"), "{request}");
    assert!(!request.contains("second question"), "{request}");
    // The recorded context is the boundary before the assistant start.
    assert!(!request.contains("first reply"), "{request}");
}

#[tokio::test]
async fn a_repeated_skip_reason_is_recorded_once() {
    let h = Harness::with_window(
        20_000,
        vec![
            Scripted {
                calls: vec![Call {
                    wire_id: "c1".into(),
                    name: "read".into(),
                    arguments: json!({ "path": "note.txt" }),
                }],
                ..Default::default()
            },
            Scripted {
                text: "done".into(),
                ..Default::default()
            },
        ],
    )
    .await;
    std::fs::write(h.dir.join("workspace/note.txt"), "note").unwrap();
    h.deliver(Inject::Turn, &"x".repeat(45_500));
    h.run().await;
    let journal = h.journal();
    let reasons = journal
        .entries()
        .iter()
        .filter_map(|entry| match &entry.event {
            Event::CompactionSkipped { reason } => Some(reason.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(reasons, ["no_cut"]);
    assert_eq!(h.requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn a_failed_checkpoint_is_not_mistaken_for_a_completed_one() {
    let limits = Limits {
        keep_recent_tokens: 1,
        ..Limits::default()
    };
    let h = Harness::with_limits(
        20_000,
        limits,
        vec![
            Scripted {
                text: "old reply".into(),
                ..Default::default()
            },
            // The automatic checkpoint before the next request fails.
            Scripted {
                fail: true,
                ..Default::default()
            },
            Scripted {
                calls: vec![Call {
                    wire_id: "c1".into(),
                    name: "read".into(),
                    arguments: json!({ "path": "note.txt" }),
                }],
                ..Default::default()
            },
            Scripted {
                text: "done".into(),
                ..Default::default()
            },
        ],
    )
    .await;
    std::fs::write(h.dir.join("workspace/note.txt"), "note").unwrap();
    h.deliver(Inject::Turn, "old question");
    h.run().await;
    h.deliver(Inject::Turn, &"x".repeat(45_500));
    h.run().await;
    let journal = h.journal();
    let starts = journal
        .entries()
        .iter()
        .filter(|entry| matches!(entry.event, Event::CheckpointStart { .. }))
        .count();
    assert_eq!(
        starts, 1,
        "a failed checkpoint must not be retried at the same cut"
    );
    let reasons = journal
        .entries()
        .iter()
        .filter_map(|entry| match &entry.event {
            Event::CompactionSkipped { reason } => Some(reason.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(reasons, ["previous_attempt_failed"]);
    // old turn + failed summary + tool-call reply + final reply
    assert_eq!(h.requests.lock().unwrap().len(), 4);
    assert_eq!(h.agent_row().status, "idle");
}

#[tokio::test]
async fn a_length_truncation_continues_in_the_same_run() {
    let h = Harness::new(vec![
        Scripted {
            text: "part one ".into(),
            finish_override: Some(Some(Finish::Length)),
            ..Default::default()
        },
        Scripted {
            text: "part two".into(),
            ..Default::default()
        },
    ])
    .await;
    h.deliver(Inject::Turn, "write a lot");
    h.run().await;
    let journal = h.journal();
    assert_eq!(
        journal
            .entries()
            .iter()
            .filter(|entry| matches!(entry.event, Event::RunStart { .. }))
            .count(),
        1
    );
    let truncated = journal.entries().iter().any(|entry| {
        matches!(
            &entry.event,
            Event::AssistantFinished {
                status: Outcome::Failed,
                finish: Some(Finish::Length),
                text,
                ..
            } if text == "part one "
        )
    });
    assert!(truncated);
    assert!(journal.entries().iter().any(|entry| matches!(
        &entry.event,
        Event::UserMessage { source: Some(source), .. } if source == "output_limit"
    )));
    assert!(matches!(
        journal.entries().last().unwrap().event,
        Event::RunEnd {
            status: Outcome::Completed,
            ..
        }
    ));
    let requests = h.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    let second = requests[1].to_string();
    assert!(second.contains("part one"), "{second}");
    assert!(
        second.contains("Continue exactly where it stopped"),
        "{second}"
    );
}

#[tokio::test]
async fn length_continuations_are_bounded() {
    let h = Harness::new(
        (0..4)
            .map(|_| Scripted {
                text: "more ".into(),
                finish_override: Some(Some(Finish::Length)),
                ..Default::default()
            })
            .collect(),
    )
    .await;
    h.deliver(Inject::Turn, "never ends");
    assert!(h.engine.run(&h.agent).await.is_err());
    let journal = h.journal();
    assert_eq!(
        journal
            .entries()
            .iter()
            .filter(|entry| matches!(
                entry.event,
                Event::AssistantFinished {
                    finish: Some(Finish::Length),
                    ..
                }
            ))
            .count(),
        3
    );
    assert_eq!(
        journal
            .entries()
            .iter()
            .filter(|entry| matches!(
                &entry.event,
                Event::UserMessage { source: Some(source), .. } if source == "output_limit"
            ))
            .count(),
        2
    );
    assert!(matches!(
        journal.entries().last().unwrap().event,
        Event::RunEnd {
            status: Outcome::Failed,
            ..
        }
    ));
    assert_eq!(h.requests.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn a_provider_failure_is_recorded_not_hidden() {
    let harness = Harness::new(vec![Scripted {
        fail: true,
        ..Default::default()
    }])
    .await;
    harness.deliver(Inject::Turn, "hi");
    let error = harness.engine.run(&harness.agent).await.unwrap_err();
    assert!(matches!(error, Error::Upstream(_)));
    let journal = harness.journal();
    assert!(journal.state().is_boundary());
    assert_eq!(harness.agent_row().status, "error");
}

#[tokio::test]
async fn an_empty_completion_fails_the_run_instead_of_pretending() {
    let harness = Harness::new(vec![Scripted::default()]).await;
    harness.deliver(Inject::Turn, "hi");
    let error = harness.engine.run(&harness.agent).await.unwrap_err();
    assert!(matches!(error, Error::Upstream(_)));
    let journal = harness.journal();
    assert!(journal.state().is_boundary());
    assert!(matches!(
        journal.entries().last().map(|entry| &entry.event),
        Some(Event::RunEnd {
            status: Outcome::Failed,
            ..
        })
    ));
    assert_eq!(harness.agent_row().status, "error");
}

#[tokio::test]
async fn compaction_replaces_old_history_with_a_summary() {
    // Two turns fit (a 1000-token prompt each); the third delivery finds the context over
    // `window - reserve`, so it compacts first and keeps only the newest turn verbatim.
    let limits = Limits {
        keep_recent_tokens: 1,
        ..Limits::default()
    };
    let harness = Harness::with_limits(
        20_000,
        limits,
        vec![
            Scripted {
                text: "answer one".into(),
                prompt_tokens: 1_000,
                ..Default::default()
            },
            Scripted {
                text: "answer two".into(),
                prompt_tokens: 5_000,
                ..Default::default()
            },
            // The compaction request itself.
            Scripted {
                text: "## Goal\nkeep going".into(),
                prompt_tokens: 1_000,
                ..Default::default()
            },
            Scripted {
                text: "answer three".into(),
                prompt_tokens: 2_000,
                ..Default::default()
            },
        ],
    )
    .await;
    harness.deliver(Inject::Turn, "first thing");
    harness.run().await;
    harness.deliver(Inject::Turn, "second thing");
    harness.run().await;
    harness
        .engine
        .patch_agent(
            &harness.agent,
            escapement::runtime::PatchAgent {
                compaction_prompt: Some(Some("AUTO custom summary format".into())),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    harness.compact();
    harness.deliver(Inject::Turn, "third thing");
    harness.run().await;

    let journal = harness.journal();
    let summary = journal
        .entries()
        .iter()
        .find_map(|entry| match &entry.event {
            Event::CheckpointEnd {
                status, summary, ..
            } if *status == Outcome::Completed => summary.clone(),
            _ => None,
        });
    assert_eq!(summary.as_deref(), Some("## Goal\nkeep going"));
    assert!(journal.state().floor() > 0);

    // The summariser saw the compacted turns, not the kept one.
    let summary_request = {
        let requests = harness.requests.lock().unwrap();
        assert_eq!(
            requests[2]["messages"][0]["content"],
            "AUTO custom summary format"
        );
        assert!(requests[2].get("tools").is_none());
        serde_json::to_string(&requests[2]["messages"]).unwrap()
    };
    assert!(summary_request.contains("first thing"));
    assert!(!summary_request.contains("third thing"));

    // The request after compaction sees the summary frame instead of the compacted turn,
    // and still sees the kept turn and the new input.
    let requests = harness.requests.lock().unwrap();
    let last = serde_json::to_string(&requests[requests.len() - 1]["messages"]).unwrap();
    assert!(last.contains("<summary>"));
    assert_eq!(last.matches("keep going").count(), 1);
    assert!(!last.contains("first thing"));
    assert!(last.contains("second thing"));
    assert!(last.contains("third thing"));
}

#[tokio::test]
async fn an_over_budget_context_with_no_cut_says_why() {
    // 45.5k bytes projects to about 15.2k tokens: over the 15k soft budget with a 20k
    // window, but under the 15.9k hard budget. There is only one user message and no
    // completed assistant before it, so nothing can be cut.
    let h = Harness::with_window(
        20_000,
        vec![Scripted {
            text: "ok".into(),
            ..Default::default()
        }],
    )
    .await;
    h.deliver(Inject::Turn, &"x".repeat(45_500));
    h.run().await;
    let journal = h.journal();
    let reasons = journal
        .entries()
        .iter()
        .filter_map(|entry| match &entry.event {
            Event::CompactionSkipped { reason } => Some(reason.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(reasons, ["no_cut"]);
}

#[tokio::test]
async fn a_failed_compaction_does_not_move_the_floor() {
    let limits = Limits {
        keep_recent_tokens: 1,
        ..Limits::default()
    };
    let harness = Harness::with_limits(
        20_000,
        limits,
        vec![
            Scripted {
                text: "answer one".into(),
                prompt_tokens: 1_000,
                ..Default::default()
            },
            Scripted {
                text: "answer two".into(),
                prompt_tokens: 5_000,
                ..Default::default()
            },
            Scripted {
                text: "unfinished summary attempt".into(),
                finish_override: Some(Some(Finish::Length)),
                ..Default::default()
            },
            Scripted {
                text: "answer three".into(),
                prompt_tokens: 2_000,
                ..Default::default()
            },
        ],
    )
    .await;
    harness.deliver(Inject::Turn, "first thing");
    harness.run().await;
    harness.deliver(Inject::Turn, "second thing");
    harness.run().await;
    harness.compact();
    harness.deliver(Inject::Turn, "third thing");
    harness.run().await;

    let journal = harness.journal();
    assert_eq!(journal.state().floor(), 0);
    let failed = journal.entries().iter().any(|entry| {
        matches!(
            &entry.event,
            Event::CheckpointEnd {
                status: Outcome::Failed,
                summary: None,
                ..
            }
        )
    });
    assert!(failed);
    // The run that could not compact still ran, and its history is untouched.
    assert_eq!(harness.agent_row().status, "idle");
    let requests = harness.requests.lock().unwrap();
    let last = serde_json::to_string(&requests[requests.len() - 1]["messages"]).unwrap();
    assert!(last.contains("first thing"));
    assert!(!last.contains("<summary>"));
    assert!(!last.contains("unfinished summary attempt"));
}

#[tokio::test]
async fn a_transient_summary_failure_is_retried_before_compaction_gives_up() {
    let limits = Limits {
        keep_recent_tokens: 1,
        ..Limits::default()
    };
    let harness = Harness::with_limits(
        20_000,
        limits,
        vec![
            Scripted {
                text: "old reply".into(),
                ..Default::default()
            },
            Scripted {
                fail_with: Some("gateway returned 503 Service Unavailable".into()),
                fail_transient: true,
                ..Default::default()
            },
            Scripted {
                text: "summary of the old turn".into(),
                ..Default::default()
            },
            Scripted {
                text: "after compaction".into(),
                ..Default::default()
            },
        ],
    )
    .await;
    harness.deliver(Inject::Turn, "old question");
    harness.run().await;
    harness.deliver(Inject::Turn, &"x".repeat(45_500));
    harness.run().await;

    let journal = harness.journal();
    let completed = journal
        .entries()
        .iter()
        .filter(|entry| {
            matches!(
                &entry.event,
                Event::CheckpointEnd {
                    status: Outcome::Completed,
                    ..
                }
            )
        })
        .count();
    assert_eq!(completed, 1);
    assert!(journal.state().floor() > 0);
    // old reply + failed summary + retried summary + reply
    assert_eq!(harness.requests.lock().unwrap().len(), 4);
    let last = serde_json::to_string(&harness.requests.lock().unwrap()[3]["messages"]).unwrap();
    assert!(last.contains("<summary>"), "{last}");
    assert!(last.contains("summary of the old turn"), "{last}");
}

#[tokio::test]
async fn an_image_for_a_text_only_model_is_stored_as_text() {
    let harness = Harness::new(vec![Scripted {
        text: "saw something".into(),
        ..Default::default()
    }])
    .await;
    harness
        .engine
        .enqueue(
            &harness.agent,
            Delivery {
                id: None,
                inject: Inject::Turn,
                content: vec![Content::text("look"), png_part(8, 8)],
                source: None,
            },
        )
        .unwrap();
    harness.run().await;

    let journal = harness.journal();
    let content = journal
        .entries()
        .iter()
        .find_map(|entry| match &entry.event {
            Event::UserMessage { content, .. } => Some(content.clone()),
            _ => None,
        })
        .expect("user message");
    assert!(
        !content
            .iter()
            .any(|part| matches!(part, Content::Image { .. }))
    );
    let placeholder = content
        .iter()
        .filter_map(|part| match part {
            Content::Text { text } => Some(text.as_str()),
            _ => None,
        })
        .find(|text| text.starts_with("[Image omitted"))
        .expect("placeholder");
    assert!(
        placeholder.contains("does not accept images"),
        "{placeholder}"
    );
}

#[tokio::test]
async fn an_image_for_an_image_model_is_normalized_before_the_journal() {
    let limits = Limits {
        max_image_dimension: 100,
        ..Limits::default()
    };
    let harness = Harness::with_capabilities(
        100_000,
        true,
        limits,
        vec![Scripted {
            text: "saw it".into(),
            ..Default::default()
        }],
    )
    .await;
    harness
        .engine
        .enqueue(
            &harness.agent,
            Delivery {
                id: None,
                inject: Inject::Turn,
                content: vec![png_part(400, 200)],
                source: None,
            },
        )
        .unwrap();
    harness.run().await;

    let journal = harness.journal();
    let content = journal
        .entries()
        .iter()
        .find_map(|entry| match &entry.event {
            Event::UserMessage { content, .. } => Some(content.clone()),
            _ => None,
        })
        .expect("user message");
    let image = content
        .iter()
        .find_map(|part| match part {
            Content::Image { data, .. } => Some(data.clone()),
            _ => None,
        })
        .expect("normalized image");
    let bytes = decode(&image);
    let decoded = image::load_from_memory(&bytes).unwrap();
    assert_eq!((decoded.width(), decoded.height()), (100, 50), "resized");
    assert!(
        content.iter().any(|part| matches!(
            part,
            Content::Text { text } if text.contains("400x200 to 100x50")
        )),
        "the journal says what happened to the image: {content:?}"
    );
}

#[tokio::test]
async fn a_read_image_is_normalized_in_the_tool_result() {
    let limits = Limits {
        max_image_dimension: 100,
        ..Limits::default()
    };
    let harness = Harness::with_capabilities(
        100_000,
        true,
        limits,
        vec![
            Scripted {
                text: String::new(),
                calls: vec![Call {
                    name: "read".into(),
                    arguments: json!({ "path": "pic.png" }),
                    wire_id: "w1".into(),
                }],
                ..Default::default()
            },
            Scripted {
                text: "looked".into(),
                ..Default::default()
            },
        ],
    )
    .await;
    let workspace = harness.dir.join("workspace");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::write(workspace.join("pic.png"), png_bytes(400, 200)).unwrap();

    harness.deliver(Inject::Turn, "look at pic.png");
    harness.run().await;

    let journal = harness.journal();
    let content = journal
        .entries()
        .iter()
        .find_map(|entry| match &entry.event {
            Event::ToolEnd {
                content,
                status: ToolOutcome::Completed,
                ..
            } => Some(content.clone()),
            _ => None,
        })
        .expect("tool result");
    let image = content
        .iter()
        .find_map(|part| match part {
            Content::Image { data, .. } => Some(data.clone()),
            _ => None,
        })
        .expect("image in the tool result");
    let decoded = image::load_from_memory(&decode(&image)).unwrap();
    assert_eq!((decoded.width(), decoded.height()), (100, 50));
    assert!(
        content.iter().any(|part| matches!(
            part,
            Content::Text { text } if text.contains("Image resized")
        )),
        "{content:?}"
    );
}

#[tokio::test]
async fn an_agent_can_run_its_tools_in_a_container() {
    if !docker_image_present("busybox:1.36") {
        eprintln!("skipping: busybox:1.36 is not available");
        return;
    }
    let harness = Harness::new(vec![
        Scripted {
            text: String::new(),
            calls: vec![Call {
                name: "bash".into(),
                arguments: json!({ "command": "echo inside > where.txt && cat where.txt && hostname" }),
                wire_id: "w1".into(),
            }],
            ..Default::default()
        },
        Scripted {
            text: "done".into(),
            ..Default::default()
        },
    ]).await;
    let agent = harness
        .engine
        .create_agent(CreateAgent {
            format_version: None,
            id: None,
            name: "boxed".into(),
            instructions: "Run inside a container.".into(),
            provider_model: harness.provider_model,
            reasoning: None,
            tools: None,
            code_mode: Some(false),
            mcp_servers: Default::default(),
            compaction_prompt: None,
            cwd: None,
            environment: Some(json!({ "kind": "docker", "image": "busybox:1.36" })),
        })
        .await
        .unwrap();
    assert_eq!(agent.env["kind"], "docker");

    harness
        .engine
        .enqueue(
            &agent.id,
            Delivery {
                id: None,
                inject: Inject::Turn,
                content: vec![Content::text("where am i")],
                source: None,
            },
        )
        .unwrap();
    harness.engine.run(&agent.id).await.unwrap();

    let journal = harness.engine.load(&agent.id).unwrap();
    let output = journal
        .entries()
        .iter()
        .find_map(|entry| match &entry.event {
            Event::ToolEnd {
                status: ToolOutcome::Completed,
                content,
                ..
            } => content
                .first()
                .and_then(|part| part.as_text())
                .map(str::to_string),
            _ => None,
        })
        .expect("tool output");
    // The write happened inside the container and is visible on the host through the mount.
    assert!(output.contains("inside"), "{output}");
    let written = std::path::Path::new(&agent.cwd).join("where.txt");
    assert_eq!(std::fs::read_to_string(written).unwrap().trim(), "inside");

    harness.engine.settle(&agent).await.unwrap();
}

#[tokio::test]
async fn an_unknown_environment_kind_is_refused_at_creation() {
    let harness = Harness::new(vec![]).await;
    let error = harness
        .engine
        .create_agent(CreateAgent {
            format_version: None,
            id: None,
            name: "bad".into(),
            instructions: "nope".into(),
            provider_model: harness.provider_model,
            reasoning: None,
            tools: None,
            code_mode: Some(false),
            mcp_servers: Default::default(),
            compaction_prompt: None,
            cwd: None,
            environment: Some(json!({ "kind": "kubernetes" })),
        })
        .await
        .unwrap_err();
    assert!(matches!(error, Error::InvalidArgument(_)), "{error:?}");
}

fn docker_image_present(image: &str) -> bool {
    std::process::Command::new("docker")
        .args(["image", "inspect", image])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}

#[tokio::test]
async fn unknown_tools_are_rejected_without_a_start_event() {
    let harness = Harness::new(vec![
        Scripted {
            text: String::new(),
            calls: vec![Call {
                name: "nope".into(),
                arguments: json!({}),
                wire_id: "w1".into(),
            }],
            ..Default::default()
        },
        Scripted {
            text: "recovered".into(),
            ..Default::default()
        },
    ])
    .await;
    harness.deliver(Inject::Turn, "try it");
    harness.run().await;

    let kinds = harness.kinds();
    assert!(kinds.contains(&"toolcall.end"));
    assert!(!kinds.contains(&"toolcall.start"));
    let journal = harness.journal();
    let rejected = journal.entries().iter().any(|entry| {
        matches!(
            &entry.event,
            Event::ToolEnd {
                status: ToolOutcome::Rejected,
                effect: Effect::None,
                ..
            }
        )
    });
    assert!(rejected);
}

#[tokio::test]
async fn a_legacy_database_is_refused_before_its_entries_are_parsed() {
    let dir = std::env::temp_dir().join(format!(
        "escapement-legacy-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("escapement.db");
    let store = Arc::new(Store::open(&db).unwrap());
    let provider_model = store_with_model(&store, 100_000, false);
    let engine = Engine::with_store(
        store.clone(),
        FakeFactory {
            script: Arc::new(Mutex::new(VecDeque::new())),
            requests: Arc::new(Mutex::new(Vec::new())),
            hook: Arc::new(Mutex::new(None)),
        },
        Limits::default(),
        dir.clone(),
    );
    let agent = engine
        .create_agent(CreateAgent {
            format_version: None,
            id: None,
            name: "legacy".into(),
            instructions: "You are a test agent.".into(),
            provider_model,
            reasoning: None,
            tools: None,
            code_mode: Some(false),
            mcp_servers: Default::default(),
            compaction_prompt: None,
            cwd: Some(dir.join("workspace").display().to_string()),
            environment: None,
        })
        .await
        .unwrap();
    // Make the header old and replace an entry with an event this build cannot parse.
    // The format check must win: a clean FormatVersion, not an unknown-variant JSON error.
    let conn = rusqlite::Connection::open(&db).unwrap();
    conn.execute(
        "UPDATE sessions SET format_version = 1 WHERE id = ?1",
        [&agent.session_id],
    )
    .unwrap();
    conn.execute(
        "UPDATE entries SET body = ?1 WHERE session_id = ?2 AND seq = 1",
        rusqlite::params![
            r#"{"seq":1,"at":"x","type":"assistant_delta","assistant":0,"text":"old"}"#,
            &agent.session_id
        ],
    )
    .unwrap();
    let error = engine.session(&agent.session_id).unwrap_err();
    assert!(
        matches!(
            error,
            Error::FormatVersion {
                found: 1,
                expected: 2
            }
        ),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_crashed_journal_is_recovered_at_the_next_run() {
    // Build a journal that stops mid-turn, as a killed process would leave it.
    let harness = Harness::new(vec![Scripted {
        text: "after recovery".into(),
        ..Default::default()
    }])
    .await;
    let agent = harness.agent_row();
    let session_id = "se_crash".to_string();
    let mut session =
        escapement::Session::create(&session_id, &agent.cwd, &now(), Limits::default()).unwrap();
    use escapement::session::Capabilities;
    use escapement::session::RequestSnapshot;
    session
        .append(Event::ProviderModelChanged { provider_model: 1 }, now())
        .unwrap();
    session
        .append(Event::ReasoningChanged { effort: None }, now())
        .unwrap();
    session
        .append(
            Event::InstructionsChanged {
                text: "You are a test agent.".into(),
            },
            now(),
        )
        .unwrap();
    session
        .append(
            Event::ToolsChanged {
                mcp_servers: Default::default(),
                tools: escapement::tools::builtin_tools(&Limits::default()),
            },
            now(),
        )
        .unwrap();
    session
        .append(
            Event::UserMessage {
                content: vec![Content::text("hi")],
                source: None,
                delivery: None,
            },
            now(),
        )
        .unwrap();
    let run = session.append(Event::RunStart {}, now()).unwrap();
    session
        .append(
            Event::AssistantStart {
                run,
                context: session.last_seq(),
                config: session.state().config().unwrap(),
                request: RequestSnapshot {
                    compile_version: escapement::session::COMPILE_VERSION,
                    provider_model: 1,
                    max_output_tokens: 1024,
                    context_window: 100_000,
                    capabilities: Capabilities {
                        tools: true,
                        images: false,
                        reasoning: false,
                    },
                },
            },
            now(),
        )
        .unwrap();
    // Persist it under a fresh agent.
    let row = escapement::store::AgentRow {
        id: "ag_crash".into(),
        name: "crash".into(),
        cwd: agent.cwd.clone(),
        env: json!({ "kind": "local" }),
        session_id: session_id.clone(),
        status: "running".into(),
        created_at: now(),
        updated_at: now(),
        preview: None,
        usage: Default::default(),
    };
    harness
        .store
        .insert_session(&row.session_id, &row.id, &now())
        .unwrap();
    for entry in session.entries() {
        harness.store.append_entry(&row.session_id, entry).unwrap();
    }
    harness.store.insert_agent(&row).unwrap();
    harness
        .engine
        .enqueue(
            "ag_crash",
            Delivery {
                id: None,
                inject: Inject::Turn,
                content: vec![Content::text("continue")],
                source: None,
            },
        )
        .unwrap();
    harness.engine.run("ag_crash").await.unwrap();

    let journal = harness.engine.load("ag_crash").unwrap();
    assert!(journal.state().is_boundary());
    // The half answer was recorded as interrupted, not completed.
    let interrupted = journal.entries().iter().any(|entry| {
        matches!(
            &entry.event,
            Event::AssistantFinished {
                status: Outcome::Interrupted,
                ..
            }
        )
    });
    assert!(interrupted);
    assert_eq!(journal.state().run(), None);
    // And the recovered run still produced the scripted reply.
    let completed = journal.entries().iter().any(|entry| {
        matches!(
            &entry.event,
            Event::AssistantFinished {
                status: Outcome::Completed,
                ..
            }
        )
    });
    assert!(completed);
}

#[tokio::test]
async fn provider_metadata_is_resolved_once_and_reused() {
    let store = Store::in_memory().unwrap();
    let id = store_with_model(&store, 100_000, false);
    let again = store
        .upsert_provider_model(
            "http://fake/v1",
            "key",
            "fake-model",
            &json!({ "id": "fake-model" }),
            "hash-fake",
            &now(),
        )
        .unwrap();
    assert_eq!(id, again);
    let row = store.get_provider_model(id).unwrap().unwrap();
    assert_eq!(row.model, "fake-model");
    let _ = resolve_provider_model; // network path is exercised against a real gateway
}

#[tokio::test]
async fn recovery_distinguishes_started_and_never_started_tools() {
    use escapement::session::CallRef;
    let harness = Harness::new(Vec::new()).await;
    let mut journal = harness.journal();
    let first = journal.entries().len();
    journal
        .append(
            Event::UserMessage {
                content: vec![Content::text("write files")],
                source: None,
                delivery: None,
            },
            now(),
        )
        .unwrap();
    let run = journal.append(Event::RunStart {}, now()).unwrap();
    let row = harness
        .store
        .get_provider_model(harness.provider_model)
        .unwrap()
        .unwrap();
    let assistant = journal
        .append(
            Event::AssistantStart {
                run,
                context: journal.last_seq(),
                config: journal.state().config().unwrap(),
                request: escapement::provider::ModelInfo::from_metadata(&row.metadata)
                    .snapshot(row.id),
            },
            now(),
        )
        .unwrap();
    journal
        .append(
            Event::AssistantFinished {
                assistant,
                status: Outcome::Completed,
                finish: Some(Finish::ToolCalls),
                text: String::new(),
                reasoning: String::new(),
                calls: ["first", "second"]
                    .map(|name| Call {
                        name: "write".into(),
                        wire_id: name.into(),
                        arguments: json!({"path":name,"content":"no"}),
                    })
                    .to_vec(),
                response: Default::default(),
            },
            now(),
        )
        .unwrap();
    journal
        .append(
            Event::ToolStart {
                call: CallRef {
                    assistant,
                    index: 0,
                },
                idempotency_key: None,
            },
            now(),
        )
        .unwrap();
    for entry in &journal.entries()[first..] {
        harness.store.append_entry(journal.id(), entry).unwrap();
    }
    harness.run().await;
    let journal = harness.journal();
    assert!(journal.state().is_boundary());
    let effects: Vec<_> = journal
        .entries()
        .iter()
        .filter_map(|entry| match entry.event {
            Event::ToolEnd {
                call,
                status: ToolOutcome::Interrupted,
                effect,
                ..
            } => Some((call.index, effect)),
            _ => None,
        })
        .collect();
    assert_eq!(effects, [(0, Effect::Unknown), (1, Effect::None)]);
    assert!(harness.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn incomplete_responses_settle_without_executing_even_valid_calls() {
    for finish in [
        None,
        Some(Finish::Length),
        Some(Finish::Error),
        Some(Finish::Stop),
    ] {
        let harness = Harness::new(vec![Scripted {
            text: "partial reply".into(),
            calls: vec![Call {
                name: "write".into(),
                arguments: json!({"path": "never-written", "content": "partial"}),
                wire_id: "partial-call".into(),
            }],
            finish_override: Some(finish),
            ..Default::default()
        }])
        .await;
        harness.deliver(Inject::Turn, "hi");
        assert!(matches!(
            harness.engine.run(&harness.agent).await,
            Err(Error::Upstream(_))
        ));
        let journal = harness.journal();
        assert!(journal.state().is_boundary());
        assert!(
            !std::path::Path::new(journal.cwd())
                .join("never-written")
                .exists()
        );
        assert!(
            !journal
                .entries()
                .iter()
                .any(|entry| matches!(entry.event, Event::ToolStart { .. }))
        );
        assert!(journal.entries().iter().any(|entry| matches!(
            &entry.event,
            Event::AssistantFinished { status: Outcome::Failed, finish: seen, calls, .. }
                if *seen == finish && calls.is_empty()
        )));
        assert!(
            journal
                .entries()
                .iter()
                .any(|entry| matches!(entry.event, Event::UsageReport { .. }))
        );
    }
}

#[tokio::test]
async fn one_delivery_id_is_accepted_once_even_under_concurrency() {
    // Regression: deliver used to check the journal and insert into the inbox as two separate
    // steps, so two callers could both be "fresh". The loser's row then could never be consumed
    // (a second user.message with the same delivery id is illegal), which wedged the agent in
    // error with a row in its inbox forever.
    let harness = Harness::new(vec![Scripted {
        text: "ok".into(),
        ..Default::default()
    }])
    .await;
    let engine = harness.engine.clone();
    let agent = harness.agent.clone();
    let mut handles = Vec::new();
    for _ in 0..24 {
        let engine = engine.clone();
        let agent = agent.clone();
        handles.push(std::thread::spawn(move || {
            engine
                .enqueue(
                    &agent,
                    Delivery {
                        id: Some("dl_same".into()),
                        inject: Inject::Turn,
                        content: vec![Content::text("one message only")],
                        source: None,
                    },
                )
                .unwrap()
                .duplicate
        }));
    }
    let duplicates: Vec<bool> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    assert_eq!(
        duplicates.iter().filter(|duplicate| !**duplicate).count(),
        1,
        "{duplicates:?}"
    );

    harness.run().await;
    let messages = harness
        .journal()
        .entries()
        .iter()
        .filter(|entry| matches!(entry.event, Event::UserMessage { .. }))
        .count();
    assert_eq!(messages, 1);
    assert_eq!(harness.agent_row().status, "idle");
    // The queue row stays behind, marked consumed: the delivery id stays spent, so the gate is
    // durable rather than a window between a read and a write.
    assert!(
        harness
            .store
            .pending(&harness.agent, None)
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn a_manual_compaction_is_queue_work() {
    // Small turns and a large window: the automatic trigger never fires, so the only thing
    // that can move the floor is the request itself.
    let limits = Limits {
        keep_recent_tokens: 1,
        ..Limits::default()
    };
    let harness = Harness::with_limits(
        100_000,
        limits,
        vec![
            Scripted {
                text: "answer one".into(),
                prompt_tokens: 1_000,
                ..Default::default()
            },
            Scripted {
                text: "answer two".into(),
                prompt_tokens: 1_000,
                ..Default::default()
            },
            Scripted {
                text: "## Goal\ncompacted on request".into(),
                prompt_tokens: 1_000,
                ..Default::default()
            },
        ],
    )
    .await;
    harness.deliver(Inject::Turn, "first thing");
    harness.run().await;
    harness.deliver(Inject::Turn, "second thing");
    harness.run().await;
    assert_eq!(harness.journal().state().floor(), 0);
    harness
        .engine
        .patch_agent(
            &harness.agent,
            escapement::runtime::PatchAgent {
                compaction_prompt: Some(Some("MANUAL custom summary format".into())),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    harness.compact();
    harness.run().await;
    {
        let requests = harness.requests.lock().unwrap();
        assert_eq!(
            requests[2]["messages"][0]["content"],
            "MANUAL custom summary format"
        );
        assert!(requests[2].get("tools").is_none());
    }

    let journal = harness.journal();
    assert!(journal.state().floor() > 0);
    let summary = journal
        .entries()
        .iter()
        .find_map(|entry| match &entry.event {
            Event::CheckpointEnd {
                status, summary, ..
            } if *status == Outcome::Completed => summary.clone(),
            _ => None,
        });
    assert_eq!(summary.as_deref(), Some("## Goal\ncompacted on request"));
    // The request is consumed by the compaction, not merged into a message.
    assert!(
        harness
            .store
            .pending(&harness.agent, None)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        journal
            .entries()
            .iter()
            .filter(|entry| matches!(entry.event, Event::UserMessage { .. }))
            .count(),
        2
    );
}

#[tokio::test]
async fn invalid_delivery_is_refused_and_legacy_invalid_delivery_does_not_block_good_input() {
    let h = Harness::new(vec![Scripted {
        text: "ok".into(),
        ..Default::default()
    }])
    .await;
    let invalid = Delivery {
        id: Some("bad".into()),
        inject: Inject::Turn,
        content: vec![Content::text("")],
        source: None,
    };
    assert!(matches!(
        h.engine.enqueue(&h.agent, invalid.clone()),
        Err(Error::Invalid { .. })
    ));
    assert!(h.store.pending(&h.agent, None).unwrap().is_empty());
    h.store
        .enqueue(
            &h.agent,
            &escapement::store::StoredDelivery {
                id: "legacy".into(),
                inject: invalid.inject,
                content: invalid.content,
                source: None,
                accepted_at: now(),
            },
        )
        .unwrap();
    h.deliver(Inject::Turn, "valid input");
    h.run().await;
    assert!(h.store.pending(&h.agent, None).unwrap().is_empty());
    assert!(h.journal().entries().iter().any(|e| matches!(&e.event, Event::DeliveryRejected { delivery_id, .. } if delivery_id == "legacy")));
    assert!(h.kinds().contains(&"user.message"));
}

#[tokio::test]
async fn several_deliveries_share_a_run_but_keep_separate_messages_and_origins() {
    let h = Harness::new(vec![Scripted {
        text: "ok".into(),
        ..Default::default()
    }])
    .await;
    for (id, source, text) in [
        ("d1", "chat", "first"),
        ("d2", "project", "second"),
        ("d1", "changed", "duplicate"),
    ] {
        let ack = h
            .engine
            .enqueue(
                &h.agent,
                Delivery {
                    id: Some(id.into()),
                    inject: Inject::Turn,
                    content: vec![Content::text(text)],
                    source: Some(source.into()),
                },
            )
            .unwrap();
        assert_eq!(ack.duplicate, source == "changed");
    }
    h.run().await;
    let log = h.journal();
    let messages: Vec<_> = log
        .entries()
        .iter()
        .filter_map(|entry| match &entry.event {
            Event::UserMessage {
                delivery: Some(delivery),
                source,
                content,
            } => Some((
                delivery.id.as_str(),
                source.as_deref(),
                content[0].as_text().unwrap(),
            )),
            _ => None,
        })
        .collect();
    assert_eq!(
        messages,
        [
            ("d1", Some("chat"), "first"),
            ("d2", Some("project"), "second")
        ]
    );
    let requests = h.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let messages = requests[0]["messages"].as_array().unwrap();
    assert_eq!(messages[1]["content"][0]["text"], "first");
    assert_eq!(messages[2]["content"][0]["text"], "second");
}

#[tokio::test]
async fn delivery_batches_are_bounded_by_queued_payload_bytes() {
    let h = Harness::with_limits(
        100_000,
        Limits {
            max_entry_bytes: 4096,
            ..Default::default()
        },
        vec![
            Scripted {
                text: "ok".into(),
                ..Default::default()
            };
            2
        ],
    )
    .await;
    let a = h.agent_row();
    for id in ["first", "second"] {
        h.engine
            .enqueue(
                &a.id,
                Delivery {
                    id: Some(id.into()),
                    inject: Inject::Turn,
                    content: vec![Content::text("x".repeat(2200))],
                    source: None,
                },
            )
            .unwrap();
    }
    h.engine.run(&a.id).await.unwrap();
    let log = h.engine.load(&a.id).unwrap();
    assert_eq!(
        log.entries()
            .iter()
            .filter(|e| matches!(e.event, Event::UserMessage { .. }))
            .count(),
        2
    );
    assert!(h.store.pending(&a.id, None).unwrap().is_empty());
    assert_eq!(h.requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn a_manual_compaction_on_an_empty_history_costs_nothing() {
    // One turn: the newest turn is always kept, so there is nothing to summarise. The request
    // is spent without a model call rather than buying a summary of nothing.
    let harness = Harness::new(vec![Scripted {
        text: "answer one".into(),
        ..Default::default()
    }])
    .await;
    harness.deliver(Inject::Turn, "only thing");
    harness.run().await;
    harness.compact();
    harness.run().await;

    // Exactly one request: the turn. The compaction never reached the backend.
    assert_eq!(harness.requests.lock().unwrap().len(), 1);
    assert!(
        harness
            .store
            .pending(&harness.agent, None)
            .unwrap()
            .is_empty()
    );
    assert_eq!(harness.journal().state().floor(), 0);
}

#[tokio::test]
async fn a_rewind_cuts_the_journal_at_a_boundary_and_the_agent_runs_on() {
    let harness = Harness::new(vec![
        Scripted {
            text: "answer one".into(),
            ..Default::default()
        },
        Scripted {
            text: "answer two".into(),
            ..Default::default()
        },
        Scripted {
            text: "answer three".into(),
            ..Default::default()
        },
    ])
    .await;
    harness.deliver(Inject::Turn, "first thing");
    harness.run().await;
    harness.deliver(Inject::Turn, "second thing");
    harness.run().await;

    let session_id = harness.engine.agent(&harness.agent).unwrap().session_id;
    let points = harness.engine.checkpoints(&session_id).unwrap();
    // Start, end of the first run, end of the second.
    assert_eq!(points.len(), 3);
    assert_eq!(points[0].kind, "empty");
    let target = points[1].seq;

    let ack = harness.engine.rewind(&session_id, target).unwrap();
    assert_eq!(ack.last_seq, target);
    assert!(ack.removed > 0);

    let journal = harness.engine.session(&session_id).unwrap();
    assert_eq!(journal.last_seq(), target);
    assert!(journal.state().is_boundary());
    assert_eq!(
        journal
            .entries()
            .iter()
            .filter(|entry| matches!(entry.event, Event::UserMessage { .. }))
            .count(),
        1
    );
    // Stale running status would make the agent look busy forever.
    assert_eq!(harness.engine.agent(&harness.agent).unwrap().status, "idle");

    // And the session keeps working from the new head.
    harness.deliver(Inject::Turn, "third thing");
    harness.run().await;
    let journal = harness.journal();
    assert!(journal.state().is_boundary());
    assert!(journal.last_seq() > target + 1);
    assert!(journal.entries().iter().any(|entry| entry.seq > target
        && matches!(&entry.event, Event::UserMessage { content, .. }
            if content.iter().any(|part| part.as_text() == Some("third thing")))));
}

#[tokio::test]
async fn a_rewind_to_a_half_turn_changes_nothing() {
    let harness = Harness::new(vec![Scripted {
        text: "answer one".into(),
        ..Default::default()
    }])
    .await;
    harness.deliver(Inject::Turn, "only thing");
    harness.run().await;

    let session_id = harness.engine.agent(&harness.agent).unwrap().session_id;
    let journal = harness.engine.session(&session_id).unwrap();
    let before = journal.entries().len();
    // The middle of a turn: an assistant without its end.
    let inside = journal
        .entries()
        .iter()
        .find(|entry| matches!(entry.event, Event::AssistantStart { .. }))
        .map(|entry| entry.seq)
        .unwrap();
    let error = harness.engine.rewind(&session_id, inside).unwrap_err();
    assert!(matches!(error, Error::InvalidArgument(_)));
    assert_eq!(
        harness.engine.session(&session_id).unwrap().entries().len(),
        before
    );

    // The head itself is not a rewind either.
    let head = journal.last_seq();
    let error = harness.engine.rewind(&session_id, head).unwrap_err();
    assert!(matches!(error, Error::InvalidArgument(_)));
}

#[tokio::test]
async fn a_rewind_releases_the_delivery_it_undid() {
    // A delivery whose message was truncated must not stay "consumed": the business has to be
    // able to send that id again, otherwise a rewind silently eats its outbox entry.
    let harness = Harness::new(vec![
        Scripted {
            text: "answer one".into(),
            ..Default::default()
        },
        Scripted {
            text: "answer two".into(),
            ..Default::default()
        },
        Scripted {
            text: "answer two, again".into(),
            ..Default::default()
        },
    ])
    .await;
    harness.deliver(Inject::Turn, "first thing");
    harness.run().await;

    let id = "dl_replayed";
    let delivery = Delivery {
        id: Some(id.into()),
        inject: Inject::Turn,
        content: vec![Content::text("second thing")],
        source: None,
    };
    harness
        .engine
        .enqueue(&harness.agent, delivery.clone())
        .unwrap();
    harness.run().await;

    let session_id = harness.engine.agent(&harness.agent).unwrap().session_id;
    let points = harness.engine.checkpoints(&session_id).unwrap();
    // The first `turn` checkpoint: right after the first run ended, before "second thing".
    let target = points
        .iter()
        .find(|point| point.kind == "turn")
        .unwrap()
        .seq;
    harness.engine.rewind(&session_id, target).unwrap();

    let ack = harness.engine.enqueue(&harness.agent, delivery).unwrap();
    assert!(
        !ack.duplicate,
        "a truncated delivery must be acceptable again"
    );
    harness.run().await;
    assert!(harness.journal().state().is_boundary());
}

#[tokio::test]
async fn code_mode_exposes_one_tool_and_scripts_call_the_rest() {
    let script = r#"
await tools.write({ path: "note.txt", content: "alpha\nbeta\n" });
const read = await tools.read({ path: "note.txt" });
const settled = await Promise.allSettled([
  tools.read({ path: "note.txt" }),
  tools.read({ path: "missing.txt" }),
]);
return { read: read.trim(), fulfilled: settled.filter((r) => r.status === "fulfilled").length };
"#;
    let harness = Harness::new(vec![
        Scripted {
            calls: vec![Call {
                name: "codemode".into(),
                arguments: json!({ "code": script }),
                wire_id: "w1".into(),
            }],
            ..Default::default()
        },
        Scripted {
            text: "done".into(),
            ..Default::default()
        },
    ])
    .await
    .with_code_mode()
    .await;
    harness.deliver(Inject::Turn, "go");
    harness.run().await;

    // The model sees exactly one tool; the rest are declared to the script.
    {
        let requests = harness.requests.lock().unwrap();
        let tools = requests[0]["tools"].as_array().unwrap();
        assert_eq!(tools.len(), 1);
        assert_eq!(tools[0]["function"]["name"], "codemode");
        let description = tools[0]["function"]["description"].as_str().unwrap();
        assert!(description.contains("### `read`"));
        assert!(description.contains("tools.write"));
    }

    let journal = harness.journal();
    let end = journal
        .entries()
        .iter()
        .find_map(|entry| match &entry.event {
            Event::ToolEnd {
                content,
                status,
                effect,
                ..
            } => Some((content, *status, *effect)),
            _ => None,
        })
        .expect("codemode result");
    let text = end
        .0
        .iter()
        .filter_map(Content::as_text)
        .collect::<String>();
    assert_eq!(end.1, ToolOutcome::Completed, "{text}");
    // The script wrote a file, so the whole call has a side effect.
    assert_eq!(end.2, Effect::Applied, "{text}");
    assert!(text.contains("Script completed"), "{text}");
    assert!(text.contains(r#""fulfilled":1"#), "{text}");
    assert!(text.contains("alpha\\nbeta"), "{text}");

    let traces = journal
        .entries()
        .iter()
        .flat_map(|entry| match &entry.event {
            Event::ToolEnd { trace, .. } => trace.iter().map(String::as_str).collect(),
            _ => Vec::new(),
        })
        .collect::<Vec<_>>();
    assert!(traces.iter().any(|trace| trace.contains("nested 1: write")));
    assert!(traces.iter().any(|trace| trace.contains("nested 2: read")));
    assert!(traces.iter().any(|trace| trace.contains("nested 4: read")));

    let workspace = harness.dir.join("workspace");
    assert_eq!(
        std::fs::read_to_string(workspace.join("note.txt")).unwrap(),
        "alpha\nbeta\n"
    );
}

#[tokio::test]
async fn a_failing_script_keeps_its_partial_output_and_error() {
    let harness = Harness::new(vec![
        Scripted {
            calls: vec![Call {
                name: "codemode".into(),
                arguments: json!({
                    "code": "text(\"before\");\nthrow new Error(\"boom\");"
                }),
                wire_id: "w1".into(),
            }],
            ..Default::default()
        },
        Scripted {
            text: "done".into(),
            ..Default::default()
        },
    ])
    .await
    .with_code_mode()
    .await;
    harness.deliver(Inject::Turn, "go");
    harness.run().await;

    let journal = harness.journal();
    let (content, status, effect) = journal
        .entries()
        .iter()
        .find_map(|entry| match &entry.event {
            Event::ToolEnd {
                content,
                status,
                effect,
                ..
            } => Some((content, *status, *effect)),
            _ => None,
        })
        .expect("codemode result");
    assert_eq!(status, ToolOutcome::Failed);
    assert_eq!(effect, Effect::None, "no nested call had a side effect");
    let text = content
        .iter()
        .filter_map(Content::as_text)
        .collect::<String>();
    assert!(text.contains("before"), "{text}");
    assert!(text.contains("Script failed"), "{text}");
    assert!(text.contains("boom"), "{text}");
}

#[tokio::test]
async fn a_syntax_error_reports_the_parser_message() {
    let harness = Harness::new(vec![
        Scripted {
            calls: vec![Call {
                name: "codemode".into(),
                arguments: json!({ "code": "const = ;" }),
                wire_id: "w1".into(),
            }],
            ..Default::default()
        },
        Scripted {
            text: "done".into(),
            ..Default::default()
        },
    ])
    .await
    .with_code_mode()
    .await;
    harness.deliver(Inject::Turn, "go");
    harness.run().await;

    let text = harness
        .journal()
        .entries()
        .iter()
        .find_map(|entry| match &entry.event {
            Event::ToolEnd { content, .. } => Some(
                content
                    .iter()
                    .filter_map(Content::as_text)
                    .collect::<String>(),
            ),
            _ => None,
        })
        .expect("codemode result");
    assert!(text.contains("Script failed"), "{text}");
    assert!(text.contains("Script error:"), "{text}");
    assert!(!text.contains("script exception"), "{text}");
}

#[tokio::test]
async fn a_script_timeout_stops_the_sandbox() {
    let harness = Harness::new(vec![
        Scripted {
            calls: vec![Call {
                name: "codemode".into(),
                arguments: json!({
                    "code": "// @options: {\"timeout_ms\": 50}\ntext(\"before\");\nwhile (true) {}"
                }),
                wire_id: "w1".into(),
            }],
            ..Default::default()
        },
        Scripted {
            text: "done".into(),
            ..Default::default()
        },
    ])
    .await
    .with_code_mode()
    .await;
    harness.deliver(Inject::Turn, "go");
    harness.run().await;

    let journal = harness.journal();
    let (content, status) = journal
        .entries()
        .iter()
        .find_map(|entry| match &entry.event {
            Event::ToolEnd {
                content, status, ..
            } => Some((content, *status)),
            _ => None,
        })
        .expect("codemode result");
    assert_eq!(status, ToolOutcome::Failed);
    let text = content
        .iter()
        .filter_map(Content::as_text)
        .collect::<String>();
    assert!(text.to_lowercase().contains("timed out"), "{text}");
    assert!(text.contains("before"), "partial output survived: {text}");
}

#[tokio::test]
async fn a_script_timeout_is_observed_while_backpressure_is_full() {
    // Twelve calls fill the eight-slot budget, so the ninth arrives while every slot is
    // busy. The deadline must still fire: waiting for a slot must not hide the sandbox's
    // timer or a cancellation.
    let script = "// @options: {\"timeout_ms\": 300}\n\
const calls = [];\nfor (let i = 0; i < 12; i++) calls.push(tools.bash({ command: \"sleep 30\" }));\nawait Promise.allSettled(calls);\nreturn \"finished\";\n";
    let harness = Harness::new(vec![
        Scripted {
            calls: vec![Call {
                name: "codemode".into(),
                arguments: json!({ "code": script }),
                wire_id: "w1".into(),
            }],
            ..Default::default()
        },
        Scripted {
            text: "done".into(),
            ..Default::default()
        },
    ])
    .await
    .with_code_mode()
    .await;
    harness.deliver(Inject::Turn, "go");
    let started = std::time::Instant::now();
    harness.run().await;
    let elapsed = started.elapsed();
    assert!(
        elapsed < std::time::Duration::from_secs(10),
        "a 300 ms deadline took {elapsed:?} while slots were full"
    );
    let journal = harness.journal();
    let (content, status) = journal
        .entries()
        .iter()
        .find_map(|entry| match &entry.event {
            Event::ToolEnd {
                content, status, ..
            } => Some((content, *status)),
            _ => None,
        })
        .expect("codemode result");
    assert!(
        matches!(status, ToolOutcome::Failed | ToolOutcome::Interrupted),
        "{status:?}"
    );
    let text = content
        .iter()
        .filter_map(Content::as_text)
        .collect::<String>();
    assert!(
        text.to_lowercase().contains("timed out") || text.to_lowercase().contains("interrupt"),
        "{text}"
    );
}

#[tokio::test]
async fn nested_tool_calls_run_in_parallel() {
    let script = r#"
const started = Date.now();
await Promise.all([
  tools.bash({ command: "sleep 0.3" }),
  tools.bash({ command: "sleep 0.3" }),
  tools.bash({ command: "sleep 0.3" }),
  tools.bash({ command: "sleep 0.3" }),
]);
return Date.now() - started;
"#;
    let harness = Harness::new(vec![
        Scripted {
            calls: vec![Call {
                name: "codemode".into(),
                arguments: json!({ "code": script }),
                wire_id: "w1".into(),
            }],
            ..Default::default()
        },
        Scripted {
            text: "done".into(),
            ..Default::default()
        },
    ])
    .await
    .with_code_mode()
    .await;
    harness.deliver(Inject::Turn, "go");
    let started = std::time::Instant::now();
    harness.run().await;
    let elapsed = started.elapsed();
    // Sequential sleeps would be ~1.2 s; parallel ones are ~0.3 s.
    assert!(
        elapsed < std::time::Duration::from_millis(900),
        "nested calls did not overlap: {elapsed:?}"
    );

    let journal = harness.journal();
    let traces = journal
        .entries()
        .iter()
        .filter_map(|entry| match &entry.event {
            Event::ToolEnd { trace, .. } => Some(trace.len()),
            _ => None,
        })
        .sum::<usize>();
    assert_eq!(traces, 8, "one start and one end trace per call");
}

#[tokio::test]
async fn codemode_store_persists_only_successful_scripts_and_replays() {
    let harness = Harness::new(vec![
        Scripted {
            calls: vec![
                Call {
                    name: "codemode".into(),
                    arguments: json!({
                        "code": "store(\"cursor\", { n: 3 }); store(\"键\", \"值\"); return { cursor: load(\"cursor\"), cjk: load(\"键\") };"
                    }),
                    wire_id: "w1".into(),
                },
                Call {
                    name: "codemode".into(),
                    arguments: json!({
                        "code": "return { cursor: load(\"cursor\") };"
                    }),
                    wire_id: "w2".into(),
                },
                Call {
                    name: "codemode".into(),
                    arguments: json!({
                        "code": "store(\"cursor\", undefined); store(\"键\", undefined); return load(\"cursor\") === undefined;"
                    }),
                    wire_id: "w3".into(),
                },
                Call {
                    name: "codemode".into(),
                    arguments: json!({
                        "code": "store(\"bad\", 1); throw new Error(\"nope\");"
                    }),
                    wire_id: "w4".into(),
                },
            ],
            ..Default::default()
        },
        Scripted {
            text: "done".into(),
            ..Default::default()
        },
    ])
    .await
    .with_code_mode()
    .await;
    harness.deliver(Inject::Turn, "go");
    harness.run().await;

    let journal = harness.journal();
    let ends = journal
        .entries()
        .iter()
        .filter_map(|entry| match &entry.event {
            Event::ToolEnd { content, store, .. } => Some((
                content
                    .iter()
                    .filter_map(Content::as_text)
                    .collect::<String>(),
                store.clone(),
            )),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(ends.len(), 4);
    assert!(ends[0].0.contains("\"cursor\":{\"n\":3}"), "{}", ends[0].0);
    assert!(ends[0].0.contains("\"cjk\":\"值\""), "{}", ends[0].0);
    assert!(
        ends[1].0.contains("{\"cursor\":{\"n\":3}}"),
        "{}",
        ends[1].0
    );
    assert!(ends[2].0.contains("true"), "{}", ends[2].0);
    assert_eq!(ends[0].1.get("cursor"), Some(&Some(json!({"n": 3}))));
    assert_eq!(ends[2].1.get("cursor"), Some(&None));
    assert!(
        ends[3].1.is_empty(),
        "a failed script must not write the store"
    );
    assert!(journal.state().codemode_store().is_empty());
    assert!(!ends[3].1.contains_key("bad"));
}

#[tokio::test]
async fn code_mode_rejects_direct_tool_calls_the_model_was_not_given() {
    let harness = Harness::new(vec![
        Scripted {
            calls: vec![Call {
                name: "read".into(),
                arguments: json!({ "path": "secret.txt" }),
                wire_id: "w1".into(),
            }],
            ..Default::default()
        },
        Scripted {
            text: "done".into(),
            ..Default::default()
        },
    ])
    .await
    .with_code_mode()
    .await;
    harness.deliver(Inject::Turn, "go");
    harness.run().await;

    let journal = harness.journal();
    let status = journal
        .entries()
        .iter()
        .find_map(|entry| match &entry.event {
            Event::ToolEnd { status, .. } => Some(*status),
            _ => None,
        })
        .expect("a tool result");
    assert_eq!(status, ToolOutcome::Rejected);
}

#[tokio::test]
async fn code_mode_is_the_default_tool_surface() {
    let harness = Harness::new(Vec::new()).await;
    let agent = harness
        .engine
        .create_agent(CreateAgent {
            format_version: None,
            id: None,
            name: "default".into(),
            instructions: "You are a test agent.".into(),
            provider_model: harness.provider_model,
            reasoning: None,
            tools: None,
            code_mode: None,
            mcp_servers: Default::default(),
            compaction_prompt: None,
            cwd: Some(harness.dir.join("default").display().to_string()),
            environment: None,
        })
        .await
        .unwrap();
    let session = harness.engine.load(&agent.id).unwrap();
    let internal = &session.request_config().tools;
    assert!(internal.iter().any(|tool| tool.name == "read"));
    let compiled = escapement::session::compile(
        &session,
        escapement::session::Capabilities {
            tools: true,
            images: false,
            reasoning: false,
        },
        1024,
    )
    .unwrap();
    assert_eq!(compiled.tools.len(), 1);
    assert_eq!(compiled.tools[0].name, "codemode");
    assert!(compiled.tools[0].description.contains("`read`"));
    assert!(compiled.tools[0].description.contains("`bash`"));
}

#[tokio::test]
async fn cancelling_a_script_keeps_the_output_it_already_had() {
    let harness = Harness::new(vec![
        Scripted {
            calls: vec![Call {
                name: "codemode".into(),
                arguments: json!({
                    "code": "text(\"before\");\nawait tools.bash({ command: \"sleep 30\" });\nreturn \"finished\";"
                }),
                wire_id: "w1".into(),
            }],
            ..Default::default()
        },
        Scripted {
            text: "done".into(),
            ..Default::default()
        },
    ])
    .await
    .with_code_mode()
    .await;
    harness.deliver(Inject::Turn, "go");
    let engine = harness.engine.clone();
    let agent = harness.agent.clone();
    let runner = tokio::spawn(async move { engine.run(&agent).await });

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let started = harness.journal().entries().iter().any(|entry| {
            matches!(&entry.event, Event::ToolOutput { text, .. }
                if text.starts_with("nested 1: bash"))
        });
        if started {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "bash never started");
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    harness.engine.cancel(&harness.agent);
    assert!(matches!(
        tokio::time::timeout(std::time::Duration::from_secs(5), runner)
            .await
            .unwrap()
            .unwrap(),
        Err(Error::Cancelled)
    ));

    let journal = harness.journal();
    let (content, status, effect) = journal
        .entries()
        .iter()
        .find_map(|entry| match &entry.event {
            Event::ToolEnd {
                content,
                status,
                effect,
                ..
            } => Some((content, *status, *effect)),
            _ => None,
        })
        .expect("codemode result");
    assert_eq!(status, ToolOutcome::Interrupted);
    assert_eq!(effect, Effect::Unknown, "the bash call may have run");
    let text = content
        .iter()
        .filter_map(Content::as_text)
        .collect::<String>();
    assert!(text.contains("before"), "partial output survived: {text}");
}

#[tokio::test]
async fn deferred_model_change_waits_for_the_next_run_and_keeps_the_current_one() {
    use escapement::runtime::{PatchAgent, PatchApply};

    let release = Arc::new(tokio::sync::Notify::new());
    let started = Arc::new(tokio::sync::Notify::new());
    let harness = Harness::new(vec![
        Scripted {
            text: "first".into(),
            release: Some(release.clone()),
            ..Default::default()
        },
        Scripted {
            text: "second".into(),
            ..Default::default()
        },
    ])
    .await;
    let second_model = harness
        .store
        .upsert_provider_model(
            "http://fake/v1",
            "key",
            "fake-model-2",
            &json!({
                "id": "fake-model-2",
                "context_window": 100_000,
                "max_output_tokens": 4096,
                "reasoning": false,
                "tool_call": true,
                "modalities": { "input": ["text"] },
                "pricing": { "prompt": "0.000001", "completion": "0.000002" }
            }),
            "hash-fake-2",
            &now(),
        )
        .unwrap();

    let signal = started.clone();
    harness.on_turn(move |_| signal.notify_one());
    harness.deliver(Inject::Turn, "one");
    let engine = harness.engine.clone();
    let agent = harness.agent.clone();
    let running = tokio::spawn(async move { engine.run(&agent).await });
    started.notified().await;

    // A second message may already be queued; it must still be answered by the new model.
    harness.deliver(Inject::Turn, "two");
    let row = harness
        .engine
        .patch_agent(
            &harness.agent,
            PatchAgent {
                provider_model: Some(second_model),
                apply: PatchApply::NextTurn,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(row.id, harness.agent);
    assert_eq!(
        harness
            .store
            .pending_provider_model(&harness.agent)
            .unwrap(),
        Some(second_model)
    );
    assert_eq!(
        harness.store.delivery_model(&harness.agent).unwrap(),
        Some(harness.provider_model),
        "the running turn keeps its model"
    );

    release.notify_one();
    running.await.unwrap().unwrap();

    assert_eq!(
        harness.store.delivery_model(&harness.agent).unwrap(),
        Some(second_model)
    );
    assert_eq!(
        harness
            .store
            .pending_provider_model(&harness.agent)
            .unwrap(),
        None
    );
    assert_eq!(harness.requests.lock().unwrap().len(), 2);
    let journal = harness.journal();
    assert_eq!(journal.request_config().provider_model, Some(second_model));
    let last = serde_json::to_string(&harness.requests.lock().unwrap()[1]["messages"]).unwrap();
    assert!(last.contains("two"));
}

#[tokio::test]
async fn deferred_model_change_only_supports_the_model() {
    let harness = Harness::new(Vec::new()).await;
    let error = harness
        .engine
        .patch_agent(
            &harness.agent,
            escapement::runtime::PatchAgent {
                provider_model: Some(harness.provider_model),
                instructions: Some("changed".into()),
                apply: escapement::runtime::PatchApply::NextTurn,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(error, Error::InvalidArgument(_)));
    assert_eq!(
        harness
            .store
            .pending_provider_model(&harness.agent)
            .unwrap(),
        None
    );
}
