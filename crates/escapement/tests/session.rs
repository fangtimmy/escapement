//! The journal state machine. These tests are the contract: if an invariant here
//! changes, the session format changed.

use escapement::session::{
    COMPILE_VERSION, Call, CallRef, Capabilities, Content, DeliveryRef, Effect, Event, Finish,
    Inject, Outcome, Purpose, RequestSnapshot, Session, ToolDecl, ToolOutcome, compile, compile_at,
};
use escapement::{Error, Limits};
use serde_json::json;

fn at() -> String {
    "2026-01-01T00:00:00.000Z".to_string()
}

fn tool(name: &str) -> ToolDecl {
    ToolDecl {
        mcp: None,
        name: name.to_string(),
        description: "test tool".to_string(),
        parameters: json!({
            "type": "object",
            "properties": { "path": { "type": "string" } },
            "required": ["path"],
            "additionalProperties": false,
        }),
    }
}

fn caps() -> Capabilities {
    Capabilities {
        tools: true,
        images: true,
        reasoning: true,
    }
}

/// A session with configuration applied and nothing else.
fn configured() -> Session {
    let mut session = Session::create("s1", "/work", &at(), Limits::default()).unwrap();
    session
        .append(Event::ProviderModelChanged { provider_model: 1 }, at())
        .unwrap();
    session
        .append(Event::ReasoningChanged { effort: None }, at())
        .unwrap();
    session
        .append(
            Event::InstructionsChanged {
                text: "You are a test agent.".into(),
            },
            at(),
        )
        .unwrap();
    session
        .append(
            Event::ToolsChanged {
                mcp_servers: Default::default(),
                tools: vec![tool("read"), tool("bash")],
            },
            at(),
        )
        .unwrap();
    session
}

fn user(session: &mut Session, text: &str) {
    session
        .append(
            Event::UserMessage {
                content: vec![Content::text(text)],
                source: None,
                delivery: None,
            },
            at(),
        )
        .unwrap();
}

fn start_turn(session: &mut Session, purpose: Purpose) -> u64 {
    start_turn_version(session, purpose, COMPILE_VERSION)
}

fn start_turn_version(session: &mut Session, purpose: Purpose, compile_version: u32) -> u64 {
    let config = session.state().config().unwrap();
    let run = session.state().run().unwrap();
    let context = session.last_seq();
    session
        .append(
            Event::AssistantStart {
                run,
                purpose,
                context,
                config,
                request: RequestSnapshot {
                    compile_version,
                    provider_model: 1,
                    max_output_tokens: 1024,
                    context_window: 100_000,
                    capabilities: caps(),
                },
            },
            at(),
        )
        .unwrap()
}

/// One completed `compact: true` run: the machinery a compaction needs in order to finish.
fn compact_turn(session: &mut Session, summary: &str) {
    session
        .append(Event::RunStart { compact: true }, at())
        .unwrap();
    let assistant = start_turn(session, Purpose::Compaction);
    session
        .append(
            Event::AssistantDelta {
                assistant,
                text: summary.to_string(),
            },
            at(),
        )
        .unwrap();
    session
        .append(
            Event::AssistantEnd {
                assistant,
                status: Outcome::Completed,
                finish: Some(Finish::Stop),
                calls: Vec::new(),
                response: Default::default(),
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap();
    session
        .append(
            Event::RunEnd {
                run: session.state().run().unwrap(),
                status: Outcome::Completed,
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap();
}

fn reply(session: &mut Session, text: &str) {
    let assistant = start_turn(session, Purpose::Reply);
    session
        .append(
            Event::AssistantDelta {
                assistant,
                text: text.to_string(),
            },
            at(),
        )
        .unwrap();
    session
        .append(
            Event::AssistantEnd {
                assistant,
                status: Outcome::Completed,
                finish: Some(Finish::Stop),
                calls: Vec::new(),
                response: Default::default(),
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap();
}

#[test]
fn first_entry_must_create_the_session() {
    let limits = Limits::default();
    let session = Session::create("s1", "/work", &at(), limits.clone()).unwrap();
    assert_eq!(session.last_seq(), 0);
    assert_eq!(session.id(), "s1");

    let mut bad = Session::create("s2", "/work", &at(), limits.clone()).unwrap();
    // A second header is refused even though it is a `session.created`.
    let err = bad
        .append(
            Event::SessionCreated {
                format_version: 1,
                id: "other".into(),
                cwd: "/other".into(),
            },
            at(),
        )
        .unwrap_err();
    assert!(matches!(err, Error::Invalid { .. }));
}

#[test]
fn unknown_format_version_is_refused_on_open() {
    let limits = Limits::default();
    let session = Session::create("s1", "/work", &at(), limits.clone()).unwrap();
    let mut entries = session.entries().to_vec();
    entries[0].event = Event::SessionCreated {
        format_version: 99,
        id: "s1".into(),
        cwd: "/work".into(),
    };
    let err = Session::open("s1", entries, limits).unwrap_err();
    assert!(matches!(err, Error::FormatVersion { found: 99, .. }));
    let _ = session;
}

#[test]
fn a_gap_in_the_journal_is_refused() {
    let mut session = configured();
    user(&mut session, "hello");
    let mut entries = session.entries().to_vec();
    entries.remove(2);
    let err = Session::open("s1", entries, Limits::default()).unwrap_err();
    assert!(matches!(err, Error::Gap { .. }));
}

#[test]
fn configuration_changes_only_at_a_run_boundary() {
    let mut session = configured();
    user(&mut session, "hi");
    session
        .append(Event::RunStart { compact: false }, at())
        .unwrap();
    let err = session
        .append(
            Event::InstructionsChanged {
                text: "different".into(),
            },
            at(),
        )
        .unwrap_err();
    assert!(matches!(err, Error::Invalid { .. }));
}

#[test]
fn a_run_needs_input() {
    let mut session = configured();
    let err = session
        .append(Event::RunStart { compact: false }, at())
        .unwrap_err();
    assert!(matches!(
        err,
        Error::Invalid {
            reason: "run starts without input",
            ..
        }
    ));
}

#[test]
fn a_turn_cannot_start_before_tools_settle() {
    let mut session = configured();
    user(&mut session, "run ls");
    session
        .append(Event::RunStart { compact: false }, at())
        .unwrap();
    let assistant = start_turn(&mut session, Purpose::Reply);
    let call = Call {
        name: "bash".into(),
        arguments: json!({ "path": "/work" }),
        wire_id: "w1".into(),
    };
    session
        .append(
            Event::AssistantEnd {
                assistant,
                status: Outcome::Completed,
                finish: Some(Finish::ToolCalls),
                calls: vec![call],
                response: Default::default(),
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap();

    let err = session
        .append(
            Event::AssistantStart {
                run: session.state().run().unwrap(),
                purpose: Purpose::Reply,
                context: session.last_seq(),
                config: session.state().config().unwrap(),
                request: RequestSnapshot {
                    compile_version: COMPILE_VERSION,
                    provider_model: 1,
                    max_output_tokens: 1024,
                    context_window: 100_000,
                    capabilities: caps(),
                },
            },
            at(),
        )
        .unwrap_err();
    assert!(matches!(
        err,
        Error::Invalid {
            reason: "turn starts before tools settle",
            ..
        }
    ));

    let call_ref = CallRef {
        assistant,
        index: 0,
    };
    session
        .append(
            Event::ToolStart {
                call: call_ref,
                idempotency_key: None,
            },
            at(),
        )
        .unwrap();
    session
        .append(
            Event::ToolEnd {
                call: call_ref,
                status: ToolOutcome::Completed,
                effect: Effect::None,
                content: vec![Content::text("total 0")],
                store: Default::default(),
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap();
    start_turn(&mut session, Purpose::Reply);
}

#[test]
fn thinking_must_close_before_the_turn_ends() {
    let mut session = configured();
    user(&mut session, "hi");
    session
        .append(Event::RunStart { compact: false }, at())
        .unwrap();
    let assistant = start_turn(&mut session, Purpose::Reply);
    session
        .append(
            Event::ThinkingStart {
                assistant,
                source: None,
            },
            at(),
        )
        .unwrap();
    let err = session
        .append(
            Event::AssistantEnd {
                assistant,
                status: Outcome::Completed,
                finish: Some(Finish::Stop),
                calls: Vec::new(),
                response: Default::default(),
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap_err();
    assert!(matches!(
        err,
        Error::Invalid {
            reason: "thinking must end first",
            ..
        }
    ));
}

#[test]
fn a_completed_turn_cannot_rest_on_interrupted_thinking() {
    let mut session = configured();
    user(&mut session, "hi");
    session
        .append(Event::RunStart { compact: false }, at())
        .unwrap();
    let assistant = start_turn(&mut session, Purpose::Reply);
    session
        .append(
            Event::ThinkingStart {
                assistant,
                source: None,
            },
            at(),
        )
        .unwrap();
    let thinking = session.last_seq();
    session
        .append(
            Event::ThinkingEnd {
                thinking,
                status: Outcome::Interrupted,
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap();
    let err = session
        .append(
            Event::AssistantEnd {
                assistant,
                status: Outcome::Completed,
                finish: Some(Finish::Stop),
                calls: Vec::new(),
                response: Default::default(),
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap_err();
    assert!(matches!(
        err,
        Error::Invalid {
            reason: "completed assistant has interrupted thinking",
            ..
        }
    ));
}

#[test]
fn finish_must_match_the_calls() {
    let mut session = configured();
    user(&mut session, "hi");
    session
        .append(Event::RunStart { compact: false }, at())
        .unwrap();
    let assistant = start_turn(&mut session, Purpose::Reply);
    let err = session
        .append(
            Event::AssistantEnd {
                assistant,
                status: Outcome::Completed,
                finish: Some(Finish::Stop),
                calls: vec![Call {
                    name: "read".into(),
                    arguments: json!({ "path": "/work/a" }),
                    wire_id: "w1".into(),
                }],
                response: Default::default(),
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap_err();
    assert!(matches!(
        err,
        Error::Invalid {
            reason: "inconsistent finish",
            ..
        }
    ));
}

#[test]
fn deltas_are_bounded() {
    let mut session = configured();
    user(&mut session, "hi");
    session
        .append(Event::RunStart { compact: false }, at())
        .unwrap();
    let assistant = start_turn(&mut session, Purpose::Reply);
    let err = session
        .append(
            Event::AssistantDelta {
                assistant,
                text: "x".repeat(1024 * 1024),
            },
            at(),
        )
        .unwrap_err();
    assert!(matches!(err, Error::Limit { .. }));
}

#[test]
fn wire_ids_are_unique_across_the_session() {
    let mut session = configured();
    for round in 0..2 {
        user(&mut session, "go");
        session
            .append(Event::RunStart { compact: false }, at())
            .unwrap();
        let assistant = start_turn(&mut session, Purpose::Reply);
        let result = session.append(
            Event::AssistantEnd {
                assistant,
                status: Outcome::Completed,
                finish: Some(Finish::ToolCalls),
                calls: vec![Call {
                    name: "read".into(),
                    arguments: json!({ "path": "/work/a" }),
                    wire_id: "same".into(),
                }],
                response: Default::default(),
                elapsed_ms: None,
            },
            at(),
        );
        if round == 0 {
            result.unwrap();
            let _ = session.append(
                Event::ToolEnd {
                    call: CallRef {
                        assistant,
                        index: 0,
                    },
                    status: ToolOutcome::Rejected,
                    effect: Effect::None,
                    content: vec![Content::text("rejected")],
                    store: Default::default(),
                    elapsed_ms: None,
                },
                at(),
            );
            session
                .append(
                    Event::RunEnd {
                        run: session.state().run().unwrap(),
                        status: Outcome::Completed,
                        elapsed_ms: None,
                    },
                    at(),
                )
                .unwrap();
        } else {
            assert!(matches!(result.unwrap_err(), Error::Invalid { .. }));
        }
    }
}

#[test]
fn a_delivery_is_consumed_at_most_once() {
    let mut session = configured();
    let delivery = DeliveryRef {
        id: "d1".into(),
        inject: Inject::Turn,
    };
    session
        .append(
            Event::UserMessage {
                content: vec![Content::text("first")],
                source: None,
                delivery: Some(delivery.clone()),
            },
            at(),
        )
        .unwrap();
    let err = session
        .append(
            Event::UserMessage {
                content: vec![Content::text("second")],
                source: None,
                delivery: Some(delivery),
            },
            at(),
        )
        .unwrap_err();
    assert!(matches!(
        err,
        Error::Invalid {
            reason: "delivery already consumed",
            ..
        }
    ));
}

#[test]
fn a_rejected_call_needs_no_start_and_no_effect() {
    let mut session = configured();
    user(&mut session, "go");
    session
        .append(Event::RunStart { compact: false }, at())
        .unwrap();
    let assistant = start_turn(&mut session, Purpose::Reply);
    session
        .append(
            Event::AssistantEnd {
                assistant,
                status: Outcome::Completed,
                finish: Some(Finish::ToolCalls),
                calls: vec![Call {
                    name: "nope".into(),
                    arguments: json!({}),
                    wire_id: "w1".into(),
                }],
                response: Default::default(),
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap();
    let call = CallRef {
        assistant,
        index: 0,
    };
    let err = session
        .append(
            Event::ToolEnd {
                call,
                status: ToolOutcome::Rejected,
                effect: Effect::Applied,
                content: vec![Content::text("x")],
                store: Default::default(),
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap_err();
    assert!(matches!(err, Error::Invalid { .. }));

    session
        .append(
            Event::ToolEnd {
                call,
                status: ToolOutcome::Rejected,
                effect: Effect::None,
                content: vec![Content::text("unknown tool")],
                store: Default::default(),
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap();
    assert!(session.state().is_step_boundary());
}

#[test]
fn step_input_is_allowed_inside_a_run() {
    let mut session = configured();
    user(&mut session, "first");
    session
        .append(Event::RunStart { compact: false }, at())
        .unwrap();
    reply(&mut session, "working");
    // Turn boundary, run still open: this is the step-injection point.
    user(&mut session, "steer");
    reply(&mut session, "done");
    session
        .append(
            Event::RunEnd {
                run: session.state().run().unwrap(),
                status: Outcome::Completed,
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap();
    assert!(session.state().is_boundary());
}

#[test]
fn config_drift_is_refused() {
    let mut session = configured();
    user(&mut session, "hi");
    session
        .append(Event::RunStart { compact: false }, at())
        .unwrap();
    let mut config = session.state().config().unwrap();
    config.tools -= 1;
    let err = session
        .append(
            Event::AssistantStart {
                run: session.state().run().unwrap(),
                purpose: Purpose::Reply,
                context: session.last_seq(),
                config,
                request: RequestSnapshot {
                    compile_version: COMPILE_VERSION,
                    provider_model: 1,
                    max_output_tokens: 1024,
                    context_window: 100_000,
                    capabilities: caps(),
                },
            },
            at(),
        )
        .unwrap_err();
    assert!(matches!(
        err,
        Error::Invalid {
            reason: "config drift",
            ..
        }
    ));
}

#[test]
fn compaction_needs_a_wrapping_run_and_a_summary() {
    let mut session = configured();
    user(&mut session, "hi");
    session
        .append(Event::RunStart { compact: false }, at())
        .unwrap();
    reply(&mut session, "hello");
    session
        .append(
            Event::RunEnd {
                run: session.state().run().unwrap(),
                status: Outcome::Completed,
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap();

    let compaction = session
        .append(
            Event::CompactionStart {
                context: session.last_seq(),
                keep_from: Some(5),
            },
            at(),
        )
        .unwrap();
    compact_turn(&mut session, "## Goal\nsummary");
    let err = session
        .append(
            Event::CompactionEnd {
                compaction,
                status: Outcome::Completed,
                summary: None,
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap_err();
    assert!(matches!(
        err,
        Error::Invalid {
            reason: "completed compaction without summary",
            ..
        }
    ));
}

#[test]
fn a_failed_compaction_does_not_move_the_floor() {
    let mut session = configured();
    user(&mut session, "hi");
    session
        .append(Event::RunStart { compact: false }, at())
        .unwrap();
    reply(&mut session, "hello");
    session
        .append(
            Event::RunEnd {
                run: session.state().run().unwrap(),
                status: Outcome::Completed,
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap();
    let compaction = session
        .append(
            Event::CompactionStart {
                context: session.last_seq(),
                keep_from: Some(5),
            },
            at(),
        )
        .unwrap();
    compact_turn(&mut session, "## Goal\nsummary");
    session
        .append(
            Event::CompactionEnd {
                compaction,
                status: Outcome::Failed,
                summary: None,
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap();
    assert_eq!(session.state().floor(), 0);
    assert!(session.state().latest_compaction().is_none());
}

#[test]
fn a_completed_compaction_moves_the_floor_and_hides_older_turns() {
    let mut session = configured();
    user(&mut session, "old question");
    session
        .append(Event::RunStart { compact: false }, at())
        .unwrap();
    reply(&mut session, "old answer");
    session
        .append(
            Event::RunEnd {
                run: session.state().run().unwrap(),
                status: Outcome::Completed,
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap();

    let keep_from = session.last_seq() + 1;
    user(&mut session, "new question");
    let compaction = session
        .append(
            Event::CompactionStart {
                context: session.last_seq(),
                keep_from: Some(keep_from),
            },
            at(),
        )
        .unwrap();
    // The compaction summarises inside its own run.
    session
        .append(Event::RunStart { compact: true }, at())
        .unwrap();
    let assistant = start_turn(&mut session, Purpose::Compaction);
    session
        .append(
            Event::AssistantDelta {
                assistant,
                text: "## Goal\nfinish the task".into(),
            },
            at(),
        )
        .unwrap();
    session
        .append(
            Event::AssistantEnd {
                assistant,
                status: Outcome::Completed,
                finish: Some(Finish::Stop),
                calls: Vec::new(),
                response: Default::default(),
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap();
    session
        .append(
            Event::RunEnd {
                run: session.state().run().unwrap(),
                status: Outcome::Completed,
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap();
    session
        .append(
            Event::CompactionEnd {
                compaction,
                status: Outcome::Completed,
                summary: Some("## Goal\nfinish the task".into()),
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap();

    assert_eq!(session.state().floor(), keep_from);
    let compiled = compile(&session, caps(), 1024).unwrap();
    let rendered = serde_json::to_string(&compiled.messages).unwrap();
    assert!(rendered.contains("compacted into the following summary"));
    assert!(rendered.contains("finish the task"));
    assert!(!rendered.contains("old question"));
    assert!(rendered.contains("new question"));
    let historical = session.prefix(compaction - 1).unwrap();
    assert_eq!(historical.state().floor(), 0);
    let before = compile(&historical, caps(), 1024).unwrap();
    let before = serde_json::to_string(&before.messages).unwrap();
    assert!(before.contains("old question"));
    assert!(!before.contains("compacted into the following summary"));
}

#[test]
fn compile_maps_roles_and_tools() {
    let mut session = configured();
    user(&mut session, "read a file");
    session
        .append(Event::RunStart { compact: false }, at())
        .unwrap();
    let assistant = start_turn(&mut session, Purpose::Reply);
    session
        .append(
            Event::AssistantDelta {
                assistant,
                text: "reading".into(),
            },
            at(),
        )
        .unwrap();
    session
        .append(
            Event::AssistantEnd {
                assistant,
                status: Outcome::Completed,
                finish: Some(Finish::ToolCalls),
                calls: vec![Call {
                    name: "read".into(),
                    arguments: json!({ "path": "/work/a" }),
                    wire_id: "w1".into(),
                }],
                response: Default::default(),
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap();
    session
        .append(
            Event::ToolEnd {
                call: CallRef {
                    assistant,
                    index: 0,
                },
                status: ToolOutcome::Completed,
                effect: Effect::None,
                content: vec![Content::text("hello")],
                store: Default::default(),
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap();

    let compiled = compile(&session, caps(), 2048).unwrap();
    let roles: Vec<&str> = compiled
        .messages
        .iter()
        .filter_map(|message| message.get("role").and_then(|role| role.as_str()))
        .collect();
    assert_eq!(roles, vec!["system", "user", "assistant", "tool"]);

    let assistant = &compiled.messages[2];
    assert_eq!(assistant["content"][0]["text"], "reading");
    assert_eq!(assistant["tool_calls"][0]["function"]["name"], "read");
    assert_eq!(assistant["tool_calls"][0]["id"], "w1");
    let tool = &compiled.messages[3];
    assert_eq!(tool["tool_call_id"], "w1");
    assert_eq!(tool["content"], "hello");

    let body = compiled.to_body("magpie/some-model", true);
    assert_eq!(body["model"], "magpie/some-model");
    assert_eq!(body["tools"][0]["function"]["name"], "read");
    assert_eq!(body["stream"], true);
}

#[test]
fn a_tool_batch_stays_contiguous_even_when_its_first_result_has_an_image() {
    let mut session = configured();
    user(&mut session, "read two files");
    session
        .append(Event::RunStart { compact: false }, at())
        .unwrap();
    let assistant = start_turn(&mut session, Purpose::Reply);
    session
        .append(
            Event::AssistantEnd {
                assistant,
                status: Outcome::Completed,
                finish: Some(Finish::ToolCalls),
                calls: ["pic", "note"]
                    .map(|name| Call {
                        name: "read".into(),
                        arguments: json!({ "path": name }),
                        wire_id: name.into(),
                    })
                    .to_vec(),
                response: Default::default(),
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap();
    for (index, content) in [
        Content::Image {
            mime_type: "image/png".into(),
            data: "AAAA".into(),
            detail: None,
        },
        Content::text("note"),
    ]
    .into_iter()
    .enumerate()
    {
        session
            .append(
                Event::ToolEnd {
                    call: CallRef { assistant, index },
                    status: ToolOutcome::Completed,
                    effect: Effect::None,
                    content: vec![content],
                    store: Default::default(),
                    elapsed_ms: None,
                },
                at(),
            )
            .unwrap();
        if index == 0 {
            assert_eq!(compile(&session, caps(), 1024).unwrap().messages.len(), 2);
        }
    }
    let compiled = compile(&session, caps(), 1024).unwrap();
    assert_eq!(
        compiled
            .messages
            .iter()
            .map(|m| m["role"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["system", "user", "assistant", "tool", "tool", "user"]
    );
    assert_eq!(compiled.messages[3]["tool_call_id"], "pic");
    assert_eq!(compiled.messages[4]["tool_call_id"], "note");
    assert_eq!(compiled.messages[5]["content"][1]["type"], "image_url");
    let legacy = start_turn_version(&mut session, Purpose::Reply, 1);
    let rebuilt = compile_at(&session, legacy).unwrap();
    assert_eq!(rebuilt.messages[4]["role"], "user");
    assert_eq!(rebuilt.messages[5]["tool_call_id"], "note");
}

#[test]
fn an_interrupted_turn_stays_in_journal_but_not_in_the_current_projection() {
    let mut session = configured();
    user(&mut session, "go");
    session
        .append(Event::RunStart { compact: false }, at())
        .unwrap();
    let assistant = start_turn(&mut session, Purpose::Reply);
    session
        .append(
            Event::ThinkingStart {
                assistant,
                source: None,
            },
            at(),
        )
        .unwrap();
    let thinking = session.last_seq();
    session
        .append(
            Event::ThinkingDelta {
                thinking,
                text: "half a thought".into(),
            },
            at(),
        )
        .unwrap();
    session
        .append(
            Event::ThinkingEnd {
                thinking,
                status: Outcome::Interrupted,
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap();
    session
        .append(
            Event::AssistantDelta {
                assistant,
                text: "partial answer".into(),
            },
            at(),
        )
        .unwrap();
    session
        .append(
            Event::AssistantEnd {
                assistant,
                status: Outcome::Interrupted,
                finish: None,
                calls: vec![Call {
                    name: "bash".into(),
                    arguments: json!({ "path": "/work" }),
                    wire_id: "w9".into(),
                }],
                response: Default::default(),
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap();

    assert!(session.entries().iter().any(|entry| matches!(&entry.event, Event::AssistantDelta { text, .. } if text == "partial answer")));
    assert_eq!(compile(&session, caps(), 1024).unwrap().messages.len(), 2);
    let legacy = start_turn_version(&mut session, Purpose::Reply, 1);
    let compiled = compile_at(&session, legacy).unwrap();
    let message = &compiled.messages[2];
    assert_eq!(message["role"], "assistant");
    assert_eq!(message["content"][0]["text"], "partial answer");
    assert!(message.get("tool_calls").is_none());
    assert!(message.get("reasoning_content").is_none());
}

#[test]
fn images_are_placeholders_without_image_support() {
    let mut session = configured();
    session
        .append(
            Event::UserMessage {
                content: vec![Content::Image {
                    mime_type: "image/png".into(),
                    data: "AAAA".into(),
                    detail: None,
                }],
                source: None,
                delivery: None,
            },
            at(),
        )
        .unwrap();

    let with_images = compile(&session, caps(), 1024).unwrap();
    let part = &with_images.messages[1]["content"][0];
    assert_eq!(part["type"], "image_url");
    assert_eq!(part["image_url"]["url"], "data:image/png;base64,AAAA");

    let mut text_only = caps();
    text_only.images = false;
    let without = compile(&session, text_only, 1024).unwrap();
    let part = &without.messages[1]["content"][0];
    assert_eq!(part["type"], "text");
    assert!(part["text"].as_str().unwrap().contains("omitted"));
}

#[test]
fn tool_schemas_outside_the_subset_are_refused() {
    let mut session = configured();
    let err = session
        .append(
            Event::ToolsChanged {
                mcp_servers: Default::default(),
                tools: vec![ToolDecl {
                    mcp: None,
                    name: "bad".into(),
                    description: String::new(),
                    parameters: json!({ "$ref": "#/definitions/x" }),
                }],
            },
            at(),
        )
        .unwrap_err();
    assert!(matches!(err, Error::Invalid { .. }));
}

#[test]
fn latest_changes_are_read_from_the_selected_prefix() {
    use escapement::session::{McpBinding, McpServer};

    let mut session = configured();
    let mut external = tool("mcp__tickets__lookup");
    external.mcp = Some(McpBinding {
        server: "tickets".into(),
        name: "lookup".into(),
    });
    let server = McpServer::StreamableHttp {
        url: "https://example.test/mcp".into(),
        bearer_token_env: None,
    };
    session
        .append(
            Event::ToolsChanged {
                mcp_servers: [("tickets".into(), server)].into(),
                tools: vec![external.clone()],
            },
            at(),
        )
        .unwrap();
    let old_head = session.last_seq() as usize;
    session
        .append(
            Event::InstructionsChanged {
                text: "Updated".into(),
            },
            at(),
        )
        .unwrap();
    session
        .append(Event::ProviderModelChanged { provider_model: 7 }, at())
        .unwrap();
    session
        .append(
            Event::ToolsChanged {
                mcp_servers: Default::default(),
                tools: vec![],
            },
            at(),
        )
        .unwrap();
    assert_eq!(session.request_config().provider_model, Some(7));
    assert!(session.request_config().tools.is_empty());

    let prefix = Session::open(
        "s1",
        session.entries()[..=old_head].to_vec(),
        Limits::default(),
    )
    .unwrap();
    assert_eq!(prefix.request_config().provider_model, Some(1));
    assert_eq!(prefix.request_config().tools, &[external]);
    let request = compile(&prefix, caps(), 1024).unwrap();
    assert!(
        request.messages[0]["content"]
            .as_str()
            .unwrap()
            .starts_with("You are a test agent.")
    );
    assert_eq!(request.tools[0].name, "mcp__tickets__lookup");
    assert!(request.tools[0].mcp.is_none());
}

#[test]
fn compaction_uses_latest_prompt_even_if_changed_after_the_message_cut() {
    use escapement::session::compile_compaction;

    let mut session = configured();
    user(&mut session, "old history");
    let keep_from = session.last_seq() + 1;
    user(&mut session, "recent history");
    session
        .append(
            Event::CompactionPromptChanged {
                text: Some("Extract only durable facts.".into()),
            },
            at(),
        )
        .unwrap();
    let request = compile_compaction(&session, keep_from, caps()).unwrap();
    assert_eq!(
        request.messages[0]["content"],
        "Extract only durable facts."
    );
    assert!(request.tools.is_empty());
    assert!(
        !json!(request.messages)
            .to_string()
            .contains("recent history")
    );

    session
        .append(Event::CompactionPromptChanged { text: None }, at())
        .unwrap();
    let request = compile_compaction(&session, keep_from, caps()).unwrap();
    assert!(
        request.messages[0]["content"]
            .as_str()
            .unwrap()
            .contains("## Goal")
    );
}

#[test]
fn opening_a_session_reproduces_its_state() {
    let mut session = configured();
    user(&mut session, "hi");
    session
        .append(Event::RunStart { compact: false }, at())
        .unwrap();
    reply(&mut session, "hello");
    session
        .append(
            Event::RunEnd {
                run: session.state().run().unwrap(),
                status: Outcome::Completed,
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap();

    let encoded = serde_json::to_vec(session.entries()).unwrap();
    let entries: Vec<escapement::Entry> = serde_json::from_slice(&encoded).unwrap();
    let reopened = Session::open("s1", entries, Limits::default()).unwrap();
    assert_eq!(reopened.last_seq(), session.last_seq());
    assert!(reopened.state().is_boundary());
    assert_eq!(
        reopened.request_config().instructions,
        Some("You are a test agent.")
    );
    assert_eq!(reopened.request_config().tools.len(), 2);
}

#[test]
fn a_compaction_without_an_inner_run_is_refused() {
    // One `compaction.start` + one `compaction.end{completed}` with a hand-written summary would
    // otherwise move the floor and delete history that no model ever saw — and the floor never
    // moves back.
    let mut session = configured();
    user(&mut session, "hi");
    session
        .append(Event::RunStart { compact: false }, at())
        .unwrap();
    reply(&mut session, "hello");
    session
        .append(
            Event::RunEnd {
                run: session.state().run().unwrap(),
                status: Outcome::Completed,
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap();
    let compaction = session
        .append(
            Event::CompactionStart {
                context: session.last_seq(),
                keep_from: Some(5),
            },
            at(),
        )
        .unwrap();
    let err = session
        .append(
            Event::CompactionEnd {
                compaction,
                status: Outcome::Completed,
                summary: Some("## Goal\npretend this was summarised".into()),
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap_err();
    assert!(matches!(
        err,
        Error::Invalid {
            reason: "compaction must contain exactly one compact run",
            ..
        }
    ));
    assert_eq!(session.state().floor(), 0);
}

#[test]
fn a_floor_must_land_on_a_user_message() {
    let mut session = configured();
    user(&mut session, "hi");
    session
        .append(Event::RunStart { compact: false }, at())
        .unwrap();
    reply(&mut session, "hello");
    session
        .append(
            Event::RunEnd {
                run: session.state().run().unwrap(),
                status: Outcome::Completed,
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap();
    // seq 1 is a config event, not a turn boundary: a floor there would start the projection
    // in the middle of a turn, permanently.
    let err = session
        .append(
            Event::CompactionStart {
                context: session.last_seq(),
                keep_from: Some(1),
            },
            at(),
        )
        .unwrap_err();
    assert!(matches!(
        err,
        Error::Invalid {
            reason: "keep_from must be a user message",
            ..
        }
    ));
}
