//! The journal state machine. These tests are the contract: if an invariant here
//! changes, the session format changed.

use escapement::session::{
    COMPILE_VERSION, Call, CallRef, Capabilities, Content, DeliveryRef, Effect, Event, Finish,
    Inject, Outcome, RequestSnapshot, Session, ToolDecl, ToolOutcome, compile,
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

fn start_turn(session: &mut Session) -> u64 {
    start_turn_version(session, COMPILE_VERSION)
}

fn start_turn_version(session: &mut Session, compile_version: u32) -> u64 {
    let config = session.state().config().unwrap();
    let run = session.state().run().unwrap();
    let context = session.last_seq();
    session
        .append(
            Event::AssistantStart {
                run,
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

fn reply(session: &mut Session, text: &str) {
    let assistant = start_turn(session);
    session
        .append(
            Event::AssistantFinished {
                assistant,
                status: Outcome::Completed,
                finish: Some(Finish::Stop),
                text: text.to_string(),
                reasoning: String::new(),
                calls: Vec::new(),
                response: Default::default(),
            },
            at(),
        )
        .unwrap();
}

fn checkpoint_start(session: &mut Session, keep_from: u64) -> u64 {
    session
        .append(
            Event::CheckpointStart {
                context: session.last_seq(),
                keep_from,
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
        .unwrap()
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

    // Format 1 is retired: it is refused, not translated on read.
    let session = Session::create("s1", "/work", &at(), Limits::default()).unwrap();
    let mut entries = session.entries().to_vec();
    entries[0].event = Event::SessionCreated {
        format_version: 1,
        id: "s1".into(),
        cwd: "/work".into(),
    };
    let err = Session::open("s1", entries, Limits::default()).unwrap_err();
    assert!(matches!(
        err,
        Error::FormatVersion {
            found: 1,
            expected: 2
        }
    ));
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
    session.append(Event::RunStart {}, at()).unwrap();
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
    let err = session.append(Event::RunStart {}, at()).unwrap_err();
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
    session.append(Event::RunStart {}, at()).unwrap();
    let assistant = start_turn(&mut session);
    let call = Call {
        name: "bash".into(),
        arguments: json!({ "path": "/work" }),
        wire_id: "w1".into(),
    };
    session
        .append(
            Event::AssistantFinished {
                assistant,
                status: Outcome::Completed,
                finish: Some(Finish::ToolCalls),
                text: String::new(),
                reasoning: String::new(),
                calls: vec![call],
                response: Default::default(),
            },
            at(),
        )
        .unwrap();

    let err = session
        .append(
            Event::AssistantStart {
                run: session.state().run().unwrap(),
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
                trace: Vec::new(),
                store: Default::default(),
                elapsed_ms: None,
            },
            at(),
        )
        .unwrap();
    start_turn(&mut session);
}

#[test]
fn finish_must_match_the_calls() {
    let mut session = configured();
    user(&mut session, "hi");
    session.append(Event::RunStart {}, at()).unwrap();
    let assistant = start_turn(&mut session);
    let err = session
        .append(
            Event::AssistantFinished {
                assistant,
                status: Outcome::Completed,
                finish: Some(Finish::Stop),
                text: String::new(),
                reasoning: String::new(),
                calls: vec![Call {
                    name: "read".into(),
                    arguments: json!({ "path": "/work/a" }),
                    wire_id: "w1".into(),
                }],
                response: Default::default(),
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
fn wire_ids_are_unique_across_the_session() {
    let mut session = configured();
    for round in 0..2 {
        user(&mut session, "go");
        session.append(Event::RunStart {}, at()).unwrap();
        let assistant = start_turn(&mut session);
        let result = session.append(
            Event::AssistantFinished {
                assistant,
                status: Outcome::Completed,
                finish: Some(Finish::ToolCalls),
                text: String::new(),
                reasoning: String::new(),
                calls: vec![Call {
                    name: "read".into(),
                    arguments: json!({ "path": "/work/a" }),
                    wire_id: "same".into(),
                }],
                response: Default::default(),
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
                    trace: Vec::new(),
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
    session.append(Event::RunStart {}, at()).unwrap();
    let assistant = start_turn(&mut session);
    session
        .append(
            Event::AssistantFinished {
                assistant,
                status: Outcome::Completed,
                finish: Some(Finish::ToolCalls),
                text: String::new(),
                reasoning: String::new(),
                calls: vec![Call {
                    name: "nope".into(),
                    arguments: json!({}),
                    wire_id: "w1".into(),
                }],
                response: Default::default(),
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
                trace: Vec::new(),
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
                trace: Vec::new(),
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
    session.append(Event::RunStart {}, at()).unwrap();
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
    session.append(Event::RunStart {}, at()).unwrap();
    let mut config = session.state().config().unwrap();
    config.tools -= 1;
    let err = session
        .append(
            Event::AssistantStart {
                run: session.state().run().unwrap(),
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
fn a_completed_checkpoint_needs_a_summary() {
    let mut session = configured();
    user(&mut session, "hi");
    session.append(Event::RunStart {}, at()).unwrap();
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
    let keep_from = session.last_seq() + 1;
    user(&mut session, "next");
    let checkpoint = checkpoint_start(&mut session, keep_from);
    let err = session
        .append(
            Event::CheckpointEnd {
                checkpoint,
                status: Outcome::Completed,
                summary: None,
                usage: None,
            },
            at(),
        )
        .unwrap_err();
    assert!(matches!(
        err,
        Error::Invalid {
            reason: "checkpoint outcome and summary disagree",
            ..
        }
    ));
}

#[test]
fn a_failed_checkpoint_does_not_move_the_floor() {
    let mut session = configured();
    user(&mut session, "hi");
    session.append(Event::RunStart {}, at()).unwrap();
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
    let keep_from = session.last_seq() + 1;
    user(&mut session, "next");
    let checkpoint = checkpoint_start(&mut session, keep_from);
    session
        .append(
            Event::CheckpointEnd {
                checkpoint,
                status: Outcome::Failed,
                summary: None,
                usage: None,
            },
            at(),
        )
        .unwrap();
    assert_eq!(session.state().floor(), 0);
    assert!(session.state().latest_compaction().is_none());
}

#[test]
fn a_completed_checkpoint_moves_the_floor_and_hides_older_turns() {
    let mut session = configured();
    user(&mut session, "old question");
    session.append(Event::RunStart {}, at()).unwrap();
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
    let checkpoint = checkpoint_start(&mut session, keep_from);
    session
        .append(
            Event::CheckpointEnd {
                checkpoint,
                status: Outcome::Completed,
                summary: Some("## Goal\nfinish the task".into()),
                usage: None,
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
    let historical = session.prefix(checkpoint - 1).unwrap();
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
    session.append(Event::RunStart {}, at()).unwrap();
    let assistant = start_turn(&mut session);
    session
        .append(
            Event::AssistantFinished {
                assistant,
                status: Outcome::Completed,
                finish: Some(Finish::ToolCalls),
                text: "reading".into(),
                reasoning: String::new(),
                calls: vec![Call {
                    name: "read".into(),
                    arguments: json!({ "path": "/work/a" }),
                    wire_id: "w1".into(),
                }],
                response: Default::default(),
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
                trace: Vec::new(),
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
    session.append(Event::RunStart {}, at()).unwrap();
    let assistant = start_turn(&mut session);
    session
        .append(
            Event::AssistantFinished {
                assistant,
                status: Outcome::Completed,
                finish: Some(Finish::ToolCalls),
                text: String::new(),
                reasoning: String::new(),
                calls: ["pic", "note"]
                    .map(|name| Call {
                        name: "read".into(),
                        arguments: json!({ "path": name }),
                        wire_id: name.into(),
                    })
                    .to_vec(),
                response: Default::default(),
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
                    trace: Vec::new(),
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
}

#[test]
fn an_interrupted_turn_stays_in_journal_but_not_in_the_current_projection() {
    let mut session = configured();
    user(&mut session, "go");
    session.append(Event::RunStart {}, at()).unwrap();
    let assistant = start_turn(&mut session);
    session
        .append(
            Event::AssistantFinished {
                assistant,
                status: Outcome::Interrupted,
                finish: None,
                text: "partial answer".into(),
                reasoning: String::new(),
                calls: Vec::new(),
                response: Default::default(),
            },
            at(),
        )
        .unwrap();

    assert!(session.entries().iter().any(|entry| matches!(
        &entry.event,
        Event::AssistantFinished { text, .. } if text == "partial answer"
    )));
    assert_eq!(compile(&session, caps(), 1024).unwrap().messages.len(), 2);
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
fn opening_a_session_reproduces_its_state() {
    let mut session = configured();
    user(&mut session, "hi");
    session.append(Event::RunStart {}, at()).unwrap();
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
fn a_floor_must_land_on_a_user_message() {
    let mut session = configured();
    user(&mut session, "hi");
    session.append(Event::RunStart {}, at()).unwrap();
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
            Event::CheckpointStart {
                context: session.last_seq(),
                keep_from: 1,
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
            reason: "checkpoint cut must be a user message",
            ..
        }
    ));
}
