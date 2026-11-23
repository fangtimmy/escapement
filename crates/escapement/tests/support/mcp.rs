//! A stateful MCP fixture and test cases that go through the real HTTP transport.

use super::*;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::{Json, Router, routing::post};
use escapement::runtime::PatchAgent;
use serde_json::Value;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Clone, Copy)]
enum Behavior {
    Reply,
    Expire,
    Wait,
}

#[derive(Clone)]
struct Server {
    behavior: Behavior,
    label: &'static str,
    initialized: Arc<AtomicUsize>,
    calls: Arc<Mutex<Vec<(String, Value)>>>,
    called: Arc<tokio::sync::Notify>,
}

struct Fixture {
    url: String,
    server: Server,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Fixture {
    async fn start(label: &'static str, behavior: Behavior) -> Self {
        let server = Server {
            behavior,
            label,
            initialized: Arc::default(),
            calls: Arc::default(),
            called: Arc::default(),
        };
        let app = Router::new()
            .route(
                "/mcp",
                post(handle).delete(|| async { StatusCode::NO_CONTENT }),
            )
            .with_state(server.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/mcp", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self { url, server, task }
    }

    fn input(&self, allowed_tools: &[&str]) -> Value {
        json!({"tickets": {
            "transport": "streamable_http", "url": self.url, "allowed_tools": allowed_tools
        }})
    }
}

async fn handle(
    State(server): State<Server>,
    headers: HeaderMap,
    Json(rpc): Json<Value>,
) -> Response {
    let id = &rpc["id"];
    let result = |value| json!({"jsonrpc":"2.0", "id": id, "result":value});
    let session = || {
        headers
            .get("mcp-session-id")
            .unwrap()
            .to_str()
            .unwrap()
            .to_string()
    };
    match rpc["method"].as_str().unwrap() {
        "server/discover" => Json(
            json!({"jsonrpc":"2.0", "id":id, "error":{"code":-32601,"message":"not supported"}}),
        )
        .into_response(),
        "initialize" => {
            let num = 1 + server.initialized.fetch_add(1, Ordering::Relaxed);
            (
                [("mcp-session-id", format!("session-{num}"))],
                Json(result(json!({
                    "protocolVersion":"2025-06-18", "capabilities":{"tools":{"listChanged":true}},
                    "serverInfo":{"name":"fixture","version":"1.0"}
                }))),
            )
                .into_response()
        }
        "notifications/initialized" | "notifications/cancelled" => {
            StatusCode::ACCEPTED.into_response()
        }
        "tools/list" => {
            assert!(session().starts_with("session-"));
            let page = if rpc["params"]["cursor"] == "page-two" {
                json!({"tools":[{"name":"lookup", "description":server.label, "inputSchema":{
                    "type":"object", "properties":{"id":{"type":"string"}}, "required":["id"]
                }}]})
            } else {
                json!({"tools":[{"name":"skip", "inputSchema":{"type":"object"}}], "nextCursor":"page-two"})
            };
            Json(result(page)).into_response()
        }
        "tools/call" => {
            server
                .calls
                .lock()
                .unwrap()
                .push((session(), rpc["params"].clone()));
            server.called.notify_one();
            match server.behavior {
                Behavior::Reply => (
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    format!(
                        "event: message\ndata: {}\n\n",
                        result(json!({"content":[{"type":"text","text":server.label}]}))
                    ),
                )
                    .into_response(),
                Behavior::Expire => StatusCode::NOT_FOUND.into_response(),
                Behavior::Wait => std::future::pending().await,
            }
        }
        method => panic!("unexpected method {method}"),
    }
}

fn scripted_call(wire_id: &str) -> Scripted {
    Scripted {
        calls: vec![Call {
            name: "mcp__tickets__lookup".into(),
            arguments: json!({"id":"T1"}),
            wire_id: wire_id.into(),
        }],
        ..Default::default()
    }
}

fn done() -> Scripted {
    Scripted {
        text: "done".into(),
        ..Default::default()
    }
}

async fn attach(h: &Harness, fixture: &Fixture) {
    h.engine
        .patch_agent(
            &h.agent,
            serde_json::from_value(json!({
                "mcp_servers":fixture.input(&["lookup"])
            }))
            .unwrap(),
        )
        .await
        .unwrap();
}

fn assert_result(journal: &escapement::Session, status: ToolOutcome, text: &str) {
    assert!(journal.entries().iter().any(|e| matches!(&e.event,
        Event::ToolEnd { status: actual, effect: Effect::Unknown, content, .. }
            if *actual == status && content.iter().any(|part| part.as_text().is_some_and(|s| s.contains(text)))
    )));
}

#[tokio::test]
async fn mcp_catalog_is_frozen_in_one_tools_event_and_connections_are_session_scoped() {
    let fixture = Fixture::start("ticket result", Behavior::Reply).await;
    let h = Harness::new(vec![
        scripted_call("a"),
        scripted_call("b"),
        done(),
        scripted_call("c"),
        done(),
    ])
    .await;
    let a = &h.agent;
    attach(&h, &fixture).await;
    let b = h.engine.create_agent(serde_json::from_value(json!({
        "name":"another", "instructions":"another prompt", "provider_model":h.provider_model,
        "code_mode":false, "tools":[], "mcp_servers":fixture.input(&["lookup"]), "compaction_prompt":"another summary"
    })).unwrap()).await.unwrap();
    for agent in [a, &b.id] {
        h.engine
            .enqueue(
                agent,
                Delivery {
                    id: None,
                    inject: Inject::Turn,
                    content: vec![Content::text("Find the ticket")],
                    source: None,
                },
            )
            .unwrap();
        h.engine.run(agent).await.unwrap();
        assert_result(
            &h.engine.load(agent).unwrap(),
            ToolOutcome::Completed,
            "ticket result",
        );
    }
    let journal = h.engine.load(a).unwrap();
    let keys: Vec<&str> = journal
        .entries()
        .iter()
        .filter_map(|e| match &e.event {
            Event::ToolStart {
                idempotency_key, ..
            } => idempotency_key.as_deref(),
            _ => None,
        })
        .collect();
    let calls = fixture.server.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[0].0, calls[1].0);
    assert_ne!(calls[1].0, calls[2].0);
    assert_eq!(calls[0].1["name"], "lookup");
    assert_eq!(calls[0].1["arguments"]["id"], "T1");
    assert_eq!(calls[0].1["_meta"]["escapement/idempotencyKey"], keys[0]);
    assert_eq!(calls[0].1["_meta"]["escapement/sessionId"], journal.id());
    assert_ne!(keys[0], keys[1]);
    assert_eq!(
        h.engine
            .load(&b.id)
            .unwrap()
            .request_config()
            .compaction_prompt,
        Some("another summary")
    );
    let requests = h.requests.lock().unwrap();
    for (index, num_tools) in [(0, 5), (3, 1)] {
        let declared = requests[index]["tools"].as_array().unwrap();
        assert_eq!(declared.len(), num_tools);
        assert_eq!(
            declared.last().unwrap()["function"]["name"],
            "mcp__tickets__lookup"
        );
        let payload = requests[index].to_string();
        assert!(!payload.contains(&fixture.url));
        assert!(!payload.contains("mcp__tickets__skip"));
    }
}

#[tokio::test]
async fn mcp_patch_is_atomic_and_can_clear_or_rewind_the_catalog() {
    let fixture = Fixture::start("ticket result", Behavior::Reply).await;
    let h = Harness::new(vec![]).await;
    attach(&h, &fixture).await;
    let before = h.engine.load(&h.agent).unwrap().last_seq();
    for invalid in [
        json!({"instructions":"not written", "mcp_servers":fixture.input(&["absent"])}),
        json!({"instructions":"not written", "mcp_servers":{}, "compaction_prompt":"  "}),
    ] {
        assert!(
            h.engine
                .patch_agent(&h.agent, serde_json::from_value(invalid).unwrap())
                .await
                .is_err()
        );
        assert_eq!(h.engine.load(&h.agent).unwrap().last_seq(), before);
    }
    let patch: PatchAgent = serde_json::from_value(
        json!({"instructions":"new", "mcp_servers":{}, "compaction_prompt":"summary"}),
    )
    .unwrap();
    let agent = h.engine.patch_agent(&h.agent, patch).await.unwrap();
    let latest = h.engine.load(&h.agent).unwrap();
    assert_eq!(latest.request_config().tools.len(), 4);
    assert_eq!(latest.request_config().instructions, Some("new"));
    h.engine.rewind(&agent.session_id, before).unwrap();
    let reopened = h.engine.load(&h.agent).unwrap();
    let config = reopened.request_config();
    assert_eq!(config.instructions, Some("You are a test agent."));
    assert_eq!(config.compaction_prompt, None);
    assert_eq!(config.tools.len(), 5);
    assert_eq!(config.tools.last().unwrap().name, "mcp__tickets__lookup");
}

#[tokio::test]
async fn an_expired_mcp_session_does_not_retry_a_tool_call() {
    let fixture = Fixture::start("expired", Behavior::Expire).await;
    let h = Harness::new(vec![scripted_call("a"), done()]).await;
    attach(&h, &fixture).await;
    h.deliver(Inject::Turn, "Find the ticket");
    h.run().await;
    assert_eq!(fixture.server.calls.lock().unwrap().len(), 1);
    assert_eq!(fixture.server.initialized.load(Ordering::Relaxed), 2);
    assert_result(
        &h.engine.load(&h.agent).unwrap(),
        ToolOutcome::Failed,
        "already have run",
    );
}

#[tokio::test]
async fn preempt_interrupts_mcp_and_settles_the_tool_before_steering() {
    let fixture = Fixture::start("wait", Behavior::Wait).await;
    let h = Harness::new(vec![scripted_call("first"), done()]).await;
    attach(&h, &fixture).await;
    h.engine
        .deliver(
            &h.agent,
            Delivery {
                id: None,
                inject: Inject::Turn,
                content: vec![Content::text("first")],
                source: None,
            },
        )
        .unwrap();
    let deadline = std::time::Duration::from_secs(3);
    tokio::time::timeout(deadline, fixture.server.called.notified())
        .await
        .unwrap();
    h.engine
        .deliver(
            &h.agent,
            Delivery {
                id: None,
                inject: Inject::Preempt,
                content: vec![Content::text("skip lookup")],
                source: None,
            },
        )
        .unwrap();
    tokio::time::timeout(deadline, async {
        while h.engine.is_running(&h.agent) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let journal = h.journal();
    assert_result(&journal, ToolOutcome::Interrupted, "may already have run");
    let entries = journal.entries();
    let tool_end = entries
        .iter()
        .find(|e| matches!(e.event, Event::ToolEnd { .. }))
        .unwrap()
        .seq;
    let steer = entries.iter().find(|e| matches!(&e.event, Event::UserMessage { delivery: Some(delivery), .. } if delivery.inject == Inject::Preempt)).unwrap().seq;
    assert!(tool_end < steer);
    assert_eq!(
        entries
            .iter()
            .filter(|e| matches!(e.event, Event::RunStart { .. }))
            .count(),
        1
    );
    assert!(matches!(
        entries.last().unwrap().event,
        Event::RunEnd {
            status: Outcome::Completed,
            ..
        }
    ));
    assert_eq!(fixture.server.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn a_busy_session_rejects_configuration_changes_and_can_cancel_mcp() {
    let fixture = Fixture::start("wait", Behavior::Wait).await;
    let h = Harness::new(vec![scripted_call("a")]).await;
    attach(&h, &fixture).await;
    h.deliver(Inject::Turn, "Find the ticket");
    let engine = h.engine.clone();
    let id = h.agent.clone();
    let runner = tokio::spawn(async move { engine.run(&id).await });
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        fixture.server.called.notified(),
    )
    .await
    .unwrap();
    let patch: PatchAgent =
        serde_json::from_value(json!({"instructions":"new", "mcp_servers":{}})).unwrap();
    assert!(matches!(
        h.engine.patch_agent(&h.agent, patch.clone()).await,
        Err(Error::Conflict(_))
    ));
    h.engine.cancel(&h.agent);
    assert!(matches!(
        tokio::time::timeout(std::time::Duration::from_secs(5), runner)
            .await
            .unwrap()
            .unwrap(),
        Err(Error::Cancelled)
    ));
    assert_result(
        &h.engine.load(&h.agent).unwrap(),
        ToolOutcome::Interrupted,
        "may already have run",
    );
    h.engine.patch_agent(&h.agent, patch).await.unwrap();
    assert_eq!(
        h.engine
            .load(&h.agent)
            .unwrap()
            .request_config()
            .instructions,
        Some("new")
    );
}

#[tokio::test]
async fn code_mode_calls_mcp_only_from_scripts() {
    let fixture = Fixture::start("ticket result", Behavior::Reply).await;
    let h = Harness::new(vec![
        Scripted {
            calls: vec![Call {
                name: "codemode".into(),
                arguments: json!({
                    "code": "const ticket = await tools.mcp__tickets__lookup({ id: \"T1\" }); return ticket;"
                }),
                wire_id: "w1".into(),
            }],
            ..Default::default()
        },
        done(),
    ])
    .await
    .with_code_mode()
    .await;
    attach(&h, &fixture).await;
    h.deliver(Inject::Turn, "Find the ticket");
    h.run().await;

    let journal = h.engine.load(&h.agent).unwrap();
    assert_result(&journal, ToolOutcome::Completed, "ticket result");
    let parent_key = journal
        .entries()
        .iter()
        .find_map(|entry| match &entry.event {
            Event::ToolStart {
                idempotency_key, ..
            } => idempotency_key.clone(),
            _ => None,
        })
        .unwrap();
    let calls = fixture.server.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 1);
    assert_eq!(
        calls[0].1["_meta"]["escapement/idempotencyKey"],
        format!("{parent_key}/1")
    );
    let requests = h.requests.lock().unwrap();
    let declared = requests[0]["tools"].as_array().unwrap();
    assert_eq!(declared.len(), 1);
    assert_eq!(declared[0]["function"]["name"], "codemode");
    assert!(
        declared[0]["function"]["description"]
            .as_str()
            .unwrap()
            .contains("mcp__tickets__lookup")
    );
    assert!(journal.entries().iter().any(|entry| matches!(
        &entry.event,
        Event::ToolOutput { text, .. } if text.contains("nested 1: mcp__tickets__lookup")
    )));
}

#[tokio::test]
async fn nested_mcp_keys_outlive_the_diagnostic_trace_budget() {
    let fixture = Fixture::start("ticket result", Behavior::Reply).await;
    let h = Harness::new(vec![
        Scripted {
            calls: vec![Call {
                name: "codemode".into(),
                wire_id: "w1".into(),
                arguments: json!({"code": r#"
                for (let i = 0; i < 128; i++) { try { await tools.read({}); } catch (_) {} }
                return await tools.mcp__tickets__lookup({id: "T1"});
            "#}),
            }],
            ..Default::default()
        },
        done(),
    ])
    .await
    .with_code_mode()
    .await;
    attach(&h, &fixture).await;
    h.deliver(Inject::Turn, "Find the ticket");
    h.run().await;
    let journal = h.journal();
    assert_result(&journal, ToolOutcome::Completed, "ticket result");
    let calls = fixture.server.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    let key = calls[0].1["_meta"]["escapement/idempotencyKey"]
        .as_str()
        .unwrap();
    assert!(key.ends_with("/129"));
    let records: Vec<_> = journal
        .entries()
        .iter()
        .filter_map(|entry| match &entry.event {
            Event::ToolOutput { text, .. } if text.contains(key) => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(records.len(), 2);
    assert!(records[0].starts_with("nested 129:"));
    assert!(!records[0].contains("args="));
    assert!(records[1].ends_with(" -> completed"));
}

#[tokio::test]
async fn patching_mcp_keeps_an_explicit_mode_until_toggled() {
    let h = Harness::new(Vec::new()).await;
    let fixture = Fixture::start("ticket result", Behavior::Reply).await;
    let mode = || escapement::codemode::is_enabled(h.journal().request_config().tools);
    assert!(!mode(), "explicitly disabled on create");
    attach(&h, &fixture).await;
    assert!(!mode(), "patch omitting code_mode keeps disabled");
    h.engine
        .patch_agent(
            &h.agent,
            PatchAgent {
                code_mode: Some(true),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    attach(&h, &fixture).await;
    assert!(mode(), "patch omitting code_mode keeps enabled");
}
