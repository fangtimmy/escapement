#![cfg(feature = "http")]

use std::sync::Arc;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::State;
use axum::http::{Request, StatusCode};
use axum::routing::get;
use escapement::http::{Auth, router};
use escapement::{CreateAgent, Engine, HttpFactory, Limits, Store};
use serde_json::{Value, json};
use tower::ServiceExt;

fn engine() -> Arc<Engine<HttpFactory>> {
    Arc::new(Engine::new(
        Store::in_memory().unwrap(),
        HttpFactory,
        Limits::default(),
        std::env::temp_dir(),
    ))
}

fn request(path: &str) -> Request<Body> {
    Request::get(path).body(Body::empty()).unwrap()
}

#[tokio::test]
async fn router_nests_into_a_stateful_host_and_keeps_bearer_auth_scoped() {
    let app = Router::new()
        .route(
            "/host",
            get(|State(name): State<&'static str>| async move { name }),
        )
        .nest(
            "/agent-api",
            router(engine(), Auth::Bearer("secret".into())),
        )
        .nest("/internal-api", router(engine(), Auth::HostManaged))
        .with_state("host state");
    for (path, status) in [
        ("/host", StatusCode::OK),
        ("/agent-api/health", StatusCode::OK),
        ("/agent-api/agents", StatusCode::UNAUTHORIZED),
        ("/internal-api/agents", StatusCode::OK),
    ] {
        let response = app.clone().oneshot(request(path)).await.unwrap();
        assert_eq!(response.status(), status, "{path}");
    }
    let mut authenticated = request("/agent-api/agents");
    authenticated
        .headers_mut()
        .insert("authorization", "Bearer secret".parse().unwrap());
    assert_eq!(
        app.oneshot(authenticated).await.unwrap().status(),
        StatusCode::OK
    );
}

#[tokio::test]
async fn event_range_and_sse_share_the_same_entry_contract() {
    let engine = engine();
    let timestamp = "2026-01-01T00:00:00Z";
    let model = engine
        .store()
        .upsert_provider_model(
            "http://127.0.0.1/v1",
            "test",
            "model",
            &json!({}),
            "test",
            timestamp,
        )
        .unwrap();
    let cwd = std::env::temp_dir().join(format!("escapement-http-test-{}", std::process::id()));
    let agent = engine.create_agent(serde_json::from_value::<CreateAgent>(json!({
        "name": "test", "instructions": "test instructions", "provider_model": model, "cwd": cwd,
    })).unwrap()).await.unwrap();
    std::fs::remove_dir(&cwd).unwrap();

    let app = Router::new().nest("/agent-api", router(engine, Auth::HostManaged));
    let base = format!("/agent-api/sessions/{}", agent.session_id);
    let response = app
        .clone()
        .oneshot(request(&format!("{base}/events?limit=1")))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let page: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
    let row = &page["items"][0];
    assert_eq!(row["kind"], "session.created");
    assert_eq!(row["event"]["type"], "session_created");
    assert_eq!(page["next_seq"], row["seq"].as_u64().unwrap() + 1);

    let response = app
        .oneshot(request(&format!("{base}/stream")))
        .await
        .unwrap();
    assert_eq!(response.headers()["content-type"], "text/event-stream");
    let mut stream = response.into_body().into_data_stream();
    use futures_util::StreamExt;
    let data = tokio::time::timeout(std::time::Duration::from_secs(1), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let frame = std::str::from_utf8(&data).unwrap();
    assert!(frame.lines().any(|line| line == "event: session.created"));
    assert!(
        frame
            .lines()
            .any(|line| line == format!("id: {}", row["seq"]))
    );
    let payload = frame
        .lines()
        .find_map(|line| line.strip_prefix("data: "))
        .unwrap();
    assert_eq!(&serde_json::from_str::<Value>(payload).unwrap(), row);
}

#[tokio::test]
async fn deferred_model_patch_reports_and_applies_at_the_next_start() {
    let engine = engine();
    let timestamp = "2026-01-01T00:00:00Z";
    let first = engine
        .store()
        .upsert_provider_model(
            "http://127.0.0.1/v1",
            "test",
            "first",
            &json!({}),
            "first",
            timestamp,
        )
        .unwrap();
    let second = engine
        .store()
        .upsert_provider_model(
            "http://127.0.0.1/v1",
            "test",
            "second",
            &json!({}),
            "second",
            timestamp,
        )
        .unwrap();
    let cwd = std::env::temp_dir().join(format!("escapement-http-deferred-{}", std::process::id()));
    let agent = engine
        .create_agent(
            serde_json::from_value::<CreateAgent>(json!({
                "name": "deferred",
                "instructions": "test instructions",
                "provider_model": first,
                "cwd": cwd,
            }))
            .unwrap(),
        )
        .await
        .unwrap();

    let app = Router::new().nest("/agent-api", router(engine.clone(), Auth::HostManaged));
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PATCH")
                .uri(format!("/agent-api/agents/{}", agent.id))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"provider_model": second, "apply": "next_turn"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
    assert_eq!(body["provider_model"], first);
    assert_eq!(body["provider_model_pending"], second);

    engine.run(&agent.id).await.unwrap();

    let response = app
        .oneshot(request(&format!("/agent-api/agents/{}", agent.id)))
        .await
        .unwrap();
    let body: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
    assert_eq!(body["provider_model"], second);
    assert_eq!(body["provider_model_pending"], Value::Null);
    std::fs::remove_dir_all(cwd).unwrap();
}
