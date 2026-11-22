//! Exercise the same runner commands the daemon uses, not provider-side fake cancellation.
use super::*;
use std::time::Duration;
use tokio::{sync::Notify, time::timeout};

async fn wait_for_idle(h: &Harness) {
    timeout(Duration::from_secs(3), async {
        while h.engine.is_running(&h.agent) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(h.agent_row().status, "idle");
}

fn submit(h: &Harness, inject: Inject, text: &str) {
    h.engine
        .deliver(
            &h.agent,
            Delivery {
                id: None,
                inject,
                content: vec![Content::text(text)],
                source: None,
            },
        )
        .unwrap();
}

async fn start_and_wait_for_model(h: &Harness) {
    let entering = Arc::new(Notify::new());
    let ready = entering.clone();
    h.on_turn(move |n| {
        if n == 0 {
            ready.notify_one();
        }
    });
    submit(h, Inject::Turn, "first input");
    assert!(h.engine.is_running(&h.agent));
    timeout(Duration::from_secs(3), entering.notified())
        .await
        .unwrap();
}

fn turn(text: &str) -> Scripted {
    Scripted {
        text: text.into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn preempt_interrupts_the_model_then_continues_the_same_run() {
    let h = Harness::new(vec![
        Scripted {
            wait_for_cancel: true,
            ..Default::default()
        },
        turn("steered reply"),
    ])
    .await;
    start_and_wait_for_model(&h).await;
    submit(&h, Inject::Preempt, "preempt injected");
    wait_for_idle(&h).await;
    let journal = h.journal();
    assert_eq!(
        journal
            .entries()
            .iter()
            .filter(|e| matches!(e.event, Event::RunStart { .. }))
            .count(),
        1
    );
    assert!(journal.entries().iter().any(|e| matches!(
        e.event,
        Event::AssistantEnd {
            status: Outcome::Interrupted,
            ..
        }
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
    assert!(requests[1].to_string().contains("preempt injected"));
}

#[tokio::test]
async fn step_during_a_final_reply_is_applied_without_interrupting_it() {
    let release = Arc::new(Notify::new());
    let h = Harness::new(vec![
        Scripted {
            release: Some(release.clone()),
            ..turn("first reply")
        },
        turn("second reply"),
    ])
    .await;
    start_and_wait_for_model(&h).await;
    submit(&h, Inject::Step, "step input");
    release.notify_one();
    wait_for_idle(&h).await;
    let journal = h.journal();
    assert_eq!(
        journal
            .entries()
            .iter()
            .filter(|e| matches!(e.event, Event::RunStart { .. }))
            .count(),
        1
    );
    assert_eq!(
        journal
            .entries()
            .iter()
            .filter(|e| matches!(
                e.event,
                Event::AssistantEnd {
                    status: Outcome::Completed,
                    ..
                }
            ))
            .count(),
        2
    );
    assert!(
        h.requests.lock().unwrap()[1]
            .to_string()
            .contains("step input")
    );
}

#[tokio::test]
async fn cancel_keeps_backlog_until_the_next_start() {
    let h = Harness::new(vec![
        Scripted {
            wait_for_cancel: true,
            ..Default::default()
        },
        turn("next reply"),
    ])
    .await;
    start_and_wait_for_model(&h).await;
    submit(&h, Inject::Turn, "waiting input");
    h.engine.cancel(&h.agent);
    wait_for_idle(&h).await;
    assert_eq!(h.store.pending(&h.agent, None).unwrap().len(), 1);
    assert!(matches!(
        h.journal().entries().last().unwrap().event,
        Event::RunEnd {
            status: Outcome::Cancelled,
            ..
        }
    ));
    h.engine.start(&h.agent).unwrap();
    wait_for_idle(&h).await;
    assert!(h.store.pending(&h.agent, None).unwrap().is_empty());
    assert!(
        h.requests.lock().unwrap()[1]
            .to_string()
            .contains("waiting input")
    );
}

#[tokio::test]
async fn dropping_a_foreground_runner_releases_its_slot_for_recovery() {
    let h = Harness::new(vec![
        Scripted {
            wait_for_cancel: true,
            ..Default::default()
        },
        turn("after restart"),
    ])
    .await;
    let entering = Arc::new(Notify::new());
    let ready = entering.clone();
    h.on_turn(move |_| ready.notify_one());
    h.deliver(Inject::Turn, "first input");
    let engine = h.engine.clone();
    let id = h.agent.clone();
    let runner = tokio::spawn(async move { engine.run(&id).await });
    timeout(Duration::from_secs(3), entering.notified())
        .await
        .unwrap();
    runner.abort();
    assert!(runner.await.unwrap_err().is_cancelled());
    assert!(!h.engine.is_running(&h.agent));
    submit(&h, Inject::Turn, "recover");
    wait_for_idle(&h).await;
    assert!(h.journal().entries().iter().any(|e| matches!(
        e.event,
        Event::RunEnd {
            status: Outcome::Interrupted,
            ..
        }
    )));
}
