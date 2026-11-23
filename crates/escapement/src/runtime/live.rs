//! Best-effort per-session live output. Subscribers own the channel; the engine
//! only keeps weak references, and publishing never waits on a client.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};

use serde::Serialize;
use tokio::sync::broadcast;

use super::{BackendFactory, Engine};
use crate::session::{COMPLETED_FORMAT_VERSION, Seq};
use crate::{Error, Result};

#[derive(Clone, Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum LiveFrame {
    AssistantDelta { assistant: Seq, text: String },
    ThinkingDelta { assistant: Seq, text: String },
    Gap,
}

type Channel = broadcast::Sender<LiveFrame>;

#[derive(Default)]
pub(super) struct Live(Mutex<HashMap<String, Weak<Channel>>>);

pub struct LiveSubscription {
    _channel: Arc<Channel>,
    rx: broadcast::Receiver<LiveFrame>,
}

impl LiveSubscription {
    pub async fn recv(&mut self) -> Option<LiveFrame> {
        match self.rx.recv().await {
            Ok(frame) => Some(frame),
            Err(broadcast::error::RecvError::Lagged(_)) => Some(LiveFrame::Gap),
            Err(broadcast::error::RecvError::Closed) => None,
        }
    }
}

impl Live {
    pub(super) fn send(&self, session: &str, frame: LiveFrame) {
        let channel = self.0.lock().unwrap().get(session).and_then(Weak::upgrade);
        if let Some(channel) = channel {
            let _ = channel.send(frame);
        }
    }

    fn subscribe(&self, session: &str) -> LiveSubscription {
        let mut channels = self.0.lock().unwrap();
        channels.retain(|_, channel| channel.strong_count() > 0);
        let channel = channels.entry(session.to_owned()).or_default();
        let channel = channel.upgrade().unwrap_or_else(|| {
            let sender = Arc::new(broadcast::channel(64).0);
            *channel = Arc::downgrade(&sender);
            sender
        });
        let rx = channel.subscribe();
        LiveSubscription {
            _channel: channel,
            rx,
        }
    }
}

impl<F: BackendFactory> Engine<F> {
    pub fn subscribe_live(&self, session: &str) -> Result<LiveSubscription> {
        if self.store.session_format(session)? != COMPLETED_FORMAT_VERSION {
            return Err(Error::Conflict(
                "live frames require journal format 2".into(),
            ));
        }
        Ok(self.live.subscribe(session))
    }
}
