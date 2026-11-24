//! Runtime-only cancellation for one runner. A stop belongs to the whole runner;
//! preemption belongs to just the current interruptible operation.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use super::{BackendFactory, Engine};
use crate::provider::Cancel;
use crate::{Error, Result};

#[derive(Default)]
pub(super) struct RunControl {
    pub(super) stop: Cancel,
    /// Pairs selection of steering input with signaling an active operation.
    pub(super) steering: Mutex<()>,
    /// Output-limit continuations already requested in the current run.
    continuations: AtomicU32,
    current: Mutex<Option<Active>>,
}

/// How many times one run may continue after the model hits its output limit before the
/// turn is allowed to fail. Two gives a model room to finish a long answer without
/// turning a runaway generation into an unbounded loop.
const MAX_CONTINUATIONS: u32 = 2;

struct Active {
    cancel: Cancel,
    preemptible: bool,
    preempted: bool,
}

impl RunControl {
    pub(super) fn new_run(&self) {
        self.continuations.store(0, Ordering::Relaxed);
    }

    fn continuation(&self) -> bool {
        self.continuations.fetch_add(1, Ordering::Relaxed) < MAX_CONTINUATIONS
    }

    pub(super) fn operation(&self, preemptible: bool) -> Operation<'_> {
        let mut current = self.current.lock().unwrap();
        let cancel = Cancel::default();
        if self.stop.is_cancelled() {
            cancel.cancel();
        }
        *current = Some(Active {
            cancel: cancel.clone(),
            preemptible,
            preempted: false,
        });
        Operation {
            control: self,
            cancel,
        }
    }

    pub(super) fn cancel(&self) {
        self.stop.cancel();
        if let Some(active) = self.current.lock().unwrap().as_ref() {
            active.cancel.cancel();
        }
    }

    pub(super) fn preempt(&self) {
        if let Some(active) = self
            .current
            .lock()
            .unwrap()
            .as_mut()
            .filter(|op| op.preemptible)
        {
            active.preempted = true;
            active.cancel.cancel();
        }
    }
}

pub(super) struct Operation<'a> {
    control: &'a RunControl,
    pub(super) cancel: Cancel,
}

impl Operation<'_> {
    pub(super) fn continuation(&self) -> bool {
        self.control.continuation()
    }

    pub(super) fn finish(self) -> bool {
        self.control
            .current
            .lock()
            .unwrap()
            .take()
            .is_some_and(|op| op.preempted)
    }
}

impl Drop for Operation<'_> {
    fn drop(&mut self) {
        self.control.current.lock().unwrap().take();
    }
}

/// Owns the registration until the runner exits, even if its future is dropped.
pub(super) struct RunnerLease<F: BackendFactory> {
    engine: Arc<Engine<F>>,
    control: Arc<RunControl>,
    pub(super) id: String,
    active: bool,
}

impl<F: BackendFactory> RunnerLease<F> {
    pub(super) fn new(engine: Arc<Engine<F>>, id: String, control: Arc<RunControl>) -> Self {
        Self {
            engine,
            control,
            id,
            active: true,
        }
    }

    pub(super) async fn drive(&mut self) -> Result<()> {
        loop {
            let result = self.engine.run_inner(&self.id, &self.control).await;
            let mut runners = self.engine.runners.lock().unwrap();
            let result = match result {
                Ok(()) if self.control.stop.is_cancelled() => Err(Error::Cancelled),
                Ok(()) => match self.engine.store.has_work(&self.id) {
                    Ok(true) => continue,
                    Ok(false) => Ok(()),
                    Err(error) => Err(error),
                },
                Err(error) => Err(error),
            };
            let status = if matches!(result, Ok(()) | Err(Error::Cancelled)) {
                "idle"
            } else {
                "error"
            };
            let _ = self.engine.store.set_status(&self.id, status);
            runners.remove(&self.id);
            self.active = false;
            return result;
        }
    }
}

impl<F: BackendFactory> Drop for RunnerLease<F> {
    fn drop(&mut self) {
        if self.active {
            let mut runners = self
                .engine
                .runners
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let _ = self.engine.store.set_status(&self.id, "error");
            runners.remove(&self.id);
        }
    }
}
