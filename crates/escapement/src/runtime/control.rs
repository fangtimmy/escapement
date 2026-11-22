//! Runtime-only cancellation for one runner. A stop belongs to the whole runner;
//! preemption belongs to just the current interruptible operation.

use std::sync::Mutex;

use crate::provider::Cancel;

#[derive(Default)]
pub(super) struct RunControl {
    pub(super) stop: Cancel,
    current: Mutex<Option<Active>>,
}

struct Active {
    cancel: Cancel,
    preemptible: bool,
    preempted: bool,
}

impl RunControl {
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
