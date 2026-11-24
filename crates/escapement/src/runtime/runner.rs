//! Run scheduling: choose work at a boundary, request one reply, settle its tools.

use super::{
    BackendFactory, Engine,
    control::{Operation, RunControl},
    dispatch::Dispatcher,
    env_spec,
    model::Step,
};
use crate::environment::Environment;
use crate::mcp::McpClients;
use crate::session::{Event, Outcome, Session};
use crate::store::PendingKind;
use crate::{Error, Result};

enum BoundaryWork {
    Idle,
    Retry,
    RunOpened,
}

impl<F: BackendFactory> Engine<F> {
    pub(super) async fn run_inner(&self, agent_id: &str, control: &RunControl) -> Result<()> {
        let agent = self.agent(agent_id)?;
        let mut journal = self.session(&agent.session_id)?;
        {
            let _gate = control.steering.lock().unwrap();
            self.recover(&mut journal, agent_id)?;
        }
        let mcp = McpClients::default();
        let env = Environment::prepare(
            env_spec(&agent.cwd, &agent.env)?,
            self.data_dir.join("tool-output").join(&agent.session_id),
            control.stop.clone(),
        )
        .await?;

        loop {
            if control.stop.is_cancelled() {
                return self.cancel_run(&mut journal, agent_id, control);
            }
            if journal.state().run().is_none() {
                match self.open_next_run(&mut journal, agent_id, control).await? {
                    BoundaryWork::Idle => return Ok(()),
                    BoundaryWork::Retry => continue,
                    BoundaryWork::RunOpened => {}
                }
            }

            let Some(operation) = self.start_step(&mut journal, agent_id, control)? else {
                return self.cancel_run(&mut journal, agent_id, control);
            };
            let (assistant, calls, preempted, images) = match self
                .request_reply(&mut journal, agent_id, operation)
                .await
            {
                Ok(Step::Steered) => continue,
                Ok(Step::Reply {
                    assistant,
                    calls,
                    preempted,
                    images,
                }) => (assistant, calls, preempted, images),
                Err(Error::Cancelled) => return self.cancel_run(&mut journal, agent_id, control),
                Err(error) => {
                    // A rejected request setup still closes its run. If the journal
                    // write failed mid-step, only a later recovery may close it.
                    if journal.state().is_step_boundary() {
                        let _gate = control.steering.lock().unwrap();
                        self.end_run(&mut journal, agent_id, Outcome::Failed)?;
                    }
                    return Err(error);
                }
            };
            let had_calls = !calls.is_empty();
            if had_calls {
                let dispatch = Dispatcher {
                    env: &env,
                    mcp: &mcp,
                    limits: &self.limits,
                    images,
                };
                self.execute_batch(
                    &mut journal,
                    agent_id,
                    control,
                    dispatch,
                    assistant,
                    calls,
                    preempted,
                )
                .await?;
            }
            if control.stop.is_cancelled() {
                return self.cancel_run(&mut journal, agent_id, control);
            }
            if !had_calls {
                let _gate = control.steering.lock().unwrap();
                if control.stop.is_cancelled() {
                    self.end_run(&mut journal, agent_id, Outcome::Cancelled)?;
                    return Err(Error::Cancelled);
                }
                let steering = self.store.has_steering(agent_id)?;
                if !steering {
                    self.end_run(&mut journal, agent_id, Outcome::Completed)?;
                }
            }
        }
    }

    async fn open_next_run(
        &self,
        journal: &mut Session,
        agent_id: &str,
        control: &RunControl,
    ) -> Result<BoundaryWork> {
        // A deferred model change belongs to the boundary between runs, never to a step
        // inside one. Apply it before any queued input opens the next run.
        self.apply_pending_model(journal, agent_id)?;
        // No run is open, so queued steering has lost its target. Discard it here, under
        // the same gate that accepts it, instead of injecting it into the next run.
        self.reject_pending_steering(journal, agent_id, control)?;
        let budget = self.limits.max_entry_bytes;
        let manual = self
            .store
            .pending_batch(agent_id, PendingKind::Compaction, budget)?;
        if !manual.is_empty() {
            self.manual_compact(journal, agent_id, &manual, &control.stop)
                .await?;
            return Ok(BoundaryWork::Retry);
        }
        let pending = self
            .store
            .pending_batch(agent_id, PendingKind::Messages, budget)?;
        if pending.is_empty() {
            return Ok(BoundaryWork::Idle);
        }
        if control.stop.is_cancelled() || !self.inject(journal, agent_id, &pending, true)? {
            return Ok(BoundaryWork::Retry);
        }
        control.new_run();
        self.store.set_status(agent_id, "running")?;
        Ok(BoundaryWork::RunOpened)
    }

    fn apply_pending_model(&self, journal: &mut Session, agent_id: &str) -> Result<()> {
        let Some(provider_model) = self.store.pending_provider_model(agent_id)? else {
            return Ok(());
        };
        if !journal.state().is_boundary() {
            return Ok(());
        }
        if self.store.delivery_model(agent_id)? == Some(provider_model) {
            self.store.clear_pending_provider_model(agent_id)?;
            return Ok(());
        }
        self.store
            .get_provider_model(provider_model)?
            .ok_or(Error::NotFound)?;
        let start = journal.entries().len();
        journal.append(Event::ProviderModelChanged { provider_model }, super::now())?;
        self.store.append_entries_and_clear_pending_model(
            journal.id(),
            agent_id,
            &journal.entries()[start..],
        )?;
        Ok(())
    }

    fn reject_pending_steering(
        &self,
        journal: &mut Session,
        agent_id: &str,
        control: &RunControl,
    ) -> Result<()> {
        let _gate = control.steering.lock().unwrap();
        let ids = self.store.pending_steering_ids(agent_id)?;
        if ids.is_empty() {
            return Ok(());
        }
        let events: Vec<_> = ids
            .iter()
            .map(|id| super::rejected_steer(id, "target run ended before applying steering"))
            .collect();
        let consumption: Vec<_> = ids
            .iter()
            .enumerate()
            .map(|(i, id)| (id.as_str(), i))
            .collect();
        super::persist_transition(
            &self.store,
            journal,
            agent_id,
            events,
            crate::store::Consumption::AtEntry(&consumption),
            None,
        )
    }

    fn start_step<'a>(
        &self,
        journal: &mut Session,
        agent_id: &str,
        control: &'a RunControl,
    ) -> Result<Option<Operation<'a>>> {
        // Pair selection and signaling: a delivery included in this request must not interrupt it.
        let _gate = control.steering.lock().unwrap();
        if control.stop.is_cancelled() {
            return Ok(None);
        }
        let kind = PendingKind::Steering;
        let pending = self
            .store
            .pending_batch(agent_id, kind, self.limits.max_entry_bytes)?;
        self.inject(journal, agent_id, &pending, false)?;
        Ok(Some(control.operation(true)))
    }

    // Called under the steering gate: reject pending targeted input and close the
    // run in one transaction, so no accepted steer can leak into a later run.
    fn end_run(&self, journal: &mut Session, agent_id: &str, status: Outcome) -> Result<()> {
        let Some(run) = journal.state().run() else {
            return Ok(());
        };
        let ids = self.store.pending_steering_ids(agent_id)?;
        let consumption: Vec<_> = ids
            .iter()
            .enumerate()
            .map(|(i, id)| (id.as_str(), i))
            .collect();
        let events = ids
            .iter()
            .map(|id| super::rejected_steer(id, "target run ended before applying steering"))
            .chain([Event::RunEnd {
                run,
                status,
                elapsed_ms: None,
            }]);
        super::persist_transition(
            &self.store,
            journal,
            agent_id,
            events,
            crate::store::Consumption::AtEntry(&consumption),
            None,
        )
    }

    fn cancel_run(
        &self,
        journal: &mut Session,
        agent_id: &str,
        control: &RunControl,
    ) -> Result<()> {
        let _gate = control.steering.lock().unwrap();
        self.end_run(journal, agent_id, Outcome::Cancelled)?;
        Err(Error::Cancelled)
    }
}
