//! Format 2 context checkpoints at settled model boundaries.

use super::{BackendFactory, Engine};
use crate::provider::{Cancel, ChatBackend, ModelInfo, StreamSink};
use crate::session::{self, CompiledRequest, Event, Finish, Outcome, Seq, Session};
use crate::store::ProviderModelRow;
use crate::{Error, Result};

impl<F: BackendFactory> Engine<F> {
    pub(super) async fn compile_reply_with_budget(
        &self,
        journal: &mut Session,
        agent: &str,
        row: &ProviderModelRow,
        info: &ModelInfo,
        max_output_tokens: u32,
        cancel: &Cancel,
    ) -> Result<CompiledRequest> {
        let compile =
            |journal: &Session| session::compile(journal, info.capabilities, max_output_tokens);
        let first = compile(journal);
        if journal.state().format_version() != session::FORMAT_VERSION || info.context_window == 0 {
            return first;
        }
        let hard_budget = info.context_window.saturating_sub(max_output_tokens);
        let reserve = self.limits.reserve_tokens.min(info.context_window / 4);
        let soft_budget = info.context_window.saturating_sub(reserve).min(hard_budget);
        let over_budget = match &first {
            Ok(request) => session::projected_tokens(request) > soft_budget,
            Err(Error::Limit { .. }) => true,
            Err(_) => return first,
        };
        if !over_budget {
            return first;
        }

        let keep_budget = self.limits.keep_recent_tokens.min(soft_budget / 2);
        let cut = session::checkpoint_cut(journal, keep_budget);
        let already = cut.is_some_and(|cut| {
            journal.entries().iter().rev()
                .take_while(|entry| entry.seq > journal.state().floor())
                .any(|entry| matches!(entry.event, Event::CheckpointStart { keep_from, .. } if keep_from == cut))
        });
        match cut {
            None => {
                self.commit(
                    journal,
                    agent,
                    Event::CompactionSkipped {
                        reason: "no_cut".into(),
                    },
                )?;
                checked_context(journal, first?, hard_budget)
            }
            Some(_) if already => {
                self.commit(
                    journal,
                    agent,
                    Event::CompactionSkipped {
                        reason: "already_checkpointed".into(),
                    },
                )?;
                checked_context(journal, first?, hard_budget)
            }
            Some(cut) => {
                self.checkpoint(journal, agent, row, info, cut, &[], cancel)
                    .await?;
                let request = compile(journal)?;
                let checked = checked_context(journal, request, hard_budget);
                if checked.is_err() {
                    self.commit(
                        journal,
                        agent,
                        Event::CompactionSkipped {
                            reason: "still_over_budget".into(),
                        },
                    )?;
                }
                checked
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn checkpoint(
        &self,
        journal: &mut Session,
        agent: &str,
        row: &ProviderModelRow,
        info: &ModelInfo,
        keep_from: Seq,
        deliveries: &[&str],
        cancel: &Cancel,
    ) -> Result<()> {
        let context = journal.last_seq();
        let mut request = info.snapshot(row.id);
        request.max_output_tokens = request
            .max_output_tokens
            .min(4096)
            .min(info.context_window / 4)
            .max(1);
        let compiled = session::compile_checkpoint(journal, keep_from, request);
        let backend = self.factory.build(row)?;
        let checkpoint = self.commit(
            journal,
            agent,
            Event::CheckpointStart {
                context,
                keep_from,
                request,
            },
        )?;

        // A checkpoint has no tools or live assistant preview. Only its final note is useful.
        let result = match compiled {
            Ok(compiled)
                if session::projected_tokens(&compiled)
                    <= info
                        .context_window
                        .saturating_sub(request.max_output_tokens) =>
            {
                backend
                    .stream(compiled, StreamSink::new(|_| {}), cancel.clone())
                    .await
            }
            Ok(_) => Err(Error::Upstream(
                "summary input does not fit in the context window".into(),
            )),
            Err(error) => Err(error),
        };
        let summary = result
            .as_ref()
            .ok()
            .filter(|completion| {
                completion.finish == Some(Finish::Stop) && completion.calls.is_empty()
            })
            .map(|completion| completion.text.trim())
            .filter(|text| !text.is_empty() && text.len() <= self.limits.max_summary_bytes)
            .map(str::to_owned);
        let status = match (&result, &summary) {
            (_, Some(_)) => Outcome::Completed,
            (Err(Error::Cancelled), _) => Outcome::Interrupted,
            _ => Outcome::Failed,
        };
        let usage = result.as_ref().ok().and_then(|completion| completion.usage);
        let cost = usage.as_ref().map(|report| info.cost(report));
        self.persist(
            journal,
            agent,
            [Event::CheckpointEnd {
                checkpoint,
                status,
                summary,
                usage,
            }],
            if status == Outcome::Interrupted {
                &[]
            } else {
                deliveries
            },
            cost,
        )?;
        if status == Outcome::Interrupted {
            Err(Error::Cancelled)
        } else {
            Ok(())
        }
    }
}

fn checked_context(
    journal: &Session,
    request: CompiledRequest,
    hard_budget: u32,
) -> Result<CompiledRequest> {
    if session::projected_tokens(&request) > hard_budget {
        return Err(Error::Limit {
            seq: journal.last_seq(),
            which: "projected context tokens after compaction",
        });
    }
    Ok(request)
}
