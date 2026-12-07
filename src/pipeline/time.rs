//! Time-based operators: timeout, throttle, debounce, chunks_timeout.

use std::collections::VecDeque;

use crate::budget::{ChargeGuard, Charged, ChargedItem, Sizer};
use crate::trampoline::{ExternalPullStep, PullDriver};

use super::Pipe;
use super::pull_ops::{PullThrottle, PullTimeout};

impl<B: Send + 'static> Pipe<B> {
    /// Fail if a single pull takes longer than `duration`.
    pub fn timeout(self, duration: std::time::Duration) -> Self {
        Self::from_unary(self.plan, move |child| {
            Box::new(PullTimeout {
                child: Some(child),
                duration,
            })
        })
    }

    /// Delay each element by `duration` before emitting.
    pub fn delay_by(self, duration: std::time::Duration) -> Self {
        self.eval_map(move |x| async move {
            tokio::time::sleep(duration).await;
            Ok(x)
        })
    }

    /// Emit at most one element per `duration`.
    ///
    /// Elements arriving faster than the rate are delayed, not dropped;
    /// the first passes at once. Downstream sees them one at a time,
    /// spaced by `duration`. Runs inline (no background task) -- sleeps
    /// during pull if the rate limit has not elapsed.
    pub fn throttle(self, duration: std::time::Duration) -> Self {
        Self::from_unary_with_ctx(self.plan, move |child, mctx| {
            Box::new(PullThrottle::<B>::new(
                child,
                duration,
                mctx.budget_cloned(),
            ))
        })
    }

    /// Emit an element only after `duration` of silence.
    ///
    /// If new elements keep arriving within `duration`, only the
    /// latest is emitted once the quiet period elapses; at the end of the
    /// source it is emitted at once. Emitting does not cancel an in-flight
    /// upstream pull. Spawns a background task at materialization.
    pub fn debounce(self, duration: std::time::Duration) -> Self {
        Self::from_unary_with_ctx(self.plan, move |child, mctx| {
            let (tx, rx) =
                tokio::sync::mpsc::channel::<Result<ChargedItem<B>, crate::pull::PipeError>>(1);
            let mut root = PullDriver::<B>::new(child);
            let budget = mctx.budget_cloned();
            let sizer = budget
                .as_ref()
                .map(|ctx| ctx.sizer_for::<B>())
                .unwrap_or(Sizer::SizeOf);

            let handle = tokio::spawn(async move {
                let report_tx = tx.clone();
                crate::panic::report_panic(&report_tx, async move {
                    let mut latest: Option<ChargedItem<B>> = None;

                    loop {
                        let next_chunk = root.next_chunk();
                        tokio::pin!(next_chunk);
                        let result = loop {
                            if latest.is_none() {
                                break (&mut next_chunk).await;
                            }
                            tokio::select! {
                                biased;
                                result = &mut next_chunk => break result,
                                _ = tokio::time::sleep(duration) => {
                                    if let Some(item) = latest.take() {
                                        if tx.send(Ok(item)).await.is_err() {
                                            return;
                                        }
                                    }
                                }
                            }
                        };

                        match result {
                            Ok(Some(chunk)) => {
                                if let Some(item) = chunk.into_iter().last() {
                                    drop(latest.take());
                                    match ChargedItem::charge(item, budget.clone(), &sizer) {
                                        Ok(charged) => latest = Some(charged),
                                        Err(e) => {
                                            let _ = tx.send(Err(e)).await;
                                            return;
                                        }
                                    }
                                }
                            }
                            Ok(None) => {
                                if let Some(item) = latest.take() {
                                    let _ = tx.send(Ok(item)).await;
                                }
                                return;
                            }
                            Err(e) => {
                                if let Some(item) = latest.take() {
                                    let _ = tx.send(Ok(item)).await;
                                }
                                let _ = tx.send(Err(e)).await;
                                return;
                            }
                        }
                    }
                })
                .await;
            });

            Box::new(ExternalPullStep::new(Box::new(
                crate::channel::ChargedItemReceiver::new(rx, handle.abort_handle()),
            )))
        })
    }

    /// Batch elements by count OR time, whichever triggers first.
    ///
    /// Collects up to `max_size` elements (at least one) into a `Vec<B>`. If the
    /// deadline elapses before the batch is full, flushes whatever
    /// has accumulated. Timer flushes do not cancel an in-flight upstream
    /// pull. Spawns a background task at materialization.
    pub fn chunks_timeout(self, max_size: usize, timeout: std::time::Duration) -> Pipe<Vec<B>> {
        let max_size = max_size.max(1);
        Pipe::from_unary_with_ctx(self.plan, move |child, mctx| {
            let (tx, rx) = tokio::sync::mpsc::channel::<
                Result<ChargedItem<Vec<B>>, crate::pull::PipeError>,
            >(2);
            let mut root = PullDriver::<B>::new(child);
            let budget = mctx.budget_cloned();
            let sizer = budget
                .as_ref()
                .map(|ctx| ctx.sizer_for::<B>())
                .unwrap_or(Sizer::SizeOf);
            let handle = tokio::spawn(async move {
                let report_tx = tx.clone();
                crate::panic::report_panic(&report_tx, async move {
                    let mut guard = ChargeGuard::new(budget);
                    let mut batch: VecDeque<Charged<B>> = VecDeque::with_capacity(max_size);
                    let deadline = tokio::time::sleep(timeout);
                    tokio::pin!(deadline);

                    loop {
                        while batch.len() >= max_size {
                            let ready = guard.transfer_front(&mut batch, max_size);
                            if tx.send(Ok(ready)).await.is_err() {
                                return;
                            }
                        }

                        let next_chunk = root.next_chunk();
                        tokio::pin!(next_chunk);
                        let result = loop {
                            tokio::select! {
                                biased;
                                result = &mut next_chunk => break result,
                                _ = &mut deadline => {
                                    if !batch.is_empty() {
                                        let len = batch.len();
                                        let ready = guard.transfer_front(&mut batch, len);
                                        if tx.send(Ok(ready)).await.is_err() {
                                            return;
                                        }
                                    }
                                    deadline.set(tokio::time::sleep(timeout));
                                }
                            }
                        };

                        match result {
                            Ok(Some(chunk)) => {
                                if let Err(e) = guard.extend_queue(&mut batch, chunk, &sizer) {
                                    batch.clear();
                                    guard.release_all();
                                    let _ = tx.send(Err(e)).await;
                                    return;
                                }
                            }
                            Ok(None) => {
                                if !batch.is_empty() {
                                    let len = batch.len();
                                    let ready = guard.transfer_front(&mut batch, len);
                                    let _ = tx.send(Ok(ready)).await;
                                }
                                return;
                            }
                            Err(e) => {
                                if !batch.is_empty() {
                                    let len = batch.len();
                                    let ready = guard.transfer_front(&mut batch, len);
                                    let _ = tx.send(Ok(ready)).await;
                                }
                                let _ = tx.send(Err(e)).await;
                                return;
                            }
                        }
                    }
                })
                .await;
            });

            Box::new(ExternalPullStep::new(Box::new(
                crate::channel::ChargedItemReceiver::new(rx, handle.abort_handle()),
            )))
        })
    }
}
