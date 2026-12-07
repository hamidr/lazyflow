//! Async element operations (eval_map, eval_filter, eval_tap, par_eval_map).

use std::collections::VecDeque;
use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;

use crate::budget::{ChargeGuard, Charged, ChargedItem, MemoryContext, Sizer};
use crate::pull::PipeError;
use crate::task::OwnedTask;
use crate::trampoline::{ExternalPullStep, PullDriver};

use super::Pipe;
use super::pull_ops::{
    PullEvalFilter, PullEvalFilterMap, PullEvalFlatMap, PullEvalMap, PullEvalScan,
    PullEvalSkipWhile, PullEvalTakeWhile, PullEvalTap,
};

impl<B: Send + 'static> Pipe<B> {
    /// Async per-element transform (like `map` but with `Future`).
    pub fn eval_map<
        C: Send + 'static,
        Fut: Future<Output = Result<C, PipeError>> + Send + 'static,
    >(
        self,
        f: impl Fn(B) -> Fut + Send + Sync + 'static,
    ) -> Pipe<C> {
        let f = Arc::new(f);
        Pipe::from_unary(self.plan, move |child| {
            Box::new(PullEvalMap {
                child: Some(child),
                f: Arc::clone(&f),
                awaiting: false,
                _marker: PhantomData::<fn(B) -> C>,
            })
        })
    }

    /// Async per-element filter.
    pub fn eval_filter<Fut: Future<Output = Result<bool, PipeError>> + Send + 'static>(
        self,
        f: impl Fn(&B) -> Fut + Send + Sync + 'static,
    ) -> Self {
        let f = Arc::new(f);
        Self::from_unary(self.plan, move |child| {
            Box::new(PullEvalFilter {
                child: Some(child),
                f: Arc::clone(&f),
                awaiting: false,
                _marker: PhantomData::<fn(&B)>,
            })
        })
    }

    /// Async side-effect on each element, pass through unchanged.
    ///
    /// Requires `B: Sync` because elements are borrowed across await points.
    pub fn eval_tap<Fut: Future<Output = Result<(), PipeError>> + Send + 'static>(
        self,
        f: impl Fn(&B) -> Fut + Send + Sync + 'static,
    ) -> Self
    where
        B: Sync,
    {
        let f = Arc::new(f);
        Self::from_unary(self.plan, move |child| {
            Box::new(PullEvalTap {
                child: Some(child),
                f: Arc::clone(&f),
                awaiting: false,
                _marker: PhantomData::<fn(&B)>,
            })
        })
    }

    /// Async fused map + filter (may change type).
    ///
    /// `Ok(Some(c))` emits `c` and `Ok(None)` drops the element.
    pub fn eval_filter_map<
        C: Send + 'static,
        Fut: Future<Output = Result<Option<C>, PipeError>> + Send + 'static,
    >(
        self,
        f: impl Fn(B) -> Fut + Send + Sync + 'static,
    ) -> Pipe<C> {
        let f = Arc::new(f);
        Pipe::from_unary(self.plan, move |child| {
            Box::new(PullEvalFilterMap {
                child: Some(child),
                f: Arc::clone(&f),
                awaiting: false,
                _marker: PhantomData::<fn(B) -> C>,
            })
        })
    }

    /// Async per-element expansion into a sub-stream (may change type).
    ///
    /// Lazily invokes `f` for the next outer element only after the current
    /// inner pipe finishes draining.
    pub fn eval_flat_map<
        C: Send + 'static,
        Fut: Future<Output = Result<Pipe<C>, PipeError>> + Send + 'static,
    >(
        self,
        f: impl Fn(B) -> Fut + Send + Sync + 'static,
    ) -> Pipe<C> {
        let f = Arc::new(f);
        Pipe::from_unary_with_ctx(self.plan, move |child, mctx| {
            Box::new(PullEvalFlatMap::<B, C, _>::new(
                child,
                Arc::clone(&f),
                mctx.budget_cloned(),
            ))
        })
    }

    /// Take elements while an async fallible predicate returns `Ok(true)`, then stop.
    pub fn eval_take_while<Fut: Future<Output = Result<bool, PipeError>> + Send + 'static>(
        self,
        f: impl Fn(&B) -> Fut + Send + Sync + 'static,
    ) -> Self {
        let f = Arc::new(f);
        Self::from_unary(self.plan, move |child| {
            Box::new(PullEvalTakeWhile {
                child: Some(child),
                f: Arc::clone(&f),
                done: false,
                awaiting: false,
                _marker: PhantomData::<fn(&B)>,
            })
        })
    }

    /// Skip elements while an async fallible predicate returns `Ok(true)`, then pass through.
    pub fn eval_skip_while<Fut: Future<Output = Result<bool, PipeError>> + Send + 'static>(
        self,
        f: impl Fn(&B) -> Fut + Send + Sync + 'static,
    ) -> Self {
        let f = Arc::new(f);
        Self::from_unary(self.plan, move |child| {
            Box::new(PullEvalSkipWhile {
                child: Some(child),
                f: Arc::clone(&f),
                skipping: true,
                awaiting: false,
                _marker: PhantomData::<fn(&B)>,
            })
        })
    }

    /// Stateful async fallible per-element transform (may change type).
    ///
    /// State is passed by value into each future and returned alongside the
    /// emitted element as `Ok((next_state, out))`.
    pub fn eval_scan<
        C: Send + 'static,
        S: Clone + Send + Sync + 'static,
        Fut: Future<Output = Result<(S, C), PipeError>> + Send + 'static,
    >(
        self,
        init: S,
        f: impl Fn(S, B) -> Fut + Send + Sync + 'static,
    ) -> Pipe<C> {
        let f = Arc::new(f);
        Pipe::from_unary(self.plan, move |child| {
            Box::new(PullEvalScan {
                child: Some(child),
                state: Some(init.clone()),
                f: Arc::clone(&f),
                awaiting: false,
                _marker: PhantomData::<fn(B) -> C>,
            })
        })
    }

    /// Bounded-parallel async transform with ordered output.
    ///
    /// Processes up to `concurrency` elements concurrently. Results are
    /// emitted in the same order as the input. At most `concurrency`
    /// results are in flight, running or finished but not yet emitted, so
    /// a slow item holds back later work instead of piling up results.
    /// Uses a background task pool connected by channels.
    pub fn par_eval_map<
        C: Send + 'static,
        Fut: Future<Output = Result<C, PipeError>> + Send + 'static,
    >(
        self,
        concurrency: usize,
        f: impl Fn(B) -> Fut + Send + Sync + 'static,
    ) -> Pipe<C> {
        let f = Arc::new(f);
        let concurrency = concurrency.max(1);
        Pipe::from_unary_with_ctx(self.plan, move |child, mctx| {
            let (out_tx, out_rx) =
                tokio::sync::mpsc::channel::<Result<ChargedItem<C>, PipeError>>(concurrency);
            let root = PullDriver::<B>::new(child);
            let f = Arc::clone(&f);
            let budget = mctx.budget_cloned();
            let in_sizer = budget
                .as_ref()
                .map(|ctx| ctx.sizer_for::<B>())
                .unwrap_or(Sizer::SizeOf);
            let out_sizer = budget
                .as_ref()
                .map(|ctx| ctx.sizer_for::<C>())
                .unwrap_or(Sizer::SizeOf);

            let handle = tokio::spawn(async move {
                let report_tx = out_tx.clone();
                crate::panic::report_panic(
                    &report_tx,
                    ordered_window(root, f, concurrency, out_tx, budget, in_sizer, out_sizer),
                )
                .await;
            });

            Box::new(ExternalPullStep::new(Box::new(
                crate::channel::ChargedItemReceiver::new(out_rx, handle.abort_handle()),
            )))
        })
    }

    /// Bounded-parallel async transform with unordered output.
    ///
    /// Like [`par_eval_map`](Self::par_eval_map) but results are
    /// emitted as soon as they complete, not in input order.
    /// Higher throughput when processing times vary.
    pub fn par_eval_map_unordered<
        C: Send + 'static,
        Fut: Future<Output = Result<C, PipeError>> + Send + 'static,
    >(
        self,
        concurrency: usize,
        f: impl Fn(B) -> Fut + Send + Sync + 'static,
    ) -> Pipe<C> {
        let f = Arc::new(f);
        let concurrency = concurrency.max(1);
        Pipe::from_unary_with_ctx(self.plan, move |child, mctx| {
            let (out_tx, out_rx) =
                tokio::sync::mpsc::channel::<Result<ChargedItem<C>, PipeError>>(concurrency);
            let mut root = PullDriver::<B>::new(child);
            let f = Arc::clone(&f);
            let budget = mctx.budget_cloned();
            let in_sizer = budget
                .as_ref()
                .map(|ctx| ctx.sizer_for::<B>())
                .unwrap_or(Sizer::SizeOf);
            let out_sizer = budget
                .as_ref()
                .map(|ctx| ctx.sizer_for::<C>())
                .unwrap_or(Sizer::SizeOf);

            let handle = tokio::spawn(async move {
                let report_tx = out_tx.clone();
                crate::panic::report_panic(&report_tx, async move {
                    let semaphore = Arc::new(tokio::sync::Semaphore::new(concurrency));
                    let mut workers = tokio::task::JoinSet::new();
                    let mut guard = ChargeGuard::new(budget.clone());
                    let mut pending: VecDeque<Charged<B>> = VecDeque::new();

                    loop {
                        match root.next_chunk().await {
                            Ok(Some(chunk)) => {
                                if let Err(e) = guard.extend_queue(&mut pending, chunk, &in_sizer) {
                                    pending.clear();
                                    guard.release_all();
                                    let _ = out_tx.send(Err(e)).await;
                                    workers.abort_all();
                                    return;
                                }
                                while !pending.is_empty() {
                                    let permit = match semaphore.clone().acquire_owned().await {
                                        Ok(p) => p,
                                        Err(_) => {
                                            workers.abort_all();
                                            return;
                                        }
                                    };
                                    let item = guard.pop_front(&mut pending).unwrap();
                                    let f = Arc::clone(&f);
                                    let tx = out_tx.clone();
                                    let task_budget = budget.clone();
                                    let task_out_sizer = out_sizer.clone();
                                    workers.spawn(async move {
                                        crate::panic::report_panic(&tx, async {
                                            let result = f(item).await.and_then(|val| {
                                                ChargedItem::charge(
                                                    val,
                                                    task_budget,
                                                    &task_out_sizer,
                                                )
                                            });
                                            let _ = tx.send(result).await;
                                        })
                                        .await;
                                        drop(permit);
                                    });
                                }
                            }
                            Ok(None) => {
                                drop(out_tx);
                                while workers.join_next().await.is_some() {}
                                return;
                            }
                            Err(e) => {
                                let _ = out_tx.send(Err(e)).await;
                                workers.abort_all();
                                return;
                            }
                        }
                    }
                })
                .await;
            });

            Box::new(ExternalPullStep::new(Box::new(
                crate::channel::ChargedItemReceiver::new(out_rx, handle.abort_handle()),
            )))
        })
    }
}

async fn ordered_window<B, C, F, Fut>(
    mut root: PullDriver<B>,
    f: Arc<F>,
    concurrency: usize,
    out_tx: tokio::sync::mpsc::Sender<Result<ChargedItem<C>, PipeError>>,
    budget: Option<Arc<MemoryContext>>,
    in_sizer: Sizer<B>,
    out_sizer: Sizer<C>,
) where
    B: Send + 'static,
    C: Send + 'static,
    F: Fn(B) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<C, PipeError>> + Send + 'static,
{
    let mut window: VecDeque<OwnedTask<Result<ChargedItem<C>, PipeError>>> = VecDeque::new();
    let mut guard = ChargeGuard::new(budget.clone());
    let mut items: VecDeque<Charged<B>> = VecDeque::new();
    let mut upstream_open = true;
    let mut upstream_error = None;

    loop {
        while window.len() < concurrency {
            let Some(item) = guard.pop_front(&mut items) else {
                break;
            };
            let f = Arc::clone(&f);
            let task_budget = budget.clone();
            let task_out_sizer = out_sizer.clone();
            window.push_back(OwnedTask::spawn(async move {
                let val = f(item).await?;
                ChargedItem::charge(val, task_budget, &task_out_sizer)
            }));
        }

        if upstream_open && items.is_empty() && window.len() < concurrency {
            let pull = root.next_chunk();
            tokio::pin!(pull);
            let pulled = loop {
                let Some(front) = window.front_mut() else {
                    break (&mut pull).await;
                };
                tokio::select! {
                    biased;
                    done = front => {
                        window.pop_front();
                        if !emit(&out_tx, done).await {
                            return;
                        }
                    }
                    pulled = &mut pull => break pulled,
                }
            };
            match pulled {
                Ok(Some(chunk)) => {
                    if let Err(e) = guard.extend_queue(&mut items, chunk, &in_sizer) {
                        items.clear();
                        guard.release_all();
                        window.clear();
                        let _ = out_tx.send(Err(e)).await;
                        return;
                    }
                }
                Ok(None) => upstream_open = false,
                Err(e) => {
                    upstream_open = false;
                    upstream_error = Some(e);
                }
            }
            continue;
        }

        match window.pop_front() {
            Some(task) => {
                if !emit(&out_tx, task.await).await {
                    return;
                }
            }
            None => {
                if let Some(e) = upstream_error {
                    let _ = out_tx.send(Err(e)).await;
                }
                return;
            }
        }
    }
}

async fn emit<C>(
    out_tx: &tokio::sync::mpsc::Sender<Result<ChargedItem<C>, PipeError>>,
    done: Result<Result<ChargedItem<C>, PipeError>, tokio::task::JoinError>,
) -> bool {
    let result = done.unwrap_or_else(|e| Err(crate::panic::join_error(e)));
    let keep_going = result.is_ok();
    out_tx.send(result).await.is_ok() && keep_going
}
