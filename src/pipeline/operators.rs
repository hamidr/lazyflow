//! Synchronous operators that transform pipe elements.

use std::marker::PhantomData;
use std::sync::Arc;

use crate::budget::{ChargedChunk, Sizer};
use crate::operator::Operator;
use crate::pull::{
    PullAndThen, PullDrop, PullFilter, PullFlatMap, PullMap, PullPipe, PullScan, PullTake, PullTap,
    PullTryFilterMap, PullTryMap, PullTryScan,
};
use crate::trampoline::{ExternalPullStep, PullDriver};

use super::Pipe;
use super::pull_ops::{
    PullChain, PullChunks, PullInterleave, PullIntersperse, PullSkipWhile, PullSlidingWindow,
    PullTakeWhile, PullTrySkipWhile, PullTryTakeWhile,
};

impl<B: Send + 'static> Pipe<B> {
    /// Transform each element (may change type).
    pub fn map<C: Send + 'static>(self, f: impl Fn(B) -> C + Send + Sync + 'static) -> Pipe<C> {
        let f = Arc::new(f);
        Pipe::from_unary(self.plan, move |child| {
            let f = Arc::clone(&f);
            Box::new(PullMap {
                child: Some(child),
                f: move |b| f(b),
                _marker: PhantomData::<fn(B) -> C>,
            })
        })
    }

    /// Transform each element with a fallible function (may change type).
    ///
    /// The first `Err` ends the pipe with that error: the pull that reaches it
    /// fails and `f` is not called on any later element. Results from earlier
    /// elements of the same chunk are discarded with it.
    pub fn try_map<C: Send + 'static>(
        self,
        f: impl Fn(B) -> Result<C, crate::pull::PipeError> + Send + Sync + 'static,
    ) -> Pipe<C> {
        let f = Arc::new(f);
        Pipe::from_unary(self.plan, move |child| {
            let f = Arc::clone(&f);
            Box::new(PullTryMap {
                child: Some(child),
                f: move |b| f(b),
                _marker: PhantomData::<fn(B) -> C>,
            })
        })
    }

    /// Fused map + filter (may change type).
    pub fn and_then<C: Send + 'static>(
        self,
        f: impl Fn(B) -> Option<C> + Send + Sync + 'static,
    ) -> Pipe<C> {
        let f = Arc::new(f);
        Pipe::from_unary(self.plan, move |child| {
            let f = Arc::clone(&f);
            Box::new(PullAndThen {
                child: Some(child),
                f: move |b| f(b),
                buf: Vec::new(),
                _marker: PhantomData::<fn(B) -> C>,
            })
        })
    }

    /// Fused map + filter with a fallible function (may change type).
    ///
    /// `Ok(Some(c))` emits `c` and `Ok(None)` drops the element. The first
    /// `Err` ends the pipe with that error: the pull that reaches it fails and
    /// `f` is not called on any later element. Results from earlier elements of
    /// the same chunk are discarded with it.
    pub fn try_filter_map<C: Send + 'static>(
        self,
        f: impl Fn(B) -> Result<Option<C>, crate::pull::PipeError> + Send + Sync + 'static,
    ) -> Pipe<C> {
        let f = Arc::new(f);
        Pipe::from_unary(self.plan, move |child| {
            let f = Arc::clone(&f);
            Box::new(PullTryFilterMap {
                child: Some(child),
                f: move |b| f(b),
                _marker: PhantomData::<fn(B) -> C>,
            })
        })
    }

    /// Each element expands into a sub-stream (may change type).
    pub fn flat_map<C: Send + 'static>(
        self,
        f: impl Fn(B) -> Pipe<C> + Send + Sync + 'static,
    ) -> Pipe<C> {
        let f = Arc::new(f);
        Pipe::from_unary_with_ctx(self.plan, move |child, mctx| {
            let f = Arc::clone(&f);
            Box::new(PullFlatMap::<B, C, _>::new(
                child,
                move |b| f(b),
                mctx.budget_cloned(),
            ))
        })
    }

    /// Stateful per-element transform (may change type).
    pub fn scan<C: Send + 'static, S: Clone + Send + Sync + 'static>(
        self,
        init: S,
        f: impl Fn(&mut S, B) -> C + Send + Sync + 'static,
    ) -> Pipe<C> {
        type ScanFn<S, B, C> = Arc<dyn Fn(&mut S, B) -> C + Send + Sync>;
        let f: ScanFn<S, B, C> = Arc::new(f);
        Pipe::from_unary(self.plan, move |child| {
            let state = init.clone();
            let f = Arc::clone(&f);
            Box::new(PullScan {
                child: Some(child),
                state,
                f: move |s: &mut S, b: B| f(s, b),
                _marker: PhantomData::<fn(B) -> C>,
            })
        })
    }

    /// Stateful fallible per-element transform (may change type).
    ///
    /// The first `Err` ends the pipe with that error: `f` is not called on any
    /// later element, and results from earlier elements of the same chunk are
    /// discarded with it.
    pub fn try_scan<C: Send + 'static, S: Clone + Send + Sync + 'static>(
        self,
        init: S,
        f: impl Fn(&mut S, B) -> Result<C, crate::pull::PipeError> + Send + Sync + 'static,
    ) -> Pipe<C> {
        type TryScanFn<S, B, C> =
            Arc<dyn Fn(&mut S, B) -> Result<C, crate::pull::PipeError> + Send + Sync>;
        let f: TryScanFn<S, B, C> = Arc::new(f);
        Pipe::from_unary(self.plan, move |child| {
            let state = init.clone();
            let f = Arc::clone(&f);
            Box::new(PullTryScan {
                child: Some(child),
                state,
                f: move |s: &mut S, b: B| f(s, b),
                _marker: PhantomData::<fn(B) -> C>,
            })
        })
    }

    /// Apply an async [`Operator`] to each element (may change type).
    pub fn pipe<C: Send + 'static, T: Operator<B, C> + Sync + 'static>(self, op: T) -> Pipe<C> {
        let op: Arc<dyn Operator<B, C> + Send + Sync> = Arc::new(op);
        Pipe::from_unary(self.plan, move |child| {
            Box::new(PullPipe {
                operator: Arc::clone(&op),
                child: Some(child),
                awaiting: false,
            })
        })
    }

    /// Keep elements matching the predicate.
    pub fn filter(self, f: impl Fn(&B) -> bool + Send + Sync + 'static) -> Self {
        let f: Arc<dyn Fn(&B) -> bool + Send + Sync> = Arc::new(f);
        Self::from_unary(self.plan, move |child| {
            let f = Arc::clone(&f);
            Box::new(PullFilter {
                child: Some(child),
                f: move |b: &B| f(b),
                _marker: PhantomData::<fn(&B)>,
            })
        })
    }

    /// Side-effect on each element, pass through unchanged.
    pub fn tap(self, f: impl Fn(&B) + Send + Sync + 'static) -> Self {
        let f: Arc<dyn Fn(&B) + Send + Sync> = Arc::new(f);
        Self::from_unary(self.plan, move |child| {
            let f = Arc::clone(&f);
            Box::new(PullTap {
                child: Some(child),
                f: move |b: &B| f(b),
                _marker: PhantomData::<fn(&B)>,
            })
        })
    }

    /// Switch to a new inner pipe on each element, cancelling the previous.
    ///
    /// Like [`flat_map`](Self::flat_map) but only the latest inner pipe
    /// runs at a time. When a new element arrives, the previous inner
    /// pipe is cancelled. Useful for "latest wins" patterns like
    /// autocomplete or route changes.
    pub fn switch_map<C: Send + 'static>(
        self,
        f: impl Fn(B) -> Pipe<C> + Send + Sync + 'static,
    ) -> Pipe<C> {
        let f = Arc::new(f);
        Pipe::from_unary_with_ctx(self.plan, move |child, mctx| {
            let (out_tx, out_rx) =
                tokio::sync::mpsc::channel::<Result<ChargedChunk<C>, crate::pull::PipeError>>(2);
            let mut outer = PullDriver::<B>::new(child);
            let f = Arc::clone(&f);
            let budget = mctx.budget_cloned();
            let sizer = budget
                .as_ref()
                .map(|ctx| ctx.sizer_for::<C>())
                .unwrap_or(Sizer::SizeOf);

            let handle = tokio::spawn(async move {
                let report_tx = out_tx.clone();
                crate::panic::report_panic(&report_tx, async move {
                    let mut current_handle: Option<tokio::task::AbortHandle> = None;

                    loop {
                        let chunk = tokio::select! {
                            result = outer.next_chunk() => result,
                            _ = out_tx.closed() => break,
                        };
                        match chunk {
                            Ok(Some(items)) => {
                                for item in items {
                                    if let Some(h) = current_handle.take() {
                                        h.abort();
                                    }
                                    let inner = f(item);
                                    let tx = out_tx.clone();
                                    let inner_budget = budget.clone();
                                    let inner_sizer = sizer.clone();
                                    let h = tokio::spawn(async move {
                                        crate::panic::report_panic(&tx, async {
                                            let mut driver =
                                                inner.into_driver_with_budget(inner_budget.clone());
                                            super::concurrency::drain_to_channel(
                                                &mut driver,
                                                &tx,
                                                inner_budget,
                                                &inner_sizer,
                                            )
                                            .await;
                                        })
                                        .await;
                                    });
                                    current_handle = Some(h.abort_handle());
                                }
                            }
                            Ok(None) => break,
                            Err(e) => {
                                let _ = out_tx.send(Err(e)).await;
                                break;
                            }
                        }
                    }
                    drop(current_handle);
                })
                .await;
            });

            Box::new(ExternalPullStep::new(Box::new(
                crate::channel::ChargedChunkReceiver::new(out_rx, handle.abort_handle()),
            )))
        })
    }

    /// Alias for [`tap`](Self::tap) -- follows Rust iterator convention.
    pub fn inspect(self, f: impl Fn(&B) + Send + Sync + 'static) -> Self {
        self.tap(f)
    }

    /// Stop producing elements when the token is cancelled.
    ///
    /// The pipe returns `None` on the next pull after cancellation,
    /// allowing downstream to drain naturally instead of aborting.
    pub fn with_cancel(self, token: crate::cancel::CancelToken) -> Self {
        Self::from_unary(self.plan, move |child| {
            let token = token.clone();
            Box::new(crate::cancel::PullCancel {
                child: Some(child),
                token,
            })
        })
    }

    /// Insert a monitoring point that reports element counts and errors.
    ///
    /// The callback receives a [`MeterStats`](crate::meter::MeterStats)
    /// snapshot after each chunk, on completion, and on error.
    pub fn meter_with(
        self,
        name: impl Into<String>,
        on_chunk: impl Fn(&crate::meter::MeterStats) + Send + Sync + 'static,
    ) -> Self {
        let name = name.into();
        let on_chunk: Arc<dyn Fn(&crate::meter::MeterStats) + Send + Sync> = Arc::new(on_chunk);
        Self::from_unary(self.plan, move |child| {
            let name = name.clone();
            let on_chunk = Arc::clone(&on_chunk);
            Box::new(crate::meter::PullMeter {
                child: Some(child),
                on_chunk: Box::new(move |s| on_chunk(s)),
                stats: crate::meter::MeterStats {
                    name,
                    elements: 0,
                    chunks: 0,
                    completed: false,
                    errored: false,
                },
                _marker: PhantomData::<fn() -> B>,
            })
        })
    }

    /// Take the first `n` elements.
    pub fn take(self, n: usize) -> Self {
        Self::from_unary(self.plan, move |child| {
            Box::new(PullTake {
                child: Some(child),
                remaining: n,
                _marker: PhantomData::<fn() -> B>,
            })
        })
    }

    /// Skip the first `n` elements.
    pub fn skip(self, n: usize) -> Self {
        Self::from_unary(self.plan, move |child| {
            Box::new(PullDrop {
                child: Some(child),
                remaining: n,
                _marker: PhantomData::<fn() -> B>,
            })
        })
    }

    /// Take elements while predicate holds, then stop.
    pub fn take_while(self, f: impl Fn(&B) -> bool + Send + Sync + 'static) -> Self {
        let f: Arc<dyn Fn(&B) -> bool + Send + Sync> = Arc::new(f);
        Self::from_unary(self.plan, move |child| {
            let f = Arc::clone(&f);
            Box::new(PullTakeWhile {
                child: Some(child),
                f: move |b: &B| f(b),
                done: false,
                _marker: PhantomData::<fn(&B)>,
            })
        })
    }

    /// Take elements while a fallible predicate returns `Ok(true)`, then stop.
    ///
    /// The first `Err` ends the pipe with that error without invoking `f` on
    /// further elements.
    pub fn try_take_while(
        self,
        f: impl Fn(&B) -> Result<bool, crate::pull::PipeError> + Send + Sync + 'static,
    ) -> Self {
        type TryPred<B> = Arc<dyn Fn(&B) -> Result<bool, crate::pull::PipeError> + Send + Sync>;
        let f: TryPred<B> = Arc::new(f);
        Self::from_unary(self.plan, move |child| {
            let f = Arc::clone(&f);
            Box::new(PullTryTakeWhile {
                child: Some(child),
                f: move |b: &B| f(b),
                done: false,
                _marker: PhantomData::<fn(&B)>,
            })
        })
    }

    /// Skip elements while predicate holds, then pass through.
    pub fn skip_while(self, f: impl Fn(&B) -> bool + Send + Sync + 'static) -> Self {
        let f: Arc<dyn Fn(&B) -> bool + Send + Sync> = Arc::new(f);
        Self::from_unary(self.plan, move |child| {
            let f = Arc::clone(&f);
            Box::new(PullSkipWhile {
                child: Some(child),
                f: move |b: &B| f(b),
                skipping: true,
                _marker: PhantomData::<fn(&B)>,
            })
        })
    }

    /// Skip elements while a fallible predicate returns `Ok(true)`, then pass through.
    ///
    /// The first `Err` ends the pipe with that error without invoking `f` on
    /// further elements.
    pub fn try_skip_while(
        self,
        f: impl Fn(&B) -> Result<bool, crate::pull::PipeError> + Send + Sync + 'static,
    ) -> Self {
        type TryPred<B> = Arc<dyn Fn(&B) -> Result<bool, crate::pull::PipeError> + Send + Sync>;
        let f: TryPred<B> = Arc::new(f);
        Self::from_unary(self.plan, move |child| {
            let f = Arc::clone(&f);
            Box::new(PullTrySkipWhile {
                child: Some(child),
                f: move |b: &B| f(b),
                skipping: true,
                _marker: PhantomData::<fn(&B)>,
            })
        })
    }

    /// Group elements into batches of `size`, exposing batch boundaries.
    ///
    /// Every batch is full except possibly the last, however the source
    /// is chunked.
    pub fn chunks(self, size: usize) -> Pipe<Vec<B>> {
        let size = size.max(1);
        Pipe::from_unary_with_ctx(self.plan, move |child, mctx| {
            Box::new(PullChunks::<B>::new(child, size, mctx.budget_cloned()))
        })
    }

    /// Emit overlapping windows of `size` elements.
    ///
    /// Each window shares `size - 1` elements with the previous one:
    /// `[1,2,3], [2,3,4], [3,4,5], ...`
    ///
    /// Requires `B: Clone` since elements appear in multiple windows.
    pub fn sliding_window(self, size: usize) -> Pipe<Vec<B>>
    where
        B: Clone + Sync,
    {
        let size = size.max(1);
        Pipe::from_unary_with_ctx(self.plan, move |child, mctx| {
            Box::new(PullSlidingWindow::<B>::new(
                child,
                size,
                mctx.budget_cloned(),
            ))
        })
    }

    /// Apply a stream-level transform (FS2 `through`).
    ///
    /// The function receives this pipe and returns a new pipe.
    /// This is the primary composition mechanism for reusable transforms.
    ///
    /// ```ignore
    /// fn deduplicate(pipe: Pipe<i64>) -> Pipe<i64> {
    ///     pipe.scan(None, |prev, x| {
    ///         if *prev == Some(x) { None } else { *prev = Some(x); Some(x) }
    ///     }).and_then(|x| x)
    /// }
    /// let result = Pipe::from_iter(vec![1,1,2,2,3]).through(deduplicate).collect().await?;
    /// ```
    pub fn through<C: Send + 'static>(self, f: impl FnOnce(Pipe<B>) -> Pipe<C>) -> Pipe<C> {
        f(self)
    }

    /// Sequential composition: all elements of `self`, then all elements of `other`.
    pub fn chain(self, other: Pipe<B>) -> Self {
        Self::from_binary(self.plan, other.plan, |first, second| {
            Box::new(PullChain {
                first: Some(first),
                second: Some(second),
            })
        })
    }

    /// Alternate elements from two pipes in round-robin order.
    ///
    /// Deterministic, unlike [`merge`](Self::merge) which interleaves
    /// by arrival time: the order does not depend on how either source
    /// is chunked, and a slow source is waited for, not skipped. When one
    /// pipe exhausts, remaining elements from the other are drained.
    pub fn interleave(self, other: Pipe<B>) -> Self {
        Self::from_binary_with_ctx(self.plan, other.plan, |left, right, mctx| {
            Box::new(PullInterleave::<B>::new(left, right, mctx.budget_cloned()))
        })
    }

    /// Insert a separator between every two elements.
    ///
    /// `[1, 2, 3].intersperse(0)` -> `[1, 0, 2, 0, 3]`
    pub fn intersperse(self, separator: B) -> Self
    where
        B: Clone + Sync,
    {
        let sep = Arc::new(separator);
        Self::from_unary(self.plan, move |child| {
            Box::new(PullIntersperse {
                child: Some(child),
                separator: Arc::clone(&sep),
                buffer: Vec::new(),
                first: true,
                done: false,
            })
        })
    }

    /// Emit only when the value differs from the previous one.
    ///
    /// Uses `PartialEq` to compare consecutive elements. The first
    /// element is always emitted.
    pub fn changes(self) -> Self
    where
        B: PartialEq + Clone + Sync,
    {
        self.scan(None::<B>, |prev, item| {
            let emit = prev.as_ref() != Some(&item);
            *prev = Some(item.clone());
            if emit { Some(item) } else { None }
        })
        .and_then(|x| x)
    }

    /// Remove all duplicate elements, keeping only the first occurrence.
    ///
    /// **Memory**: holds a `HashSet` of every unique element seen so far.
    /// Memory grows linearly with the number of distinct values in the
    /// stream. For unbounded streams with high cardinality, prefer
    /// [`changes`](Self::changes) (consecutive-only, O(1) memory).
    pub fn distinct(self) -> Self
    where
        B: std::hash::Hash + Eq + Clone + Sync,
    {
        Pipe::from_unary_with_ctx(self.plan, |child, mctx| {
            Box::new(super::pull_ops::PullDistinct::<B>::new(
                child,
                mctx.budget_cloned(),
            ))
        })
    }

    /// Remove duplicates by key, keeping the first occurrence of each key.
    ///
    /// **Memory**: holds a `HashSet` of every unique key seen so far.
    /// Same memory considerations as [`distinct`](Self::distinct).
    pub fn distinct_by<K: std::hash::Hash + Eq + Clone + Send + Sync + 'static>(
        self,
        key: impl Fn(&B) -> K + Send + Sync + 'static,
    ) -> Self
    where
        B: Clone + Sync,
    {
        let key: Arc<dyn Fn(&B) -> K + Send + Sync> = Arc::new(key);
        Pipe::from_unary_with_ctx(self.plan, move |child, mctx| {
            Box::new(super::pull_ops::PullDistinctBy::<B, K>::new(
                child,
                Arc::clone(&key),
                mctx.budget_cloned(),
            ))
        })
    }

    /// Group consecutive elements that share the same key.
    ///
    /// Emits `(key, Vec<B>)` for each run of elements with equal keys.
    ///
    /// **Memory**: the current group is buffered in memory until the
    /// key changes. A single long run accumulates all its elements
    /// before emitting. For streams where runs can be very large,
    /// consider chunking or windowing first.
    pub fn group_adjacent_by<K: PartialEq + Send + 'static>(
        self,
        key: impl Fn(&B) -> K + Send + Sync + 'static,
    ) -> Pipe<(K, Vec<B>)> {
        let key = Arc::new(key);
        Pipe::from_unary_with_ctx(self.plan, move |child, mctx| {
            let key = Arc::clone(&key);
            Box::new(super::pull_ops::PullGroupAdjacentBy::new(
                child,
                Box::new(move |b: &B| key(b)),
                mctx.budget_cloned(),
            ))
        })
    }

    /// Drain the entire input, transform the whole buffer, then emit
    /// the result as a new stream.
    ///
    /// This is the sanctioned primitive for *blocking operators*:
    /// stages that cannot produce their first output row until every
    /// input row has been seen (sort, dedup, top-N, group-by). It
    /// replaces the hand-written
    /// `let v = child.collect().await?; Pipe::from_iter(transform(v))`
    /// idiom with a single combinator that needs no sync bridge.
    ///
    /// **Memory**: buffers 100% of the input before emitting. For
    /// operators that can emit incrementally, prefer a streaming
    /// combinator (e.g. [`group_adjacent_by`](Self::group_adjacent_by)
    /// or a bounded [`scan`](Self::scan)).
    ///
    /// See [`try_fold_collect`](Self::try_fold_collect) for a transform
    /// that can fail.
    pub fn fold_collect<C: Send + 'static>(
        self,
        transform: impl Fn(Vec<B>) -> Vec<C> + Send + Sync + 'static,
    ) -> Pipe<C> {
        self.try_fold_collect(move |buffer| Ok(transform(buffer)))
    }

    /// Like [`fold_collect`](Self::fold_collect), but the transform may
    /// fail. An `Err` aborts the pipe with that error.
    pub fn try_fold_collect<C: Send + 'static>(
        self,
        transform: impl Fn(Vec<B>) -> Result<Vec<C>, crate::pull::PipeError> + Send + Sync + 'static,
    ) -> Pipe<C> {
        #[allow(clippy::type_complexity)]
        let transform: Arc<
            dyn Fn(Vec<B>) -> Result<Vec<C>, crate::pull::PipeError> + Send + Sync,
        > = Arc::new(transform);
        Pipe::from_unary_with_ctx(self.plan, move |child, mctx| {
            Box::new(super::pull_ops::PullFoldCollect::new(
                child,
                Arc::clone(&transform),
                mctx.budget_cloned(),
            ))
        })
    }

    /// Keep only the `k` elements with the largest keys, emitted in
    /// descending key order.
    ///
    /// **Memory**: O(k). Unlike sorting the whole stream, this holds a
    /// bounded min-heap of at most `k` elements regardless of input
    /// length. It is still *blocking* in latency: nothing is emitted
    /// until the input is fully drained.
    ///
    /// `k == 0` yields an empty stream without draining the input.
    pub fn top_n<K: Ord + Send + 'static>(
        self,
        k: usize,
        key: impl Fn(&B) -> K + Send + Sync + 'static,
    ) -> Self {
        let key: Arc<dyn Fn(&B) -> K + Send + Sync> = Arc::new(key);
        Pipe::from_unary_with_ctx(self.plan, move |child, mctx| {
            Box::new(super::pull_ops::PullTopN::new(
                child,
                k,
                Arc::clone(&key),
                mctx.budget_cloned(),
            ))
        })
    }

    /// Pair each element with its index: `(0, a), (1, b), (2, c), ...`
    pub fn enumerate(self) -> Pipe<(usize, B)> {
        self.scan(0usize, |idx, item| {
            let i = *idx;
            *idx += 1;
            (i, item)
        })
    }

    /// Wrap each element in `Ok`, catching errors as `Err` elements.
    ///
    /// Unlike normal error propagation which stops the pipe, `attempt`
    /// converts errors into elements so the pipe continues.
    pub fn attempt(self) -> Pipe<Result<B, crate::pull::PipeError>> {
        Pipe::from_unary(self.plan, |child| {
            Box::new(super::pull_ops::PullAttempt::<B>::new(child))
        })
    }

    /// Wrap each element in `Some`, then emit `None` at the end.
    ///
    /// Paired with [`un_none_terminate`](Pipe::<Option<B>>::un_none_terminate)
    /// for Option-based stream termination protocols.
    pub fn none_terminate(self) -> Pipe<Option<B>> {
        Pipe::from_unary(self.plan, |child| {
            Box::new(super::pull_ops::PullNoneTerminate {
                child: Some(child),
                done: false,
                _marker: PhantomData::<fn() -> B>,
            })
        })
    }
}

/// Unwrap `Option`-wrapped elements, stopping at the first `None`.
impl<B: Send + 'static> Pipe<Option<B>> {
    pub fn un_none_terminate(self) -> Pipe<B> {
        Pipe::from_unary(self.plan, |child| {
            Box::new(super::pull_ops::PullUnNoneTerminate::<B>::new(child))
        })
    }
}
