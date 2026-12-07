//! Heap-stack trampoline and iterative blueprint graph for pull execution.

use std::any::Any;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;

use crate::budget::MemoryContext;
use crate::panic::SharedError;
use crate::pull::{ChunkFut, PipeError, PullOperator};

/// Type-erased chunk payload (`Vec<T>`) passed between internal `StepOperator`s.
pub(crate) type AnyChunk = Box<dyn Any + Send>;

/// Future returned by `StepAction::Await`.
pub(crate) type StepFuture =
    Pin<Box<dyn Future<Output = Result<Option<AnyChunk>, PipeError>> + Send>>;

/// Pack a typed `Vec<T>` chunk into an `AnyChunk`.
pub(crate) fn pack_chunk<T: Send + 'static>(chunk: Vec<T>) -> AnyChunk {
    Box::new(chunk)
}

/// Unpack an `AnyChunk` back into `Vec<T>`.
pub(crate) fn unpack_chunk<T: Send + 'static>(chunk: AnyChunk) -> Vec<T> {
    *chunk
        .downcast::<Vec<T>>()
        .expect("trampoline chunk type mismatch")
}

/// Context passed top-down during `PlanNode` materialization.
pub(crate) struct MaterializeCtx<'a> {
    pub(crate) budget: Option<&'a Arc<MemoryContext>>,
}

impl<'a> MaterializeCtx<'a> {
    pub(crate) fn empty() -> Self {
        Self { budget: None }
    }

    pub(crate) fn budget_cloned(&self) -> Option<Arc<MemoryContext>> {
        self.budget.cloned()
    }
}

pub(crate) type LeafFactory =
    Box<dyn Fn(&MaterializeCtx<'_>) -> Box<dyn StepOperator> + Send + Sync>;
pub(crate) type UnaryFactory =
    Box<dyn Fn(Box<dyn StepOperator>, &MaterializeCtx<'_>) -> Box<dyn StepOperator> + Send + Sync>;
pub(crate) type BinaryFactory = Box<
    dyn Fn(
            Box<dyn StepOperator>,
            Box<dyn StepOperator>,
            &MaterializeCtx<'_>,
        ) -> Box<dyn StepOperator>
        + Send
        + Sync,
>;
pub(crate) type NaryFactory = Box<
    dyn Fn(Vec<Box<dyn StepOperator>>, &MaterializeCtx<'_>) -> Box<dyn StepOperator> + Send + Sync,
>;

/// Reference-counted blueprint graph node with iterative drop and materialization.
pub(crate) enum PlanNode {
    Leaf(LeafFactory),
    Unary {
        upstream: Option<Arc<PlanNode>>,
        build: UnaryFactory,
    },
    Binary {
        left: Option<Arc<PlanNode>>,
        right: Option<Arc<PlanNode>>,
        build: BinaryFactory,
    },
    Nary {
        inputs: Vec<Arc<PlanNode>>,
        build: NaryFactory,
    },
    WithBudget {
        upstream: Option<Arc<PlanNode>>,
        ctx: Arc<MemoryContext>,
    },
}

enum BuildTask<'a> {
    Visit(&'a PlanNode),
    AssembleUnary(&'a UnaryFactory),
    AssembleBinary(&'a BinaryFactory),
    AssembleNary(&'a NaryFactory, usize),
    PopBudget,
}

fn current_ctx(budget_stack: &[Arc<MemoryContext>]) -> MaterializeCtx<'_> {
    match budget_stack.last() {
        Some(ctx) => MaterializeCtx { budget: Some(ctx) },
        None => MaterializeCtx::empty(),
    }
}

impl PlanNode {
    pub(crate) fn leaf(
        build: impl Fn(&MaterializeCtx<'_>) -> Box<dyn StepOperator> + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self::Leaf(Box::new(build)))
    }

    pub(crate) fn unary(
        upstream: Arc<Self>,
        build: impl Fn(Box<dyn StepOperator>, &MaterializeCtx<'_>) -> Box<dyn StepOperator>
        + Send
        + Sync
        + 'static,
    ) -> Arc<Self> {
        Arc::new(Self::Unary {
            upstream: Some(upstream),
            build: Box::new(build),
        })
    }

    pub(crate) fn binary(
        left: Arc<Self>,
        right: Arc<Self>,
        build: impl Fn(
            Box<dyn StepOperator>,
            Box<dyn StepOperator>,
            &MaterializeCtx<'_>,
        ) -> Box<dyn StepOperator>
        + Send
        + Sync
        + 'static,
    ) -> Arc<Self> {
        Arc::new(Self::Binary {
            left: Some(left),
            right: Some(right),
            build: Box::new(build),
        })
    }

    pub(crate) fn nary(
        inputs: Vec<Arc<Self>>,
        build: impl Fn(Vec<Box<dyn StepOperator>>, &MaterializeCtx<'_>) -> Box<dyn StepOperator>
        + Send
        + Sync
        + 'static,
    ) -> Arc<Self> {
        Arc::new(Self::Nary {
            inputs,
            build: Box::new(build),
        })
    }

    pub(crate) fn with_budget(upstream: Arc<Self>, ctx: Arc<MemoryContext>) -> Arc<Self> {
        Arc::new(Self::WithBudget {
            upstream: Some(upstream),
            ctx,
        })
    }

    pub(crate) fn root_budget(root: &Arc<Self>) -> Option<Arc<MemoryContext>> {
        match root.as_ref() {
            Self::WithBudget { ctx, .. } => Some(Arc::clone(ctx)),
            _ => None,
        }
    }

    fn take_children(&mut self, out: &mut Vec<Arc<PlanNode>>) {
        match self {
            Self::Leaf(_) => {}
            Self::Unary { upstream, .. } | Self::WithBudget { upstream, .. } => {
                if let Some(u) = upstream.take() {
                    out.push(u);
                }
            }
            Self::Binary { left, right, .. } => {
                if let Some(r) = right.take() {
                    out.push(r);
                }
                if let Some(l) = left.take() {
                    out.push(l);
                }
            }
            Self::Nary { inputs, .. } => {
                out.append(inputs);
            }
        }
    }

    pub(crate) fn materialize(root: &Arc<Self>) -> Box<dyn StepOperator> {
        Self::materialize_with(root, None)
    }

    pub(crate) fn materialize_with(
        root: &Arc<Self>,
        budget: Option<Arc<MemoryContext>>,
    ) -> Box<dyn StepOperator> {
        let mut tasks = vec![BuildTask::Visit(root.as_ref())];
        let mut built: Vec<Box<dyn StepOperator>> = Vec::new();
        let mut budget_stack: Vec<Arc<MemoryContext>> = Vec::new();
        if let Some(ctx) = budget {
            budget_stack.push(ctx);
        }

        while let Some(task) = tasks.pop() {
            match task {
                BuildTask::Visit(node) => {
                    push_visit_tasks(node, &mut tasks, &mut built, &mut budget_stack);
                }
                BuildTask::AssembleUnary(build) => {
                    let child = built.pop().expect("unary child");
                    let mctx = current_ctx(&budget_stack);
                    built.push(build(child, &mctx));
                }
                BuildTask::AssembleBinary(build) => {
                    let right = built.pop().expect("binary right");
                    let left = built.pop().expect("binary left");
                    let mctx = current_ctx(&budget_stack);
                    built.push(build(left, right, &mctx));
                }
                BuildTask::AssembleNary(build, count) => {
                    let start = built.len() - count;
                    let children: Vec<_> = built.drain(start..).collect();
                    let mctx = current_ctx(&budget_stack);
                    built.push(build(children, &mctx));
                }
                BuildTask::PopBudget => {
                    budget_stack.pop().expect("budget stack underflow");
                }
            }
        }

        built.pop().expect("materialized root operator")
    }
}

fn push_visit_tasks<'a>(
    node: &'a PlanNode,
    tasks: &mut Vec<BuildTask<'a>>,
    built: &mut Vec<Box<dyn StepOperator>>,
    budget_stack: &mut Vec<Arc<MemoryContext>>,
) {
    match node {
        PlanNode::Leaf(build) => {
            let mctx = current_ctx(budget_stack);
            built.push(build(&mctx));
        }
        PlanNode::Unary { upstream, build } => {
            tasks.push(BuildTask::AssembleUnary(build));
            tasks.push(BuildTask::Visit(upstream.as_ref().expect("unary upstream")));
        }
        PlanNode::Binary { left, right, build } => {
            tasks.push(BuildTask::AssembleBinary(build));
            tasks.push(BuildTask::Visit(right.as_ref().expect("binary right")));
            tasks.push(BuildTask::Visit(left.as_ref().expect("binary left")));
        }
        PlanNode::Nary { inputs, build } => {
            tasks.push(BuildTask::AssembleNary(build, inputs.len()));
            for input in inputs.iter().rev() {
                tasks.push(BuildTask::Visit(input.as_ref()));
            }
        }
        PlanNode::WithBudget { upstream, ctx } => {
            if budget_stack.is_empty() {
                budget_stack.push(Arc::clone(ctx));
                tasks.push(BuildTask::PopBudget);
            }
            tasks.push(BuildTask::Visit(
                upstream.as_ref().expect("with_budget upstream"),
            ));
        }
    }
}

impl Drop for PlanNode {
    fn drop(&mut self) {
        let mut stack = Vec::new();
        self.take_children(&mut stack);
        while let Some(arc) = stack.pop() {
            if let Ok(mut node) = Arc::try_unwrap(arc) {
                node.take_children(&mut stack);
            }
        }
    }
}

/// Scoped async guard registered on a `PullDriver` frame.
pub(crate) enum StepGuard {
    Timeout(tokio::time::Instant),
    BgError(tokio::sync::watch::Receiver<Option<SharedError>>),
}

/// Input delivered to `StepOperator::step`.
pub(crate) enum StepInput {
    Start,
    Chunk(Option<AnyChunk>),
    SubChunk(AnyChunk, Box<dyn StepOperator>),
    Error(PipeError),
}

/// Action returned by `StepOperator::step`.
pub(crate) enum StepAction {
    PullChild(usize),
    PullChildGuarded { slot: usize, guard: StepGuard },
    PushSub(Box<dyn StepOperator>),
    Await(StepFuture),
    Emit(Option<AnyChunk>),
    Fail(PipeError),
}

/// Non-recursive internal pull operator driven by `PullDriver`.
pub(crate) trait StepOperator: Send {
    fn step(&mut self, input: StepInput) -> StepAction;

    fn take_child(&mut self, _slot: usize) -> Option<Box<dyn StepOperator>> {
        None
    }

    fn put_child(&mut self, _slot: usize, _child: Box<dyn StepOperator>) {
        unreachable!("put_child called on StepOperator without child slots")
    }

    fn drain_children(&mut self, _out: &mut Vec<Box<dyn StepOperator>>) {}
}

/// Iteratively drop a `StepOperator` tree in post-order (children before parent).
pub(crate) fn drop_operator(root: Box<dyn StepOperator>) {
    let mut worklist: Vec<(Box<dyn StepOperator>, bool)> = vec![(root, false)];
    let mut children = Vec::new();

    while let Some((mut op, drained)) = worklist.pop() {
        if drained {
            drop(op);
        } else {
            op.drain_children(&mut children);
            if children.is_empty() {
                drop(op);
            } else {
                worklist.push((op, true));
                for child in children.drain(..) {
                    worklist.push((child, false));
                }
            }
        }
    }
}

enum FrameOrigin {
    Root,
    ChildSlot { slot: usize },
    Sub,
}

struct Frame {
    op: Box<dyn StepOperator>,
    origin: FrameOrigin,
    guard: Option<Box<StepGuard>>,
}

impl Frame {
    fn root(op: Box<dyn StepOperator>) -> Self {
        Self {
            op,
            origin: FrameOrigin::Root,
            guard: None,
        }
    }

    fn child(op: Box<dyn StepOperator>, slot: usize) -> Self {
        Self {
            op,
            origin: FrameOrigin::ChildSlot { slot },
            guard: None,
        }
    }

    fn sub(op: Box<dyn StepOperator>) -> Self {
        Self {
            op,
            origin: FrameOrigin::Sub,
            guard: None,
        }
    }
}

enum AwaitOutcome {
    Completed(Result<Option<AnyChunk>, PipeError>),
    GuardTripped { guard_idx: usize, error: PipeError },
}

async fn wait_for_bg_error(
    mut rx: tokio::sync::watch::Receiver<Option<SharedError>>,
) -> Option<SharedError> {
    match rx.wait_for(Option::is_some).await {
        Ok(val) => val.clone(),
        Err(_) => None,
    }
}

type WatchFut = Pin<Box<dyn Future<Output = Option<SharedError>> + Send>>;

async fn await_with_bg_watches(
    mut fut: StepFuture,
    earliest_timeout: Option<(usize, tokio::time::Instant)>,
    watches: Vec<(usize, tokio::sync::watch::Receiver<Option<SharedError>>)>,
) -> AwaitOutcome {
    let mut sleep =
        earliest_timeout.map(|(idx, deadline)| (idx, Box::pin(tokio::time::sleep_until(deadline))));
    let mut watch_futs: Vec<(usize, Option<WatchFut>)> = watches
        .into_iter()
        .map(|(idx, rx)| (idx, Some(Box::pin(wait_for_bg_error(rx)) as WatchFut)))
        .collect();

    std::future::poll_fn(|cx| {
        if let Poll::Ready(res) = fut.as_mut().poll(cx) {
            return Poll::Ready(AwaitOutcome::Completed(res));
        }

        if let Some((guard_idx, ref mut sleep_fut)) = sleep {
            if sleep_fut.as_mut().poll(cx).is_ready() {
                return Poll::Ready(AwaitOutcome::GuardTripped {
                    guard_idx,
                    error: PipeError::Timeout,
                });
            }
        }

        for (guard_idx, slot) in &mut watch_futs {
            let Some(watch_fut) = slot.as_mut() else {
                continue;
            };
            match watch_fut.as_mut().poll(cx) {
                Poll::Ready(Some(err)) => {
                    return Poll::Ready(AwaitOutcome::GuardTripped {
                        guard_idx: *guard_idx,
                        error: err.into_pipe_error(),
                    });
                }
                Poll::Ready(None) => {
                    *slot = None;
                }
                Poll::Pending => {}
            }
        }

        Poll::Pending
    })
    .await
}

enum ActiveGuards {
    Tripped {
        guard_idx: usize,
        error: PipeError,
    },
    Armed {
        earliest_timeout: Option<(usize, tokio::time::Instant)>,
        watches: Vec<(usize, tokio::sync::watch::Receiver<Option<SharedError>>)>,
    },
}

fn collect_guards(stack: &[Frame]) -> ActiveGuards {
    let mut earliest_timeout: Option<(usize, tokio::time::Instant)> = None;
    let mut watches: Vec<(usize, tokio::sync::watch::Receiver<Option<SharedError>>)> = Vec::new();

    for (idx, frame) in stack.iter().enumerate() {
        match frame.guard.as_deref() {
            Some(StepGuard::Timeout(deadline)) => {
                if earliest_timeout.is_none_or(|(_, cur)| *deadline < cur) {
                    earliest_timeout = Some((idx, *deadline));
                }
            }
            Some(StepGuard::BgError(rx)) => {
                if let Some(err) = &*rx.borrow() {
                    return ActiveGuards::Tripped {
                        guard_idx: idx,
                        error: err.clone().into_pipe_error(),
                    };
                }
                watches.push((idx, rx.clone()));
            }
            None => {}
        }
    }

    ActiveGuards::Armed {
        earliest_timeout,
        watches,
    }
}

async fn await_with_guards(guards: ActiveGuards, fut: StepFuture) -> AwaitOutcome {
    let (earliest_timeout, watches) = match guards {
        ActiveGuards::Tripped { guard_idx, error } => {
            return AwaitOutcome::GuardTripped { guard_idx, error };
        }
        ActiveGuards::Armed {
            earliest_timeout,
            watches,
        } => (earliest_timeout, watches),
    };

    if watches.is_empty() {
        match earliest_timeout {
            None => AwaitOutcome::Completed(fut.await),
            Some((guard_idx, deadline)) => {
                tokio::select! {
                    biased;
                    res = fut => AwaitOutcome::Completed(res),
                    () = tokio::time::sleep_until(deadline) => AwaitOutcome::GuardTripped {
                        guard_idx,
                        error: PipeError::Timeout,
                    },
                }
            }
        }
    } else {
        await_with_bg_watches(fut, earliest_timeout, watches).await
    }
}

/// Heap-stack trampoline driver that executes a `StepOperator` tree in O(1) OS stack.
pub(crate) struct PullDriver<B: Send + 'static> {
    stack: Vec<Frame>,
    active_guards: usize,
    budget: Option<Arc<MemoryContext>>,
    done: bool,
    _marker: PhantomData<fn() -> B>,
}

fn clear_frame_guard(frame: &mut Frame, active_guards: &mut usize) {
    if frame.guard.take().is_some() {
        *active_guards -= 1;
    }
}

enum SyncStepOutcome<B> {
    Done(Result<Option<Vec<B>>, PipeError>),
    Await(StepFuture),
    Yield(StepInput),
}

impl<B: Send + 'static> PullDriver<B> {
    pub(crate) fn new(root: Box<dyn StepOperator>) -> Self {
        let mut stack = Vec::with_capacity(8);
        stack.push(Frame::root(root));
        Self {
            stack,
            active_guards: 0,
            budget: None,
            done: false,
            _marker: PhantomData,
        }
    }

    pub(crate) fn from_plan(plan: &Arc<PlanNode>) -> Self {
        Self::from_plan_with_budget(plan, None)
    }

    pub(crate) fn from_plan_with_budget(
        plan: &Arc<PlanNode>,
        budget: Option<Arc<MemoryContext>>,
    ) -> Self {
        let effective_budget = budget.or_else(|| PlanNode::root_budget(plan));
        let root = PlanNode::materialize_with(plan, effective_budget.clone());
        let mut driver = Self::new(root);
        driver.budget = effective_budget;
        driver
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn budget(&self) -> Option<&Arc<MemoryContext>> {
        self.budget.as_ref()
    }

    fn check_sync_guards(&self) -> Option<(usize, PipeError)> {
        if self.active_guards == 0 {
            return None;
        }

        let now = tokio::time::Instant::now();
        let mut earliest_expired: Option<(usize, tokio::time::Instant)> = None;

        for (idx, frame) in self.stack.iter().enumerate() {
            match frame.guard.as_deref() {
                Some(StepGuard::BgError(rx)) => {
                    if let Some(err) = &*rx.borrow() {
                        return Some((idx, err.clone().into_pipe_error()));
                    }
                }
                Some(StepGuard::Timeout(deadline))
                    if now >= *deadline
                        && earliest_expired.is_none_or(|(_, cur)| *deadline < cur) =>
                {
                    earliest_expired = Some((idx, *deadline));
                }
                Some(StepGuard::Timeout(_)) | None => {}
            }
        }

        earliest_expired.map(|(idx, _)| (idx, PipeError::Timeout))
    }

    fn unwind_above(&mut self, guard_idx: usize) {
        while self.stack.len() > guard_idx + 1 {
            let mut unwound = self.stack.pop().expect("frame above guard");
            clear_frame_guard(&mut unwound, &mut self.active_guards);
            drop_operator(unwound.op);
        }
        clear_frame_guard(&mut self.stack[guard_idx], &mut self.active_guards);
    }

    fn push_child(&mut self, slot: usize) -> StepInput {
        let child = self
            .stack
            .last_mut()
            .expect("parent frame")
            .op
            .take_child(slot)
            .expect("missing child operator at slot");
        self.stack.push(Frame::child(child, slot));
        StepInput::Start
    }

    fn push_guarded_child(&mut self, slot: usize, guard: StepGuard) -> StepInput {
        match &guard {
            StepGuard::BgError(rx) => {
                if let Some(err) = &*rx.borrow() {
                    return StepInput::Error(err.clone().into_pipe_error());
                }
            }
            StepGuard::Timeout(deadline) => {
                if tokio::time::Instant::now() >= *deadline {
                    return StepInput::Error(PipeError::Timeout);
                }
            }
        }
        let top = self.stack.last_mut().expect("parent frame");
        let child = top
            .op
            .take_child(slot)
            .expect("missing child operator at slot");
        clear_frame_guard(top, &mut self.active_guards);
        top.guard = Some(Box::new(guard));
        self.active_guards += 1;
        self.stack.push(Frame::child(child, slot));
        StepInput::Start
    }

    fn deliver_emit_to_parent(&mut self, opt: Option<AnyChunk>) -> StepInput {
        let mut finished = self.stack.pop().expect("non-root frame");
        if self.active_guards != 0 {
            clear_frame_guard(&mut finished, &mut self.active_guards);
        }
        match finished.origin {
            FrameOrigin::ChildSlot { slot } => {
                let parent = self.stack.last_mut().expect("parent frame");
                if self.active_guards != 0 {
                    clear_frame_guard(parent, &mut self.active_guards);
                }
                parent.op.put_child(slot, finished.op);
                StepInput::Chunk(opt)
            }
            FrameOrigin::Sub => match opt {
                Some(chunk) => {
                    let parent = self.stack.last_mut().expect("parent frame");
                    if self.active_guards != 0 {
                        clear_frame_guard(parent, &mut self.active_guards);
                    }
                    StepInput::SubChunk(chunk, finished.op)
                }
                None => {
                    drop_operator(finished.op);
                    let parent = self.stack.last_mut().expect("parent frame");
                    if self.active_guards != 0 {
                        clear_frame_guard(parent, &mut self.active_guards);
                    }
                    StepInput::Chunk(None)
                }
            },
            FrameOrigin::Root => unreachable!("non-root frame cannot have Root origin"),
        }
    }

    fn deliver_fail_to_parent(&mut self, err: PipeError) -> StepInput {
        let mut finished = self.stack.pop().expect("non-root frame");
        clear_frame_guard(&mut finished, &mut self.active_guards);
        match finished.origin {
            FrameOrigin::ChildSlot { slot } => {
                let parent = self.stack.last_mut().expect("parent frame");
                clear_frame_guard(parent, &mut self.active_guards);
                parent.op.put_child(slot, finished.op);
                StepInput::Error(err)
            }
            FrameOrigin::Sub => {
                drop_operator(finished.op);
                let parent = self.stack.last_mut().expect("parent frame");
                clear_frame_guard(parent, &mut self.active_guards);
                StepInput::Error(err)
            }
            FrameOrigin::Root => unreachable!("non-root frame cannot have Root origin"),
        }
    }

    fn step_sync(&mut self, mut input: StepInput) -> SyncStepOutcome<B> {
        const COOP_STEP_INTERVAL: u32 = 6;

        let mut steps: u32 = 0;
        loop {
            if steps >= COOP_STEP_INTERVAL {
                return SyncStepOutcome::Yield(input);
            }
            steps += 1;

            if self.active_guards != 0
                && let Some((guard_idx, error)) = self.check_sync_guards()
            {
                if let StepInput::SubChunk(_, sub) = input {
                    drop_operator(sub);
                }
                self.unwind_above(guard_idx);
                input = StepInput::Error(error);
            }

            let action = self
                .stack
                .last_mut()
                .expect("non-empty stack")
                .op
                .step(input);
            match action {
                StepAction::PullChild(slot) => input = self.push_child(slot),
                StepAction::PullChildGuarded { slot, guard } => {
                    input = self.push_guarded_child(slot, guard);
                }
                StepAction::PushSub(sub) => {
                    self.stack.push(Frame::sub(sub));
                    input = StepInput::Start;
                }
                StepAction::Await(fut) => return SyncStepOutcome::Await(fut),
                StepAction::Emit(opt) => {
                    if self.stack.len() == 1 {
                        if self.active_guards != 0 {
                            clear_frame_guard(&mut self.stack[0], &mut self.active_guards);
                        }
                        return SyncStepOutcome::Done(match opt {
                            Some(chunk) => Ok(Some(unpack_chunk::<B>(chunk))),
                            None => {
                                self.done = true;
                                if let Some(root) = self.stack.pop() {
                                    drop_operator(root.op);
                                }
                                Ok(None)
                            }
                        });
                    }
                    input = self.deliver_emit_to_parent(opt);
                }
                StepAction::Fail(err) => {
                    if self.stack.len() == 1 {
                        if self.active_guards != 0 {
                            clear_frame_guard(&mut self.stack[0], &mut self.active_guards);
                        }
                        self.done = true;
                        if let Some(root) = self.stack.pop() {
                            drop_operator(root.op);
                        }
                        return SyncStepOutcome::Done(Err(err));
                    }
                    input = self.deliver_fail_to_parent(err);
                }
            }
        }
    }

    pub(crate) async fn next_chunk(&mut self) -> Result<Option<Vec<B>>, PipeError> {
        if self.done || self.stack.is_empty() {
            return Ok(None);
        }

        tokio::task::coop::consume_budget().await;

        let mut input = StepInput::Start;
        loop {
            match self.step_sync(input) {
                SyncStepOutcome::Done(res) => return res,
                SyncStepOutcome::Yield(next_input) => {
                    tokio::task::coop::consume_budget().await;
                    input = next_input;
                }
                SyncStepOutcome::Await(fut) => {
                    let guards = collect_guards(&self.stack);
                    match await_with_guards(guards, fut).await {
                        AwaitOutcome::Completed(Ok(opt)) => input = StepInput::Chunk(opt),
                        AwaitOutcome::Completed(Err(err)) => input = StepInput::Error(err),
                        AwaitOutcome::GuardTripped { guard_idx, error } => {
                            self.unwind_above(guard_idx);
                            input = StepInput::Error(error);
                        }
                    }
                }
            }
        }
    }
}

impl<B: Send + 'static> Drop for PullDriver<B> {
    fn drop(&mut self) {
        while let Some(frame) = self.stack.pop() {
            drop_operator(frame.op);
        }
    }
}

impl<B: Send + 'static> PullOperator<B> for PullDriver<B> {
    fn next_chunk(&mut self) -> ChunkFut<'_, B> {
        Box::pin(PullDriver::next_chunk(self))
    }
}

pub(crate) struct ExternalPullStep<B: Send + 'static> {
    op: Arc<tokio::sync::Mutex<Box<dyn PullOperator<B>>>>,
}

impl<B: Send + 'static> ExternalPullStep<B> {
    pub(crate) fn new(op: Box<dyn PullOperator<B>>) -> Self {
        Self {
            op: Arc::new(tokio::sync::Mutex::new(op)),
        }
    }
}

impl<B: Send + 'static> StepOperator for ExternalPullStep<B> {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => {
                let op = Arc::clone(&self.op);
                StepAction::Await(Box::pin(async move {
                    let mut guard = op.lock_owned().await;
                    match guard.next_chunk().await {
                        Ok(Some(chunk)) => Ok(Some(pack_chunk(chunk))),
                        Ok(None) => Ok(None),
                        Err(e) => Err(e),
                    }
                }))
            }
            StepInput::Chunk(opt) => StepAction::Emit(opt),
            StepInput::Error(e) => StepAction::Fail(e),
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::sync::Mutex;
    use std::time::Duration;

    struct VecChunksOp<T> {
        chunks: VecDeque<Vec<T>>,
    }

    impl<T: Send + 'static> VecChunksOp<T> {
        fn new(chunks: Vec<Vec<T>>) -> Self {
            Self {
                chunks: chunks.into(),
            }
        }
    }

    impl<T: Send + 'static> StepOperator for VecChunksOp<T> {
        fn step(&mut self, _input: StepInput) -> StepAction {
            match self.chunks.pop_front() {
                Some(chunk) => StepAction::Emit(Some(pack_chunk(chunk))),
                None => StepAction::Emit(None),
            }
        }
    }

    struct AddOneOp {
        child: Option<Box<dyn StepOperator>>,
    }

    impl StepOperator for AddOneOp {
        fn step(&mut self, input: StepInput) -> StepAction {
            match input {
                StepInput::Start => StepAction::PullChild(0),
                StepInput::Chunk(Some(chunk)) => {
                    let mut v = unpack_chunk::<i64>(chunk);
                    for x in &mut v {
                        *x += 1;
                    }
                    StepAction::Emit(Some(pack_chunk(v)))
                }
                StepInput::Chunk(None) => StepAction::Emit(None),
                StepInput::Error(e) => StepAction::Fail(e),
                StepInput::SubChunk(_, _) => unreachable!(),
            }
        }

        fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
            assert_eq!(slot, 0);
            self.child.take()
        }

        fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
            assert_eq!(slot, 0);
            self.child = Some(child);
        }

        fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
            if let Some(c) = self.child.take() {
                out.push(c);
            }
        }
    }

    struct ConcatOp {
        children: Vec<Option<Box<dyn StepOperator>>>,
        idx: usize,
    }

    impl StepOperator for ConcatOp {
        fn step(&mut self, input: StepInput) -> StepAction {
            match input {
                StepInput::Start => {
                    if self.idx < self.children.len() {
                        StepAction::PullChild(self.idx)
                    } else {
                        StepAction::Emit(None)
                    }
                }
                StepInput::Chunk(Some(chunk)) => StepAction::Emit(Some(chunk)),
                StepInput::Chunk(None) => {
                    self.idx += 1;
                    if self.idx < self.children.len() {
                        StepAction::PullChild(self.idx)
                    } else {
                        StepAction::Emit(None)
                    }
                }
                StepInput::Error(e) => StepAction::Fail(e),
                StepInput::SubChunk(_, _) => unreachable!(),
            }
        }

        fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
            self.children[slot].take()
        }

        fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
            self.children[slot] = Some(child);
        }

        fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
            for slot in &mut self.children {
                if let Some(c) = slot.take() {
                    out.push(c);
                }
            }
        }
    }

    struct NestedPushSubOp {
        remaining: usize,
        current_sub: Option<Box<dyn StepOperator>>,
        done: bool,
    }

    impl StepOperator for NestedPushSubOp {
        fn step(&mut self, input: StepInput) -> StepAction {
            match input {
                StepInput::Start => {
                    if self.done {
                        return StepAction::Emit(None);
                    }
                    if let Some(sub) = self.current_sub.take() {
                        return StepAction::PushSub(sub);
                    }
                    let sub: Box<dyn StepOperator> = if self.remaining > 0 {
                        Box::new(NestedPushSubOp {
                            remaining: self.remaining - 1,
                            current_sub: None,
                            done: false,
                        })
                    } else {
                        Box::new(VecChunksOp::new(vec![vec![10i64], vec![20i64]]))
                    };
                    StepAction::PushSub(sub)
                }
                StepInput::SubChunk(chunk, sub) => {
                    self.current_sub = Some(sub);
                    StepAction::Emit(Some(chunk))
                }
                StepInput::Chunk(None) => {
                    self.done = true;
                    StepAction::Emit(None)
                }
                StepInput::Error(e) => {
                    self.done = true;
                    StepAction::Fail(e)
                }
                StepInput::Chunk(Some(_)) => unreachable!(),
            }
        }

        fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
            if let Some(sub) = self.current_sub.take() {
                out.push(sub);
            }
        }
    }

    struct LogDropOp {
        label: &'static str,
        log: Arc<Mutex<Vec<&'static str>>>,
        child: Option<Box<dyn StepOperator>>,
    }

    impl Drop for LogDropOp {
        fn drop(&mut self) {
            self.log.lock().unwrap().push(self.label);
        }
    }

    impl StepOperator for LogDropOp {
        fn step(&mut self, input: StepInput) -> StepAction {
            match input {
                StepInput::Start => StepAction::PullChild(0),
                StepInput::Chunk(opt) => StepAction::Emit(opt),
                StepInput::Error(e) => StepAction::Fail(e),
                StepInput::SubChunk(_, _) => unreachable!(),
            }
        }

        fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
            assert_eq!(slot, 0);
            self.child.take()
        }

        fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
            assert_eq!(slot, 0);
            self.child = Some(child);
        }

        fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
            if let Some(c) = self.child.take() {
                out.push(c);
            }
        }
    }

    struct PendingAwaitLeaf;

    impl StepOperator for PendingAwaitLeaf {
        fn step(&mut self, input: StepInput) -> StepAction {
            match input {
                StepInput::Start => StepAction::Await(Box::pin(std::future::pending::<
                    Result<Option<AnyChunk>, PipeError>,
                >())),
                StepInput::Chunk(opt) => StepAction::Emit(opt),
                StepInput::Error(e) => StepAction::Fail(e),
                StepInput::SubChunk(_, _) => unreachable!(),
            }
        }
    }

    struct TimeoutGuardOp {
        duration: Duration,
        child: Option<Box<dyn StepOperator>>,
        log: Option<(Arc<Mutex<Vec<&'static str>>>, &'static str)>,
    }

    impl StepOperator for TimeoutGuardOp {
        fn step(&mut self, input: StepInput) -> StepAction {
            match input {
                StepInput::Start => {
                    let deadline = tokio::time::Instant::now() + self.duration;
                    StepAction::PullChildGuarded {
                        slot: 0,
                        guard: StepGuard::Timeout(deadline),
                    }
                }
                StepInput::Chunk(opt) => StepAction::Emit(opt),
                StepInput::Error(e) => {
                    if let Some((log, label)) = &self.log {
                        log.lock().unwrap().push(label);
                    }
                    StepAction::Fail(e)
                }
                StepInput::SubChunk(_, _) => unreachable!(),
            }
        }

        fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
            assert_eq!(slot, 0);
            self.child.take()
        }

        fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
            assert_eq!(slot, 0);
            self.child = Some(child);
        }

        fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
            if let Some(c) = self.child.take() {
                out.push(c);
            }
        }
    }

    struct BgErrorGuardOp {
        rx: tokio::sync::watch::Receiver<Option<SharedError>>,
        child: Option<Box<dyn StepOperator>>,
        log: Option<(Arc<Mutex<Vec<&'static str>>>, &'static str)>,
    }

    impl StepOperator for BgErrorGuardOp {
        fn step(&mut self, input: StepInput) -> StepAction {
            match input {
                StepInput::Start => StepAction::PullChildGuarded {
                    slot: 0,
                    guard: StepGuard::BgError(self.rx.clone()),
                },
                StepInput::Chunk(opt) => StepAction::Emit(opt),
                StepInput::Error(e) => {
                    if let Some((log, label)) = &self.log {
                        log.lock().unwrap().push(label);
                    }
                    StepAction::Fail(e)
                }
                StepInput::SubChunk(_, _) => unreachable!(),
            }
        }

        fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
            assert_eq!(slot, 0);
            self.child.take()
        }

        fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
            assert_eq!(slot, 0);
            self.child = Some(child);
        }

        fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
            if let Some(c) = self.child.take() {
                out.push(c);
            }
        }
    }

    #[test]
    fn any_chunk_pack_and_unpack_roundtrip() {
        let packed = pack_chunk(vec![1i32, 2, 3]);
        let unpacked = unpack_chunk::<i32>(packed);
        assert_eq!(unpacked, vec![1, 2, 3]);
    }

    #[test]
    fn plan_node_deep_10000_chain_build_pull_and_drop_on_256k_stack() {
        let handle = std::thread::Builder::new()
            .name("trampoline-10k".into())
            .stack_size(256 * 1024)
            .spawn(|| {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(async {
                    let mut node =
                        PlanNode::leaf(|_| Box::new(VecChunksOp::new(vec![vec![1i64, 2, 3]])));
                    for _ in 0..10_000 {
                        node = PlanNode::unary(node, |child, _| {
                            Box::new(AddOneOp { child: Some(child) })
                        });
                    }

                    let mut driver = PullDriver::<i64>::from_plan(&node);
                    let chunk = driver.next_chunk().await.unwrap();
                    assert_eq!(chunk, Some(vec![10_001, 10_002, 10_003]));
                    assert_eq!(driver.next_chunk().await.unwrap(), None);

                    let driver_unused = PullDriver::<i64>::from_plan(&node);
                    drop(driver_unused);

                    drop(node);
                });
            })
            .unwrap();
        handle.join().unwrap();
    }

    #[tokio::test]
    async fn plan_node_binary_and_nary_materialization() {
        let a = PlanNode::leaf(|_| Box::new(VecChunksOp::new(vec![vec![1i64, 2]])));
        let b = PlanNode::leaf(|_| Box::new(VecChunksOp::new(vec![vec![3i64, 4]])));
        let c = PlanNode::leaf(|_| Box::new(VecChunksOp::new(vec![vec![5i64]])));

        let bin = PlanNode::binary(Arc::clone(&a), Arc::clone(&b), |l, r, _| {
            Box::new(ConcatOp {
                children: vec![Some(l), Some(r)],
                idx: 0,
            })
        });
        let mut drv = PullDriver::<i64>::from_plan(&bin);
        assert_eq!(drv.next_chunk().await.unwrap(), Some(vec![1, 2]));
        assert_eq!(drv.next_chunk().await.unwrap(), Some(vec![3, 4]));
        assert_eq!(drv.next_chunk().await.unwrap(), None);

        let nary = PlanNode::nary(vec![a, b, c], |children, _| {
            Box::new(ConcatOp {
                children: children.into_iter().map(Some).collect(),
                idx: 0,
            })
        });
        let mut drv = PullDriver::<i64>::from_plan(&nary);
        assert_eq!(drv.next_chunk().await.unwrap(), Some(vec![1, 2]));
        assert_eq!(drv.next_chunk().await.unwrap(), Some(vec![3, 4]));
        assert_eq!(drv.next_chunk().await.unwrap(), Some(vec![5]));
        assert_eq!(drv.next_chunk().await.unwrap(), None);
    }

    #[test]
    fn push_sub_deep_2000_nesting_on_256k_stack() {
        let handle = std::thread::Builder::new()
            .name("trampoline-pushsub-2k".into())
            .stack_size(256 * 1024)
            .spawn(|| {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(async {
                    let mut driver = PullDriver::<i64>::new(Box::new(NestedPushSubOp {
                        remaining: 2_000,
                        current_sub: None,
                        done: false,
                    }));
                    assert_eq!(driver.next_chunk().await.unwrap(), Some(vec![10]));
                    assert_eq!(driver.next_chunk().await.unwrap(), Some(vec![20]));
                    assert_eq!(driver.next_chunk().await.unwrap(), None);

                    let mut driver_early = PullDriver::<i64>::new(Box::new(NestedPushSubOp {
                        remaining: 2_000,
                        current_sub: None,
                        done: false,
                    }));
                    assert_eq!(driver_early.next_chunk().await.unwrap(), Some(vec![10]));
                    drop(driver_early);
                });
            })
            .unwrap();
        handle.join().unwrap();
    }

    #[tokio::test]
    async fn await_leaf_yields_async_chunks_and_propagates_error() {
        struct AsyncLeaf {
            step: usize,
        }
        impl StepOperator for AsyncLeaf {
            fn step(&mut self, input: StepInput) -> StepAction {
                match input {
                    StepInput::Start => {
                        let s = self.step;
                        self.step += 1;
                        StepAction::Await(Box::pin(async move {
                            tokio::task::yield_now().await;
                            match s {
                                0 => Ok(Some(pack_chunk(vec![7i32, 8]))),
                                _ => Err(PipeError::from("async leaf failed")),
                            }
                        }))
                    }
                    StepInput::Chunk(opt) => StepAction::Emit(opt),
                    StepInput::Error(e) => StepAction::Fail(e),
                    StepInput::SubChunk(_, _) => unreachable!(),
                }
            }
        }

        let mut driver = PullDriver::<i32>::new(Box::new(AsyncLeaf { step: 0 }));
        assert_eq!(driver.next_chunk().await.unwrap(), Some(vec![7, 8]));
        let err = driver.next_chunk().await.unwrap_err();
        assert_eq!(err.to_string(), "async leaf failed");
    }

    #[tokio::test]
    async fn pull_driver_implements_pull_operator_trait() {
        let mut driver: Box<dyn PullOperator<i32>> =
            Box::new(PullDriver::<i32>::new(Box::new(VecChunksOp::new(vec![
                vec![1, 2],
                vec![3],
            ]))));
        assert_eq!(driver.next_chunk().await.unwrap(), Some(vec![1, 2]));
        assert_eq!(driver.next_chunk().await.unwrap(), Some(vec![3]));
        assert_eq!(driver.next_chunk().await.unwrap(), None);
    }

    #[tokio::test]
    async fn lifo_finalizer_unwind_on_eof_error_and_drop() {
        let log_eof = Arc::new(Mutex::new(Vec::new()));
        let op_eof = LogDropOp {
            label: "outer",
            log: Arc::clone(&log_eof),
            child: Some(Box::new(LogDropOp {
                label: "inner",
                log: Arc::clone(&log_eof),
                child: Some(Box::new(VecChunksOp::new(vec![vec![1i32]]))),
            })),
        };
        let mut drv = PullDriver::<i32>::new(Box::new(op_eof));
        assert_eq!(drv.next_chunk().await.unwrap(), Some(vec![1]));
        assert_eq!(drv.next_chunk().await.unwrap(), None);
        assert_eq!(*log_eof.lock().unwrap(), vec!["inner", "outer"]);

        struct FailLeaf;
        impl StepOperator for FailLeaf {
            fn step(&mut self, _input: StepInput) -> StepAction {
                StepAction::Fail(PipeError::Closed)
            }
        }
        let log_err = Arc::new(Mutex::new(Vec::new()));
        let op_err = LogDropOp {
            label: "outer",
            log: Arc::clone(&log_err),
            child: Some(Box::new(LogDropOp {
                label: "inner",
                log: Arc::clone(&log_err),
                child: Some(Box::new(FailLeaf)),
            })),
        };
        let mut drv = PullDriver::<i32>::new(Box::new(op_err));
        assert!(matches!(drv.next_chunk().await, Err(PipeError::Closed)));
        assert_eq!(*log_err.lock().unwrap(), vec!["inner", "outer"]);

        let log_drop = Arc::new(Mutex::new(Vec::new()));
        let op_drop = LogDropOp {
            label: "outer",
            log: Arc::clone(&log_drop),
            child: Some(Box::new(LogDropOp {
                label: "inner",
                log: Arc::clone(&log_drop),
                child: Some(Box::new(VecChunksOp::new(vec![vec![1i32], vec![2]]))),
            })),
        };
        let mut drv = PullDriver::<i32>::new(Box::new(op_drop));
        assert_eq!(drv.next_chunk().await.unwrap(), Some(vec![1]));
        drop(drv);
        assert_eq!(*log_drop.lock().unwrap(), vec!["inner", "outer"]);
    }

    #[tokio::test]
    async fn timeout_guard_trips_and_unwinds_frames_lifo() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let op = TimeoutGuardOp {
            duration: Duration::from_millis(20),
            log: Some((Arc::clone(&log), "timeout_caught")),
            child: Some(Box::new(LogDropOp {
                label: "mid",
                log: Arc::clone(&log),
                child: Some(Box::new(LogDropOp {
                    label: "inner",
                    log: Arc::clone(&log),
                    child: Some(Box::new(PendingAwaitLeaf)),
                })),
            })),
        };
        let mut drv = PullDriver::<i32>::new(Box::new(op));
        let err = drv.next_chunk().await.unwrap_err();
        assert!(matches!(err, PipeError::Timeout));
        assert_eq!(*log.lock().unwrap(), vec!["inner", "mid", "timeout_caught"]);
    }

    #[tokio::test]
    async fn nested_timeout_guards_earliest_deadline_wins() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let inner = TimeoutGuardOp {
            duration: Duration::from_secs(10),
            log: Some((Arc::clone(&log), "inner_timeout")),
            child: Some(Box::new(LogDropOp {
                label: "leaf_wrap",
                log: Arc::clone(&log),
                child: Some(Box::new(PendingAwaitLeaf)),
            })),
        };
        let outer = TimeoutGuardOp {
            duration: Duration::from_millis(20),
            log: Some((Arc::clone(&log), "outer_timeout")),
            child: Some(Box::new(inner)),
        };
        let mut drv = PullDriver::<i32>::new(Box::new(outer));
        let err = drv.next_chunk().await.unwrap_err();
        assert!(matches!(err, PipeError::Timeout));
        assert_eq!(*log.lock().unwrap(), vec!["leaf_wrap", "outer_timeout"]);
    }

    #[tokio::test]
    async fn bg_error_guard_trips_and_unwinds_frames_lifo() {
        let (tx, rx) = tokio::sync::watch::channel::<Option<SharedError>>(None);
        let log = Arc::new(Mutex::new(Vec::new()));
        let op = BgErrorGuardOp {
            rx,
            log: Some((Arc::clone(&log), "bg_caught")),
            child: Some(Box::new(LogDropOp {
                label: "inner",
                log: Arc::clone(&log),
                child: Some(Box::new(PendingAwaitLeaf)),
            })),
        };

        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(15)).await;
            let _ = tx.send(Some(SharedError::new(PipeError::from("bg boom"))));
        });

        let mut drv = PullDriver::<i32>::new(Box::new(op));
        let err = drv.next_chunk().await.unwrap_err();
        assert_eq!(err.to_string(), "bg boom");
        assert_eq!(*log.lock().unwrap(), vec!["inner", "bg_caught"]);
    }

    #[tokio::test]
    async fn bg_error_guard_clean_sender_drop_does_not_abort_main() {
        let (tx, rx) = tokio::sync::watch::channel::<Option<SharedError>>(None);
        drop(tx);

        struct DelayedLeaf;
        impl StepOperator for DelayedLeaf {
            fn step(&mut self, input: StepInput) -> StepAction {
                match input {
                    StepInput::Start => StepAction::Await(Box::pin(async move {
                        tokio::time::sleep(Duration::from_millis(15)).await;
                        Ok(Some(pack_chunk(vec![42i32])))
                    })),
                    StepInput::Chunk(opt) => StepAction::Emit(opt),
                    StepInput::Error(e) => StepAction::Fail(e),
                    StepInput::SubChunk(_, _) => unreachable!(),
                }
            }
        }

        let op = BgErrorGuardOp {
            rx,
            log: None,
            child: Some(Box::new(DelayedLeaf)),
        };
        let mut drv = PullDriver::<i32>::new(Box::new(op));
        assert_eq!(drv.next_chunk().await.unwrap(), Some(vec![42]));
    }

    #[tokio::test]
    async fn bg_error_guard_already_failed_trips_immediately() {
        let (tx, rx) = tokio::sync::watch::channel::<Option<SharedError>>(None);
        let _ = tx.send(Some(SharedError::new(PipeError::Closed)));
        let op = BgErrorGuardOp {
            rx,
            log: None,
            child: Some(Box::new(PendingAwaitLeaf)),
        };
        let mut drv = PullDriver::<i32>::new(Box::new(op));
        let err = drv.next_chunk().await.unwrap_err();
        assert!(matches!(err, PipeError::Closed));
    }

    #[tokio::test]
    async fn trampoline_consumes_cooperative_budget() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct SpinThenEmit {
            remaining: usize,
        }
        impl StepOperator for SpinThenEmit {
            fn step(&mut self, _input: StepInput) -> StepAction {
                if self.remaining > 0 {
                    self.remaining -= 1;
                    StepAction::PullChild(0)
                } else {
                    StepAction::Emit(Some(pack_chunk(vec![1i32])))
                }
            }

            fn take_child(&mut self, _slot: usize) -> Option<Box<dyn StepOperator>> {
                Some(Box::new(VecChunksOp::<i32>::new(vec![])))
            }

            fn put_child(&mut self, _slot: usize, _child: Box<dyn StepOperator>) {}
        }

        let sibling_ran = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&sibling_ran);
        let sibling = tokio::spawn(async move {
            flag.store(true, Ordering::SeqCst);
        });

        let mut drv = PullDriver::<i32>::new(Box::new(SpinThenEmit { remaining: 500 }));
        let res = drv.next_chunk().await.unwrap();
        assert_eq!(res, Some(vec![1]));
        assert!(
            sibling_ran.load(Ordering::SeqCst),
            "trampoline loop did not yield cooperative budget to sibling task"
        );
        sibling.await.unwrap();
    }

    #[tokio::test]
    async fn combined_timeout_and_bg_error_guards_timeout_wins() {
        let (_tx, rx) = tokio::sync::watch::channel::<Option<SharedError>>(None);
        let log = Arc::new(Mutex::new(Vec::new()));
        let bg = BgErrorGuardOp {
            rx,
            log: Some((Arc::clone(&log), "bg_caught")),
            child: Some(Box::new(LogDropOp {
                label: "inner",
                log: Arc::clone(&log),
                child: Some(Box::new(PendingAwaitLeaf)),
            })),
        };
        let timeout = TimeoutGuardOp {
            duration: Duration::from_millis(20),
            log: Some((Arc::clone(&log), "timeout_caught")),
            child: Some(Box::new(bg)),
        };
        let mut drv = PullDriver::<i32>::new(Box::new(timeout));
        let err = drv.next_chunk().await.unwrap_err();
        assert!(matches!(err, PipeError::Timeout));
        assert_eq!(*log.lock().unwrap(), vec!["inner", "timeout_caught"]);
    }

    #[tokio::test]
    async fn combined_timeout_and_bg_error_guards_bg_error_wins() {
        let (tx, rx) = tokio::sync::watch::channel::<Option<SharedError>>(None);
        let log = Arc::new(Mutex::new(Vec::new()));
        let timeout = TimeoutGuardOp {
            duration: Duration::from_secs(10),
            log: Some((Arc::clone(&log), "timeout_caught")),
            child: Some(Box::new(LogDropOp {
                label: "inner",
                log: Arc::clone(&log),
                child: Some(Box::new(PendingAwaitLeaf)),
            })),
        };
        let bg = BgErrorGuardOp {
            rx,
            log: Some((Arc::clone(&log), "bg_caught")),
            child: Some(Box::new(timeout)),
        };

        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(15)).await;
            let _ = tx.send(Some(SharedError::new(PipeError::from("bg first"))));
        });

        let mut drv = PullDriver::<i32>::new(Box::new(bg));
        let err = drv.next_chunk().await.unwrap_err();
        assert_eq!(err.to_string(), "bg first");
        assert_eq!(*log.lock().unwrap(), vec!["inner", "bg_caught"]);
    }

    #[tokio::test]
    async fn cancelled_mid_await_drops_stack_lifo() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let op = LogDropOp {
            label: "outer",
            log: Arc::clone(&log),
            child: Some(Box::new(LogDropOp {
                label: "inner",
                log: Arc::clone(&log),
                child: Some(Box::new(PendingAwaitLeaf)),
            })),
        };
        let mut drv = PullDriver::<i32>::new(Box::new(op));
        let timed = tokio::time::timeout(Duration::from_millis(10), drv.next_chunk()).await;
        assert!(timed.is_err());
        assert!(log.lock().unwrap().is_empty());
        drop(drv);
        assert_eq!(*log.lock().unwrap(), vec!["inner", "outer"]);
    }

    struct SyncSpinOp;

    impl StepOperator for SyncSpinOp {
        fn step(&mut self, _input: StepInput) -> StepAction {
            StepAction::PullChild(0)
        }

        fn take_child(&mut self, _slot: usize) -> Option<Box<dyn StepOperator>> {
            Some(Box::new(VecChunksOp::<i32>::new(vec![])))
        }

        fn put_child(&mut self, _slot: usize, _child: Box<dyn StepOperator>) {}
    }

    #[tokio::test]
    async fn timeout_guard_trips_on_sync_spinning_child() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let op = TimeoutGuardOp {
            duration: Duration::from_millis(15),
            log: Some((Arc::clone(&log), "timeout_caught")),
            child: Some(Box::new(LogDropOp {
                label: "inner",
                log: Arc::clone(&log),
                child: Some(Box::new(SyncSpinOp)),
            })),
        };
        let mut drv = PullDriver::<i32>::new(Box::new(op));
        let res = tokio::time::timeout(Duration::from_millis(250), drv.next_chunk())
            .await
            .expect("sync spinning child should trip timeout guard instead of hanging");
        assert!(matches!(res, Err(PipeError::Timeout)));
        assert_eq!(*log.lock().unwrap(), vec!["inner", "timeout_caught"]);
    }

    #[tokio::test]
    async fn timeout_guard_already_expired_trips_immediately() {
        let op = TimeoutGuardOp {
            duration: Duration::ZERO,
            log: None,
            child: Some(Box::new(VecChunksOp::new(vec![vec![1i32]]))),
        };
        let mut drv = PullDriver::<i32>::new(Box::new(op));
        let err = drv.next_chunk().await.unwrap_err();
        assert!(matches!(err, PipeError::Timeout));
    }

    #[tokio::test]
    async fn bg_error_guard_trips_on_sync_spinning_child() {
        let (tx, rx) = tokio::sync::watch::channel::<Option<SharedError>>(None);
        let log = Arc::new(Mutex::new(Vec::new()));
        let op = BgErrorGuardOp {
            rx,
            log: Some((Arc::clone(&log), "bg_caught")),
            child: Some(Box::new(LogDropOp {
                label: "inner",
                log: Arc::clone(&log),
                child: Some(Box::new(SyncSpinOp)),
            })),
        };

        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(15)).await;
            let _ = tx.send(Some(SharedError::new(PipeError::from("sync bg boom"))));
        });

        let mut drv = PullDriver::<i32>::new(Box::new(op));
        let res = tokio::time::timeout(Duration::from_millis(250), drv.next_chunk())
            .await
            .expect("sync spinning child should trip bg_error guard instead of hanging");
        let err = res.unwrap_err();
        assert_eq!(err.to_string(), "sync bg boom");
        assert_eq!(*log.lock().unwrap(), vec!["inner", "bg_caught"]);
    }

    #[tokio::test]
    async fn nested_timeout_inner_shorter_recovers_while_outer_stays_intact() {
        struct RecoverTimeoutOp {
            child: Option<Box<dyn StepOperator>>,
            recovered: bool,
        }

        impl StepOperator for RecoverTimeoutOp {
            fn step(&mut self, input: StepInput) -> StepAction {
                match input {
                    StepInput::Start => {
                        if self.recovered {
                            StepAction::Emit(None)
                        } else {
                            StepAction::PullChild(0)
                        }
                    }
                    StepInput::Chunk(opt) => StepAction::Emit(opt),
                    StepInput::Error(PipeError::Timeout) => {
                        self.recovered = true;
                        StepAction::Emit(Some(pack_chunk(vec![99i32])))
                    }
                    StepInput::Error(e) => StepAction::Fail(e),
                    StepInput::SubChunk(_, _) => unreachable!(),
                }
            }

            fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
                assert_eq!(slot, 0);
                self.child.take()
            }

            fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
                assert_eq!(slot, 0);
                self.child = Some(child);
            }

            fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
                if let Some(c) = self.child.take() {
                    out.push(c);
                }
            }
        }

        let log = Arc::new(Mutex::new(Vec::new()));
        let inner = TimeoutGuardOp {
            duration: Duration::from_millis(20),
            log: Some((Arc::clone(&log), "inner_timeout")),
            child: Some(Box::new(LogDropOp {
                label: "inner_leaf",
                log: Arc::clone(&log),
                child: Some(Box::new(PendingAwaitLeaf)),
            })),
        };
        let recover = RecoverTimeoutOp {
            child: Some(Box::new(inner)),
            recovered: false,
        };
        let outer = TimeoutGuardOp {
            duration: Duration::from_secs(10),
            log: Some((Arc::clone(&log), "outer_timeout")),
            child: Some(Box::new(recover)),
        };

        let mut drv = PullDriver::<i32>::new(Box::new(outer));
        assert_eq!(drv.next_chunk().await.unwrap(), Some(vec![99]));
        assert_eq!(drv.next_chunk().await.unwrap(), None);
        assert_eq!(*log.lock().unwrap(), vec!["inner_leaf", "inner_timeout"]);
    }

    struct DummyBudget;

    impl crate::budget::MemoryBudget for DummyBudget {
        fn charge(&self, _bytes: usize) -> Result<(), crate::budget::MemoryExceeded> {
            Ok(())
        }

        fn release(&self, _bytes: usize) {}
    }

    fn make_ctx() -> Arc<crate::budget::MemoryContext> {
        Arc::new(crate::budget::MemoryContext::new(Arc::new(DummyBudget)))
    }

    #[test]
    fn plan_node_with_budget_propagates_to_all_factories_and_driver() {
        let ctx = make_ctx();
        let seen = Arc::new(Mutex::new(Vec::<(&'static str, bool)>::new()));

        let s1 = Arc::clone(&seen);
        let c1 = Arc::clone(&ctx);
        let leaf_a = PlanNode::leaf(move |mctx| {
            s1.lock()
                .unwrap()
                .push(("leaf_a", mctx.budget.is_some_and(|b| Arc::ptr_eq(b, &c1))));
            Box::new(VecChunksOp::new(vec![vec![1i64]]))
        });

        let s2 = Arc::clone(&seen);
        let c2 = Arc::clone(&ctx);
        let unary = PlanNode::unary(leaf_a, move |child, mctx| {
            s2.lock()
                .unwrap()
                .push(("unary", mctx.budget.is_some_and(|b| Arc::ptr_eq(b, &c2))));
            Box::new(AddOneOp { child: Some(child) })
        });

        let s3 = Arc::clone(&seen);
        let c3 = Arc::clone(&ctx);
        let leaf_b = PlanNode::leaf(move |mctx| {
            s3.lock()
                .unwrap()
                .push(("leaf_b", mctx.budget.is_some_and(|b| Arc::ptr_eq(b, &c3))));
            Box::new(VecChunksOp::new(vec![vec![2i64]]))
        });

        let s4 = Arc::clone(&seen);
        let c4 = Arc::clone(&ctx);
        let bin = PlanNode::binary(unary, leaf_b, move |l, r, mctx| {
            s4.lock()
                .unwrap()
                .push(("binary", mctx.budget.is_some_and(|b| Arc::ptr_eq(b, &c4))));
            Box::new(ConcatOp {
                children: vec![Some(l), Some(r)],
                idx: 0,
            })
        });

        let s5 = Arc::clone(&seen);
        let c5 = Arc::clone(&ctx);
        let nary = PlanNode::nary(vec![bin], move |children, mctx| {
            s5.lock()
                .unwrap()
                .push(("nary", mctx.budget.is_some_and(|b| Arc::ptr_eq(b, &c5))));
            Box::new(ConcatOp {
                children: children.into_iter().map(Some).collect(),
                idx: 0,
            })
        });

        let root = PlanNode::with_budget(nary, Arc::clone(&ctx));
        assert!(
            PlanNode::root_budget(&root).is_some_and(|b| Arc::ptr_eq(&b, &ctx)),
            "root_budget should return the attached MemoryContext"
        );

        let drv = PullDriver::<i64>::from_plan(&root);
        assert!(
            drv.budget().is_some_and(|b| Arc::ptr_eq(b, &ctx)),
            "PullDriver::budget should carry the root MemoryContext"
        );

        let recorded = seen.lock().unwrap();
        assert_eq!(recorded.len(), 5);
        for (name, matched) in recorded.iter() {
            assert!(*matched, "factory {name} did not receive the outer budget");
        }
    }

    #[test]
    fn plan_node_outer_budget_wins_over_inner() {
        let outer = make_ctx();
        let inner = make_ctx();
        let seen = Arc::new(Mutex::new(None::<Arc<crate::budget::MemoryContext>>));

        let s = Arc::clone(&seen);
        let leaf = PlanNode::leaf(move |mctx| {
            *s.lock().unwrap() = mctx.budget_cloned();
            Box::new(VecChunksOp::new(vec![vec![1i64]]))
        });
        let inner_node = PlanNode::with_budget(leaf, Arc::clone(&inner));
        let outer_node = PlanNode::with_budget(inner_node, Arc::clone(&outer));

        let drv = PullDriver::<i64>::from_plan(&outer_node);
        assert!(drv.budget().is_some_and(|b| Arc::ptr_eq(b, &outer)));
        let leaf_ctx = seen.lock().unwrap().clone().expect("leaf saw budget");
        assert!(Arc::ptr_eq(&leaf_ctx, &outer));
        assert!(!Arc::ptr_eq(&leaf_ctx, &inner));

        let s2 = Arc::clone(&seen);
        *s2.lock().unwrap() = None;
        let leaf2 = PlanNode::leaf(move |mctx| {
            *s2.lock().unwrap() = mctx.budget_cloned();
            Box::new(VecChunksOp::new(vec![vec![1i64]]))
        });
        let inner_only = PlanNode::with_budget(leaf2, Arc::clone(&inner));
        let drv2 = PullDriver::<i64>::from_plan_with_budget(&inner_only, Some(Arc::clone(&outer)));
        assert!(drv2.budget().is_some_and(|b| Arc::ptr_eq(b, &outer)));
        let leaf2_ctx = seen.lock().unwrap().clone().expect("leaf2 saw budget");
        assert!(Arc::ptr_eq(&leaf2_ctx, &outer));
    }

    #[test]
    fn plan_node_with_budget_does_not_leak_across_binary_or_nary_siblings() {
        let left_ctx = make_ctx();
        let right_seen = Arc::new(Mutex::new(None::<Arc<crate::budget::MemoryContext>>));
        let bin_seen = Arc::new(Mutex::new(None::<Arc<crate::budget::MemoryContext>>));

        let left_leaf = PlanNode::leaf(|_| Box::new(VecChunksOp::new(vec![vec![1i64]])));
        let left_budgeted = PlanNode::with_budget(left_leaf, Arc::clone(&left_ctx));

        let rs = Arc::clone(&right_seen);
        let right_leaf = PlanNode::leaf(move |mctx| {
            *rs.lock().unwrap() = mctx.budget_cloned();
            Box::new(VecChunksOp::new(vec![vec![2i64]]))
        });

        let bs = Arc::clone(&bin_seen);
        let bin = PlanNode::binary(left_budgeted, right_leaf, move |l, r, mctx| {
            *bs.lock().unwrap() = mctx.budget_cloned();
            Box::new(ConcatOp {
                children: vec![Some(l), Some(r)],
                idx: 0,
            })
        });

        let _ = PlanNode::materialize(&bin);
        assert!(
            right_seen.lock().unwrap().is_none(),
            "left WithBudget leaked into right binary sibling"
        );
        assert!(
            bin_seen.lock().unwrap().is_none(),
            "left WithBudget leaked into binary parent"
        );

        let n0_ctx = make_ctx();
        let n1_seen = Arc::new(Mutex::new(None::<Arc<crate::budget::MemoryContext>>));
        let nary_seen = Arc::new(Mutex::new(None::<Arc<crate::budget::MemoryContext>>));

        let n0 = PlanNode::with_budget(
            PlanNode::leaf(|_| Box::new(VecChunksOp::new(vec![vec![1i64]]))),
            n0_ctx,
        );
        let n1s = Arc::clone(&n1_seen);
        let n1 = PlanNode::leaf(move |mctx| {
            *n1s.lock().unwrap() = mctx.budget_cloned();
            Box::new(VecChunksOp::new(vec![vec![2i64]]))
        });
        let ns = Arc::clone(&nary_seen);
        let nary = PlanNode::nary(vec![n0, n1], move |children, mctx| {
            *ns.lock().unwrap() = mctx.budget_cloned();
            Box::new(ConcatOp {
                children: children.into_iter().map(Some).collect(),
                idx: 0,
            })
        });

        let _ = PlanNode::materialize(&nary);
        assert!(
            n1_seen.lock().unwrap().is_none(),
            "first Nary branch WithBudget leaked into sibling"
        );
        assert!(
            nary_seen.lock().unwrap().is_none(),
            "first Nary branch WithBudget leaked into Nary parent"
        );
    }

    #[test]
    fn plan_node_deep_with_budget_chain_drops_iteratively_on_256k_stack() {
        let handle = std::thread::Builder::new()
            .name("trampoline-budget-10k".into())
            .stack_size(256 * 1024)
            .spawn(|| {
                let ctx = make_ctx();
                let mut node =
                    PlanNode::leaf(|_| Box::new(VecChunksOp::new(vec![vec![1i64, 2, 3]])));
                for _ in 0..10_000 {
                    node = PlanNode::with_budget(node, Arc::clone(&ctx));
                }
                let _op = PlanNode::materialize(&node);
                drop(node);
            })
            .unwrap();
        handle.join().unwrap();
    }
}
