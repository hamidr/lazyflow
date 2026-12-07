//! Internal step operator structs used by pipeline operators.

use std::cmp::{Ordering, Reverse};
use std::collections::{BinaryHeap, HashSet, VecDeque};
use std::future::Future;
use std::hash::Hash;
use std::marker::PhantomData;
use std::sync::Arc;

use crate::budget::{ChargeGuard, Charged, ChargedChunk, MemoryContext, Sizer};
use crate::pull::PipeError;
use crate::trampoline::{
    AnyChunk, PlanNode, PullDriver, StepAction, StepGuard, StepInput, StepOperator, drop_operator,
    pack_chunk, unpack_chunk,
};

use super::Pipe;

type AcquireFn<R> = Arc<
    dyn Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<R, PipeError>> + Send>>
        + Send
        + Sync,
>;

pub(super) enum BracketState<B: Send + 'static, R: Send + Sync + 'static> {
    Pending {
        acquire: AcquireFn<R>,
        use_resource: Arc<dyn Fn(Arc<R>) -> Pipe<B> + Send + Sync>,
        release: Arc<dyn Fn(Arc<R>) + Send + Sync>,
    },
    Acquiring {
        use_resource: Arc<dyn Fn(Arc<R>) -> Pipe<B> + Send + Sync>,
        release: Arc<dyn Fn(Arc<R>) + Send + Sync>,
    },
    Active {
        inner: Option<Box<dyn StepOperator>>,
        resource: Arc<R>,
        release: Arc<dyn Fn(Arc<R>) + Send + Sync>,
    },
    Done,
}

pub(super) struct PullBracket<B: Send + 'static, R: Send + Sync + 'static> {
    pub(super) state: BracketState<B, R>,
    pub(super) budget: Option<Arc<MemoryContext>>,
}

impl<B: Send + 'static, R: Send + Sync + 'static> PullBracket<B, R> {
    fn release_active(&mut self) {
        let old = std::mem::replace(&mut self.state, BracketState::Done);
        if let BracketState::Active {
            mut inner,
            resource,
            release,
        } = old
        {
            if let Some(op) = inner.take() {
                drop_operator(op);
            }
            release(resource);
        }
    }
}

impl<B: Send + 'static, R: Send + Sync + 'static> Drop for PullBracket<B, R> {
    fn drop(&mut self) {
        self.release_active();
    }
}

impl<B: Send + 'static, R: Send + Sync + 'static> StepOperator for PullBracket<B, R> {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => match &self.state {
                BracketState::Pending { .. } => {
                    let old = std::mem::replace(&mut self.state, BracketState::Done);
                    let BracketState::Pending {
                        acquire,
                        use_resource,
                        release,
                    } = old
                    else {
                        unreachable!();
                    };
                    self.state = BracketState::Acquiring {
                        use_resource,
                        release,
                    };
                    StepAction::Await(Box::pin(async move {
                        let resource = Arc::new(acquire().await?);
                        Ok(Some(Box::new(resource) as AnyChunk))
                    }))
                }
                BracketState::Active { .. } => StepAction::PullChild(0),
                BracketState::Acquiring { .. } | BracketState::Done => StepAction::Emit(None),
            },
            StepInput::Chunk(Some(chunk)) => match &self.state {
                BracketState::Acquiring { .. } => {
                    let old = std::mem::replace(&mut self.state, BracketState::Done);
                    let BracketState::Acquiring {
                        use_resource,
                        release,
                    } = old
                    else {
                        unreachable!();
                    };
                    let resource = *chunk
                        .downcast::<Arc<R>>()
                        .expect("bracket resource type mismatch");
                    let inner = use_resource(Arc::clone(&resource))
                        .into_step_with_budget(self.budget.clone());
                    self.state = BracketState::Active {
                        inner: Some(inner),
                        resource,
                        release,
                    };
                    StepAction::PullChild(0)
                }
                BracketState::Active { .. } => StepAction::Emit(Some(chunk)),
                BracketState::Pending { .. } | BracketState::Done => StepAction::Emit(None),
            },
            StepInput::Chunk(None) => {
                self.release_active();
                StepAction::Emit(None)
            }
            StepInput::Error(e) => {
                self.release_active();
                StepAction::Fail(e)
            }
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        match &mut self.state {
            BracketState::Active { inner, .. } => inner.take(),
            _ => None,
        }
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        if let BracketState::Active { inner, .. } = &mut self.state {
            *inner = Some(child);
        } else {
            drop_operator(child);
        }
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let BracketState::Active { inner, .. } = &mut self.state {
            if let Some(op) = inner.take() {
                out.push(op);
            }
        }
    }
}

struct Side<B> {
    pull: Option<Box<dyn StepOperator>>,
    buf: VecDeque<Charged<B>>,
    done: bool,
}

impl<B: Send + 'static> Side<B> {
    fn new(pull: Box<dyn StepOperator>) -> Self {
        Self {
            pull: Some(pull),
            buf: VecDeque::new(),
            done: false,
        }
    }

    fn needs_refill(&self) -> bool {
        self.buf.is_empty() && !self.done
    }

    fn exhausted(&self) -> bool {
        self.buf.is_empty() && self.done
    }
}

pub(super) struct PullInterleave<B: Send + 'static> {
    sides: [Side<B>; 2],
    turn: usize,
    refilling: usize,
    guard: ChargeGuard,
    sizer: Sizer<B>,
}

impl<B: Send + 'static> PullInterleave<B> {
    pub(super) fn new(
        left: Box<dyn StepOperator>,
        right: Box<dyn StepOperator>,
        budget: Option<Arc<MemoryContext>>,
    ) -> Self {
        let sizer = budget
            .as_ref()
            .map(|ctx| ctx.sizer_for::<B>())
            .unwrap_or(Sizer::SizeOf);
        Self {
            sides: [Side::new(left), Side::new(right)],
            turn: 0,
            refilling: 0,
            guard: ChargeGuard::new(budget),
            sizer,
        }
    }

    fn advance(&mut self) -> StepAction {
        let mut out = Vec::new();
        let mut released = 0usize;
        loop {
            let (turn, other) = (self.turn, 1 - self.turn);
            if self.sides[turn].needs_refill() {
                self.guard.release(released);
                if !out.is_empty() {
                    return StepAction::Emit(Some(pack_chunk(out)));
                }
                self.refilling = turn;
                return StepAction::PullChild(turn);
            } else if let Some(item) = self.sides[turn].buf.pop_front() {
                let (value, bytes) = item.into_parts();
                released = released.saturating_add(bytes);
                out.push(value);
                self.turn = other;
            } else if self.sides[other].exhausted() {
                self.guard.release(released);
                return if out.is_empty() {
                    StepAction::Emit(None)
                } else {
                    StepAction::Emit(Some(pack_chunk(out)))
                };
            } else {
                self.turn = other;
            }
        }
    }
}

impl<B: Send + 'static> StepOperator for PullInterleave<B> {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => self.advance(),
            StepInput::Chunk(Some(chunk)) => {
                if let Err(e) = self.guard.extend_queue(
                    &mut self.sides[self.refilling].buf,
                    unpack_chunk::<B>(chunk),
                    &self.sizer,
                ) {
                    return StepAction::Fail(e);
                }
                self.advance()
            }
            StepInput::Chunk(None) => {
                self.sides[self.refilling].done = true;
                self.advance()
            }
            StepInput::Error(e) => StepAction::Fail(e),
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        self.sides[slot].pull.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        self.sides[slot].pull = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        for side in &mut self.sides {
            if let Some(op) = side.pull.take() {
                out.push(op);
            }
        }
    }
}

pub(super) struct PullIntersperse<B: Send + 'static> {
    pub(super) child: Option<Box<dyn StepOperator>>,
    pub(super) separator: Arc<B>,
    pub(super) buffer: Vec<B>,
    pub(super) first: bool,
    pub(super) done: bool,
}

impl<B: Clone + Send + Sync + 'static> StepOperator for PullIntersperse<B> {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => {
                if self.done {
                    StepAction::Emit(None)
                } else {
                    StepAction::PullChild(0)
                }
            }
            StepInput::Chunk(Some(chunk)) => {
                let items = unpack_chunk::<B>(chunk);
                self.buffer.clear();
                let capacity = if self.first {
                    items.len().saturating_mul(2).saturating_sub(1)
                } else {
                    items.len().saturating_mul(2)
                };
                self.buffer.reserve(capacity);
                for item in items {
                    if !self.first {
                        self.buffer.push((*self.separator).clone());
                    }
                    self.buffer.push(item);
                    self.first = false;
                }
                StepAction::Emit(Some(pack_chunk(std::mem::take(&mut self.buffer))))
            }
            StepInput::Chunk(None) => {
                self.done = true;
                StepAction::Emit(None)
            }
            StepInput::Error(e) => StepAction::Fail(e),
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.child.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.child = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.child.take() {
            out.push(c);
        }
    }
}

pub(super) struct PullThrottle<B: Send + 'static> {
    child: Option<Box<dyn StepOperator>>,
    duration: std::time::Duration,
    pending: VecDeque<Charged<B>>,
    last: Option<tokio::time::Instant>,
    sleeping: bool,
    guard: ChargeGuard,
    sizer: Sizer<B>,
}

impl<B: Send + 'static> PullThrottle<B> {
    pub(super) fn new(
        child: Box<dyn StepOperator>,
        duration: std::time::Duration,
        budget: Option<Arc<MemoryContext>>,
    ) -> Self {
        let sizer = budget
            .as_ref()
            .map(|ctx| ctx.sizer_for::<B>())
            .unwrap_or(Sizer::SizeOf);
        Self {
            child: Some(child),
            duration,
            pending: VecDeque::new(),
            last: None,
            sleeping: false,
            guard: ChargeGuard::new(budget),
            sizer,
        }
    }

    fn emit_or_sleep(&mut self) -> StepAction {
        if self.pending.is_empty() {
            return StepAction::PullChild(0);
        }
        if let Some(last) = self.last {
            let deadline = last + self.duration;
            self.sleeping = true;
            return StepAction::Await(Box::pin(async move {
                tokio::time::sleep_until(deadline).await;
                Ok(None)
            }));
        }
        self.last = Some(tokio::time::Instant::now());
        StepAction::Emit(
            self.guard
                .pop_front(&mut self.pending)
                .map(|item| pack_chunk(vec![item])),
        )
    }
}

impl<B: Send + 'static> StepOperator for PullThrottle<B> {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => self.emit_or_sleep(),
            StepInput::Chunk(opt) if self.sleeping => {
                let _ = opt;
                self.sleeping = false;
                self.last = Some(tokio::time::Instant::now());
                StepAction::Emit(
                    self.guard
                        .pop_front(&mut self.pending)
                        .map(|item| pack_chunk(vec![item])),
                )
            }
            StepInput::Chunk(Some(chunk)) => {
                if let Err(e) = self.guard.extend_queue(
                    &mut self.pending,
                    unpack_chunk::<B>(chunk),
                    &self.sizer,
                ) {
                    return StepAction::Fail(e);
                }
                self.emit_or_sleep()
            }
            StepInput::Chunk(None) => StepAction::Emit(None),
            StepInput::Error(e) => {
                self.sleeping = false;
                StepAction::Fail(e)
            }
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.child.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.child = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.child.take() {
            out.push(c);
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FlattenWait {
    Idle,
    Outer,
    Inner,
}

pub(super) struct PullFlatten<B: Send + 'static> {
    outer: Option<Box<dyn StepOperator>>,
    inner: Option<Box<dyn StepOperator>>,
    pending: VecDeque<Charged<Pipe<B>>>,
    waiting: FlattenWait,
    guard: ChargeGuard,
    sizer: Sizer<Pipe<B>>,
}

impl<B: Send + 'static> PullFlatten<B> {
    pub(super) fn new(outer: Box<dyn StepOperator>, budget: Option<Arc<MemoryContext>>) -> Self {
        let sizer = budget
            .as_ref()
            .map(|ctx| ctx.sizer_for::<Pipe<B>>())
            .unwrap_or(Sizer::SizeOf);
        Self {
            outer: Some(outer),
            inner: None,
            pending: VecDeque::new(),
            waiting: FlattenWait::Idle,
            guard: ChargeGuard::new(budget),
            sizer,
        }
    }

    fn pull_next_source(&mut self) -> StepAction {
        if let Some(inner) = self.inner.take() {
            self.waiting = FlattenWait::Inner;
            return StepAction::PushSub(inner);
        }
        if let Some(pipe) = self.guard.pop_front(&mut self.pending) {
            self.waiting = FlattenWait::Inner;
            return StepAction::PushSub(pipe.into_step_with_budget(self.guard.context_cloned()));
        }
        self.waiting = FlattenWait::Outer;
        StepAction::PullChild(0)
    }
}

impl<B: Send + 'static> StepOperator for PullFlatten<B> {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => self.pull_next_source(),
            StepInput::SubChunk(chunk, inner) => {
                self.inner = Some(inner);
                self.waiting = FlattenWait::Idle;
                StepAction::Emit(Some(chunk))
            }
            StepInput::Chunk(Some(chunk)) => {
                debug_assert!(self.waiting == FlattenWait::Outer);
                if let Err(e) = self.guard.extend_queue(
                    &mut self.pending,
                    unpack_chunk::<Pipe<B>>(chunk),
                    &self.sizer,
                ) {
                    self.waiting = FlattenWait::Idle;
                    return StepAction::Fail(e);
                }
                self.pull_next_source()
            }
            StepInput::Chunk(None) => match self.waiting {
                FlattenWait::Inner => self.pull_next_source(),
                FlattenWait::Outer | FlattenWait::Idle => {
                    self.waiting = FlattenWait::Idle;
                    StepAction::Emit(None)
                }
            },
            StepInput::Error(e) => {
                self.waiting = FlattenWait::Idle;
                StepAction::Fail(e)
            }
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.outer.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.outer = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(o) = self.outer.take() {
            out.push(o);
        }
        if let Some(i) = self.inner.take() {
            out.push(i);
        }
    }
}

pub(super) struct PullSlidingWindow<B: Send + 'static> {
    child: Option<Box<dyn StepOperator>>,
    size: usize,
    buffer: VecDeque<Charged<B>>,
    done: bool,
    guard: ChargeGuard,
    sizer: Sizer<B>,
}

impl<B: Clone + Send + 'static> PullSlidingWindow<B> {
    pub(super) fn new(
        child: Box<dyn StepOperator>,
        size: usize,
        budget: Option<Arc<MemoryContext>>,
    ) -> Self {
        let sizer = budget
            .as_ref()
            .map(|ctx| ctx.sizer_for::<B>())
            .unwrap_or(Sizer::SizeOf);
        Self {
            child: Some(child),
            size,
            buffer: VecDeque::with_capacity(size),
            done: false,
            guard: ChargeGuard::new(budget),
            sizer,
        }
    }

    fn advance(&mut self) -> StepAction {
        let mut windows = Vec::new();
        let mut released = 0usize;
        while self.buffer.len() >= self.size {
            let window: Vec<B> = self
                .buffer
                .iter()
                .take(self.size)
                .map(|c| c.value.clone())
                .collect();
            windows.push(window);
            if let Some(popped) = self.buffer.pop_front() {
                released = released.saturating_add(popped.bytes);
            }
        }
        self.guard.release(released);
        if !windows.is_empty() {
            return StepAction::Emit(Some(pack_chunk(windows)));
        }
        if self.done {
            self.buffer.clear();
            self.guard.release_all();
            StepAction::Emit(None)
        } else {
            StepAction::PullChild(0)
        }
    }
}

impl<B: Clone + Send + 'static> StepOperator for PullSlidingWindow<B> {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => self.advance(),
            StepInput::Chunk(Some(chunk)) => {
                if let Err(e) =
                    self.guard
                        .extend_queue(&mut self.buffer, unpack_chunk::<B>(chunk), &self.sizer)
                {
                    return StepAction::Fail(e);
                }
                self.advance()
            }
            StepInput::Chunk(None) => {
                self.done = true;
                self.advance()
            }
            StepInput::Error(e) => StepAction::Fail(e),
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.child.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.child = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.child.take() {
            out.push(c);
        }
    }
}

pub(super) struct PullRepeatWith<B> {
    pub(super) f: Box<dyn Fn() -> B + Send>,
    pub(super) chunk_size: usize,
}

impl<B: Send + 'static> StepOperator for PullRepeatWith<B> {
    fn step(&mut self, _input: StepInput) -> StepAction {
        let chunk: Vec<B> = (0..self.chunk_size).map(|_| (self.f)()).collect();
        StepAction::Emit(Some(pack_chunk(chunk)))
    }
}

pub(super) struct PullInterval {
    interval: Arc<tokio::sync::Mutex<tokio::time::Interval>>,
    chunk_size: usize,
}

impl PullInterval {
    pub(super) fn new(interval: tokio::time::Interval, chunk_size: usize) -> Self {
        Self {
            interval: Arc::new(tokio::sync::Mutex::new(interval)),
            chunk_size,
        }
    }
}

impl StepOperator for PullInterval {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => {
                let interval = Arc::clone(&self.interval);
                let chunk_size = self.chunk_size;
                StepAction::Await(Box::pin(async move {
                    let mut guard = interval.lock_owned().await;
                    let mut chunk = Vec::with_capacity(chunk_size);
                    for _ in 0..chunk_size {
                        chunk.push(guard.tick().await);
                    }
                    Ok(Some(pack_chunk(chunk)))
                }))
            }
            StepInput::Chunk(opt) => StepAction::Emit(opt),
            StepInput::Error(e) => StepAction::Fail(e),
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }
}

pub(super) struct PullTimeout {
    pub(super) child: Option<Box<dyn StepOperator>>,
    pub(super) duration: std::time::Duration,
}

impl StepOperator for PullTimeout {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => {
                if self.child.is_none() {
                    return StepAction::Emit(None);
                }
                StepAction::PullChildGuarded {
                    slot: 0,
                    guard: StepGuard::Timeout(tokio::time::Instant::now() + self.duration),
                }
            }
            StepInput::Chunk(opt) => StepAction::Emit(opt),
            StepInput::Error(e) => StepAction::Fail(e),
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.child.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.child = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.child.take() {
            out.push(c);
        }
    }
}

pub(super) struct PullChain {
    pub(super) first: Option<Box<dyn StepOperator>>,
    pub(super) second: Option<Box<dyn StepOperator>>,
}

impl StepOperator for PullChain {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => {
                if self.first.is_some() {
                    StepAction::PullChild(0)
                } else if self.second.is_some() {
                    StepAction::PullChild(1)
                } else {
                    StepAction::Emit(None)
                }
            }
            StepInput::Chunk(Some(chunk)) => StepAction::Emit(Some(chunk)),
            StepInput::Chunk(None) => {
                if let Some(first) = self.first.take() {
                    drop_operator(first);
                    if self.second.is_some() {
                        StepAction::PullChild(1)
                    } else {
                        StepAction::Emit(None)
                    }
                } else {
                    if let Some(second) = self.second.take() {
                        drop_operator(second);
                    }
                    StepAction::Emit(None)
                }
            }
            StepInput::Error(e) => StepAction::Fail(e),
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        match slot {
            0 => self.first.take(),
            1 => self.second.take(),
            _ => unreachable!("invalid chain slot"),
        }
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        match slot {
            0 => self.first = Some(child),
            1 => self.second = Some(child),
            _ => unreachable!("invalid chain slot"),
        }
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(f) = self.first.take() {
            out.push(f);
        }
        if let Some(s) = self.second.take() {
            out.push(s);
        }
    }
}

type BranchItem<B> = Result<B, crate::panic::SharedError>;

type BranchSenders<T> = Vec<Option<tokio::sync::mpsc::Sender<BranchItem<T>>>>;

type BranchReceiver<T> = tokio::sync::mpsc::Receiver<BranchItem<T>>;

type Branch<T> = (BranchReceiver<T>, Arc<SharedAbort>);

pub(super) type StartFanOut<T> = Box<
    dyn FnOnce(BranchSenders<T>, Option<Arc<MemoryContext>>) -> tokio::task::AbortHandle + Send,
>;

pub(super) struct LazyBranches<T> {
    receivers: std::sync::Mutex<Vec<Option<BranchReceiver<T>>>>,
    unstarted: std::sync::Mutex<Option<(StartFanOut<T>, BranchSenders<T>)>>,
    source: std::sync::OnceLock<Arc<SharedAbort>>,
}

impl<T: Send + 'static> LazyBranches<T> {
    pub(super) fn split(
        n: usize,
        buffer_size: usize,
        start: StartFanOut<T>,
    ) -> Vec<BranchClaim<T>> {
        let branches = Arc::new(Self::new(n, buffer_size, start));
        (0..n)
            .map(|idx| BranchClaim {
                branches: Arc::clone(&branches),
                idx,
            })
            .collect()
    }

    fn new(n: usize, buffer_size: usize, start: StartFanOut<T>) -> Self {
        let (senders, receivers) = (0..n)
            .map(|_| {
                let (tx, rx) = tokio::sync::mpsc::channel(buffer_size.max(1));
                (Some(tx), Some(rx))
            })
            .unzip();
        Self {
            receivers: std::sync::Mutex::new(receivers),
            unstarted: std::sync::Mutex::new(Some((start, senders))),
            source: std::sync::OnceLock::new(),
        }
    }

    fn claim(&self, idx: usize, budget: Option<Arc<MemoryContext>>) -> Branch<T> {
        let source = self.source.get_or_init(|| {
            let (start, senders) = self.unstarted.lock().unwrap().take().unwrap();
            SharedAbort::new(start(senders, budget))
        });
        let rx = self.receivers.lock().unwrap()[idx]
            .take()
            .expect("fan-out branch already consumed");
        (rx, Arc::clone(source))
    }

    fn release(&self, idx: usize) {
        if let Ok(mut receivers) = self.receivers.lock() {
            receivers[idx].take();
        }
    }
}

pub(super) struct BranchClaim<T: Send + 'static> {
    branches: Arc<LazyBranches<T>>,
    idx: usize,
}

impl<T: Send + 'static> BranchClaim<T> {
    pub(super) fn claim(&self, budget: Option<Arc<MemoryContext>>) -> Branch<T> {
        self.branches.claim(self.idx, budget)
    }
}

impl<T: Send + 'static> Drop for BranchClaim<T> {
    fn drop(&mut self) {
        self.branches.release(self.idx);
    }
}

async fn send_to_open<T: Clone>(
    senders: &mut [Option<tokio::sync::mpsc::Sender<T>>],
    item: &T,
) -> usize {
    let mut open = 0;
    for slot in senders.iter_mut() {
        if let Some(tx) = slot {
            if tx.send(item.clone()).await.is_ok() {
                open += 1;
            } else {
                *slot = None;
            }
        }
    }
    open
}

pub(super) fn start_broadcast<B: Clone + Send + Sync + 'static>(
    source_plan: Arc<PlanNode>,
) -> StartFanOut<Arc<ChargedChunk<B>>> {
    Box::new(move |mut senders, budget| {
        let mut root = PullDriver::<B>::from_plan_with_budget(&source_plan, budget);
        let effective_budget = root.budget().cloned();
        let sizer = effective_budget
            .as_ref()
            .map(|ctx| ctx.sizer_for::<B>())
            .unwrap_or(Sizer::SizeOf);
        let handle = tokio::spawn(async move {
            let run = crate::panic::catch_panic(async {
                while let Some(chunk) = root.next_chunk().await? {
                    let charged = Arc::new(ChargedChunk::charge(
                        chunk,
                        effective_budget.clone(),
                        &sizer,
                    )?);
                    if send_to_open(&mut senders, &Ok(charged)).await == 0 {
                        return Ok(());
                    }
                }
                Ok(())
            });
            if let Err(e) = run.await.and_then(|r| r) {
                let e = Err(crate::panic::SharedError::new(e));
                send_to_open(&mut senders, &e).await;
            }
        });
        handle.abort_handle()
    })
}

pub(super) fn start_partition<B: Send + 'static>(
    source_plan: Arc<PlanNode>,
    key: impl Fn(&B) -> u64 + Send + Sync + 'static,
) -> StartFanOut<ChargedChunk<B>> {
    Box::new(move |mut senders, budget| {
        let n = senders.len();
        let mut root = PullDriver::<B>::from_plan_with_budget(&source_plan, budget);
        let effective_budget = root.budget().cloned();
        let sizer = effective_budget
            .as_ref()
            .map(|ctx| ctx.sizer_for::<B>())
            .unwrap_or(Sizer::SizeOf);
        let handle = tokio::spawn(async move {
            let run = crate::panic::catch_panic(async {
                let mut buckets: Vec<Vec<B>> = (0..n).map(|_| Vec::new()).collect();
                while let Some(chunk) = root.next_chunk().await? {
                    for item in chunk {
                        let idx = key(&item) as usize % n;
                        buckets[idx].push(item);
                    }
                    for (slot, bucket) in senders.iter_mut().zip(buckets.iter_mut()) {
                        let batch = std::mem::take(bucket);
                        if let (Some(tx), false) = (slot.as_ref(), batch.is_empty()) {
                            let charged =
                                ChargedChunk::charge(batch, effective_budget.clone(), &sizer)?;
                            if tx.send(Ok(charged)).await.is_err() {
                                *slot = None;
                            }
                        }
                    }
                    if senders.iter().all(Option::is_none) {
                        return Ok(());
                    }
                }
                Ok(())
            });
            if let Err(e) = run.await.and_then(|r| r) {
                let e = crate::panic::SharedError::new(e);
                for tx in senders.iter().flatten() {
                    let _ = tx.send(Err(e.clone())).await;
                }
            }
        });
        handle.abort_handle()
    })
}

pub(super) struct PullGroupAdjacentBy<B: Send + 'static, K> {
    child: Option<Box<dyn StepOperator>>,
    key_fn: Box<dyn Fn(&B) -> K + Send + Sync>,
    current_key: Option<Charged<K>>,
    current_group: Vec<B>,
    current_group_bytes: usize,
    pending: VecDeque<Charged<B>>,
    done: bool,
    guard: ChargeGuard,
    item_sizer: Sizer<B>,
    key_sizer: Sizer<K>,
}

impl<B, K> PullGroupAdjacentBy<B, K>
where
    B: Send + 'static,
    K: PartialEq + Send + 'static,
{
    pub(super) fn new(
        child: Box<dyn StepOperator>,
        key_fn: Box<dyn Fn(&B) -> K + Send + Sync>,
        budget: Option<Arc<MemoryContext>>,
    ) -> Self {
        let item_sizer = budget
            .as_ref()
            .map(|ctx| ctx.sizer_for::<B>())
            .unwrap_or(Sizer::SizeOf);
        let key_sizer = budget
            .as_ref()
            .map(|ctx| ctx.sizer_for::<K>())
            .unwrap_or(Sizer::SizeOf);
        Self {
            child: Some(child),
            key_fn,
            current_key: None,
            current_group: Vec::new(),
            current_group_bytes: 0,
            pending: VecDeque::new(),
            done: false,
            guard: ChargeGuard::new(budget),
            item_sizer,
            key_sizer,
        }
    }

    fn clear_retained(&mut self) {
        self.pending.clear();
        self.current_group.clear();
        self.current_group_bytes = 0;
        self.current_key = None;
        self.guard.release_all();
    }

    fn advance(&mut self) -> StepAction {
        while let Some(charged_item) = self.pending.pop_front() {
            let (item, item_bytes) = charged_item.into_parts();
            let k = (self.key_fn)(&item);
            match &self.current_key {
                Some(ck) if ck.value == k => {
                    self.current_group.push(item);
                    self.current_group_bytes = self.current_group_bytes.saturating_add(item_bytes);
                }
                Some(_) => {
                    let group = std::mem::take(&mut self.current_group);
                    let group_bytes = std::mem::take(&mut self.current_group_bytes);
                    let (prev_key, prev_key_bytes) = self.current_key.take().unwrap().into_parts();
                    self.guard
                        .release(prev_key_bytes.saturating_add(group_bytes));
                    let charged_key = match self.guard.charge_item(k, &self.key_sizer) {
                        Ok(ck) => ck,
                        Err(e) => {
                            self.done = true;
                            self.clear_retained();
                            return StepAction::Fail(e);
                        }
                    };
                    self.current_key = Some(charged_key);
                    self.current_group.push(item);
                    self.current_group_bytes = item_bytes;
                    return StepAction::Emit(Some(pack_chunk(vec![(prev_key, group)])));
                }
                None => {
                    let charged_key = match self.guard.charge_item(k, &self.key_sizer) {
                        Ok(ck) => ck,
                        Err(e) => {
                            self.done = true;
                            self.clear_retained();
                            return StepAction::Fail(e);
                        }
                    };
                    self.current_key = Some(charged_key);
                    self.current_group.push(item);
                    self.current_group_bytes = item_bytes;
                }
            }
        }
        if self.done {
            if self.current_group.is_empty() {
                self.clear_retained();
                return StepAction::Emit(None);
            }
            let group = std::mem::take(&mut self.current_group);
            let group_bytes = std::mem::take(&mut self.current_group_bytes);
            let (key, key_bytes) = self.current_key.take().unwrap().into_parts();
            self.guard.release(key_bytes.saturating_add(group_bytes));
            return StepAction::Emit(Some(pack_chunk(vec![(key, group)])));
        }
        StepAction::PullChild(0)
    }
}

impl<B, K> StepOperator for PullGroupAdjacentBy<B, K>
where
    B: Send + 'static,
    K: PartialEq + Send + 'static,
{
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => self.advance(),
            StepInput::Chunk(Some(chunk)) => {
                if let Err(e) = self.guard.extend_queue(
                    &mut self.pending,
                    unpack_chunk::<B>(chunk),
                    &self.item_sizer,
                ) {
                    self.done = true;
                    self.clear_retained();
                    return StepAction::Fail(e);
                }
                self.advance()
            }
            StepInput::Chunk(None) => {
                self.done = true;
                self.advance()
            }
            StepInput::Error(e) => {
                self.done = true;
                self.clear_retained();
                StepAction::Fail(e)
            }
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.child.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.child = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.child.take() {
            out.push(c);
        }
    }
}

pub(super) struct PartitionReceiver<B: Send + 'static> {
    inner: Arc<tokio::sync::Mutex<BranchReceiver<ChargedChunk<B>>>>,
    _abort: Arc<SharedAbort>,
}

impl<B: Send + 'static> PartitionReceiver<B> {
    pub(super) fn new(inner: BranchReceiver<ChargedChunk<B>>, abort: Arc<SharedAbort>) -> Self {
        Self {
            inner: Arc::new(tokio::sync::Mutex::new(inner)),
            _abort: abort,
        }
    }
}

impl<B: Send + 'static> StepOperator for PartitionReceiver<B> {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => {
                let inner = Arc::clone(&self.inner);
                StepAction::Await(Box::pin(async move {
                    let mut rx = inner.lock_owned().await;
                    match rx.recv().await {
                        Some(Ok(chunk)) => Ok(Some(pack_chunk(chunk.into_inner()))),
                        Some(Err(e)) => Err(e.into_pipe_error()),
                        None => Ok(None),
                    }
                }))
            }
            StepInput::Chunk(opt) => StepAction::Emit(opt),
            StepInput::Error(e) => StepAction::Fail(e),
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }
}

pub(super) struct PullOnFinalize {
    pub(super) child: Option<Box<dyn StepOperator>>,
    pub(super) finalizer: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl Drop for PullOnFinalize {
    fn drop(&mut self) {
        if let Some(f) = self.finalizer.take() {
            f();
        }
    }
}

impl StepOperator for PullOnFinalize {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => StepAction::PullChild(0),
            StepInput::Chunk(Some(chunk)) => StepAction::Emit(Some(chunk)),
            StepInput::Chunk(None) => {
                if let Some(c) = self.child.take() {
                    drop_operator(c);
                }
                if let Some(f) = self.finalizer.take() {
                    f();
                }
                StepAction::Emit(None)
            }
            StepInput::Error(e) => {
                if let Some(c) = self.child.take() {
                    drop_operator(c);
                }
                if let Some(f) = self.finalizer.take() {
                    f();
                }
                StepAction::Fail(e)
            }
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.child.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.child = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.child.take() {
            out.push(c);
        }
    }
}

pub(super) struct GuardedStep {
    pub(super) inner: Option<Box<dyn StepOperator>>,
    pub(super) _guards: Vec<tokio::task::AbortHandle>,
}

impl Drop for GuardedStep {
    fn drop(&mut self) {
        for handle in &self._guards {
            handle.abort();
        }
    }
}

impl StepOperator for GuardedStep {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => StepAction::PullChild(0),
            StepInput::Chunk(opt) => StepAction::Emit(opt),
            StepInput::Error(e) => StepAction::Fail(e),
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.inner.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.inner = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.inner.take() {
            out.push(c);
        }
    }
}

pub(super) struct SharedAbort {
    handle: tokio::task::AbortHandle,
}

impl Drop for SharedAbort {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

impl SharedAbort {
    pub(super) fn new(handle: tokio::task::AbortHandle) -> Arc<Self> {
        Arc::new(Self { handle })
    }
}

pub(super) struct BroadcastReceiver<B> {
    rx: Arc<tokio::sync::Mutex<BranchReceiver<Arc<ChargedChunk<B>>>>>,
    _abort: Arc<SharedAbort>,
}

impl<B: Send + 'static> BroadcastReceiver<B> {
    pub(super) fn new(rx: BranchReceiver<Arc<ChargedChunk<B>>>, abort: Arc<SharedAbort>) -> Self {
        Self {
            rx: Arc::new(tokio::sync::Mutex::new(rx)),
            _abort: abort,
        }
    }
}

impl<B: Clone + Send + Sync + 'static> StepOperator for BroadcastReceiver<B> {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => {
                let rx = Arc::clone(&self.rx);
                StepAction::Await(Box::pin(async move {
                    let mut guard = rx.lock_owned().await;
                    match guard.recv().await {
                        Some(Ok(arc)) => {
                            let vec = match Arc::try_unwrap(arc) {
                                Ok(charged) => charged.into_inner(),
                                Err(arc) => arc.as_slice().to_vec(),
                            };
                            Ok(Some(pack_chunk(vec)))
                        }
                        Some(Err(e)) => Err(e.into_pipe_error()),
                        None => Ok(None),
                    }
                }))
            }
            StepInput::Chunk(opt) => StepAction::Emit(opt),
            StepInput::Error(e) => StepAction::Fail(e),
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }
}

pub(super) struct PullTakeWhile<B, F> {
    pub(super) child: Option<Box<dyn StepOperator>>,
    pub(super) f: F,
    pub(super) done: bool,
    pub(super) _marker: PhantomData<fn(&B)>,
}

impl<B: Send + 'static, F: Fn(&B) -> bool + Send + 'static> StepOperator for PullTakeWhile<B, F> {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => {
                if self.done {
                    StepAction::Emit(None)
                } else {
                    StepAction::PullChild(0)
                }
            }
            StepInput::Chunk(Some(chunk)) => {
                let mut taken = Vec::new();
                for item in unpack_chunk::<B>(chunk) {
                    if (self.f)(&item) {
                        taken.push(item);
                    } else {
                        self.done = true;
                        break;
                    }
                }
                if taken.is_empty() {
                    StepAction::Emit(None)
                } else {
                    StepAction::Emit(Some(pack_chunk(taken)))
                }
            }
            StepInput::Chunk(None) => StepAction::Emit(None),
            StepInput::Error(e) => StepAction::Fail(e),
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.child.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.child = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.child.take() {
            out.push(c);
        }
    }
}

pub(super) struct PullSkipWhile<B, F> {
    pub(super) child: Option<Box<dyn StepOperator>>,
    pub(super) f: F,
    pub(super) skipping: bool,
    pub(super) _marker: PhantomData<fn(&B)>,
}

impl<B: Send + 'static, F: Fn(&B) -> bool + Send + 'static> StepOperator for PullSkipWhile<B, F> {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => StepAction::PullChild(0),
            StepInput::Chunk(Some(chunk)) => {
                if !self.skipping {
                    return StepAction::Emit(Some(chunk));
                }
                let mut rest = Vec::new();
                for item in unpack_chunk::<B>(chunk) {
                    if self.skipping {
                        if !(self.f)(&item) {
                            self.skipping = false;
                            rest.push(item);
                        }
                    } else {
                        rest.push(item);
                    }
                }
                if rest.is_empty() {
                    StepAction::PullChild(0)
                } else {
                    StepAction::Emit(Some(pack_chunk(rest)))
                }
            }
            StepInput::Chunk(None) => StepAction::Emit(None),
            StepInput::Error(e) => StepAction::Fail(e),
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.child.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.child = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.child.take() {
            out.push(c);
        }
    }
}

pub(super) struct PullTryTakeWhile<B, F> {
    pub(super) child: Option<Box<dyn StepOperator>>,
    pub(super) f: F,
    pub(super) done: bool,
    pub(super) _marker: PhantomData<fn(&B)>,
}

impl<B: Send + 'static, F: Fn(&B) -> Result<bool, PipeError> + Send + 'static> StepOperator
    for PullTryTakeWhile<B, F>
{
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => {
                if self.done {
                    StepAction::Emit(None)
                } else {
                    StepAction::PullChild(0)
                }
            }
            StepInput::Chunk(Some(chunk)) => {
                let mut taken = Vec::new();
                for item in unpack_chunk::<B>(chunk) {
                    match (self.f)(&item) {
                        Ok(true) => taken.push(item),
                        Ok(false) => {
                            self.done = true;
                            break;
                        }
                        Err(e) => {
                            self.done = true;
                            return StepAction::Fail(e);
                        }
                    }
                }
                if taken.is_empty() {
                    StepAction::Emit(None)
                } else {
                    StepAction::Emit(Some(pack_chunk(taken)))
                }
            }
            StepInput::Chunk(None) => StepAction::Emit(None),
            StepInput::Error(e) => StepAction::Fail(e),
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.child.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.child = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.child.take() {
            out.push(c);
        }
    }
}

pub(super) struct PullTrySkipWhile<B, F> {
    pub(super) child: Option<Box<dyn StepOperator>>,
    pub(super) f: F,
    pub(super) skipping: bool,
    pub(super) _marker: PhantomData<fn(&B)>,
}

impl<B: Send + 'static, F: Fn(&B) -> Result<bool, PipeError> + Send + 'static> StepOperator
    for PullTrySkipWhile<B, F>
{
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => StepAction::PullChild(0),
            StepInput::Chunk(Some(chunk)) => {
                if !self.skipping {
                    return StepAction::Emit(Some(chunk));
                }
                let mut rest = Vec::new();
                for item in unpack_chunk::<B>(chunk) {
                    if self.skipping {
                        match (self.f)(&item) {
                            Ok(true) => {}
                            Ok(false) => {
                                self.skipping = false;
                                rest.push(item);
                            }
                            Err(e) => return StepAction::Fail(e),
                        }
                    } else {
                        rest.push(item);
                    }
                }
                if rest.is_empty() {
                    StepAction::PullChild(0)
                } else {
                    StepAction::Emit(Some(pack_chunk(rest)))
                }
            }
            StepInput::Chunk(None) => StepAction::Emit(None),
            StepInput::Error(e) => StepAction::Fail(e),
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.child.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.child = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.child.take() {
            out.push(c);
        }
    }
}

pub(super) struct PullChunks<B> {
    child: Option<Box<dyn StepOperator>>,
    size: usize,
    pending: VecDeque<Charged<B>>,
    done: bool,
    guard: ChargeGuard,
    sizer: Sizer<B>,
}

impl<B: Send + 'static> PullChunks<B> {
    pub(super) fn new(
        child: Box<dyn StepOperator>,
        size: usize,
        budget: Option<Arc<MemoryContext>>,
    ) -> Self {
        let sizer = budget
            .as_ref()
            .map(|ctx| ctx.sizer_for::<B>())
            .unwrap_or(Sizer::SizeOf);
        Self {
            child: Some(child),
            size,
            pending: VecDeque::new(),
            done: false,
            guard: ChargeGuard::new(budget),
            sizer,
        }
    }

    fn advance(&mut self) -> StepAction {
        if !self.done && self.pending.len() < self.size {
            return StepAction::PullChild(0);
        }
        if self.pending.is_empty() {
            return StepAction::Emit(None);
        }
        let mut batches: Vec<Vec<B>> = Vec::with_capacity(self.pending.len() / self.size + 1);
        while self.pending.len() >= self.size {
            batches.push(self.guard.drain_front(&mut self.pending, self.size));
        }
        if self.done && !self.pending.is_empty() {
            let remaining = self.pending.len();
            batches.push(self.guard.drain_front(&mut self.pending, remaining));
        }
        StepAction::Emit(Some(pack_chunk(batches)))
    }
}

impl<B: Send + 'static> StepOperator for PullChunks<B> {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => self.advance(),
            StepInput::Chunk(Some(chunk)) => {
                if let Err(e) = self.guard.extend_queue(
                    &mut self.pending,
                    unpack_chunk::<B>(chunk),
                    &self.sizer,
                ) {
                    return StepAction::Fail(e);
                }
                self.advance()
            }
            StepInput::Chunk(None) => {
                self.done = true;
                self.advance()
            }
            StepInput::Error(e) => StepAction::Fail(e),
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.child.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.child = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.child.take() {
            out.push(c);
        }
    }
}

pub(super) struct PullEvalMap<A, B, F> {
    pub(super) child: Option<Box<dyn StepOperator>>,
    pub(super) f: Arc<F>,
    pub(super) awaiting: bool,
    pub(super) _marker: PhantomData<fn(A) -> B>,
}

impl<A: Send + 'static, B: Send + 'static, Fut, F> StepOperator for PullEvalMap<A, B, F>
where
    Fut: Future<Output = Result<B, PipeError>> + Send + 'static,
    F: Fn(A) -> Fut + Send + Sync + 'static,
{
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => StepAction::PullChild(0),
            StepInput::Chunk(Some(chunk)) if !self.awaiting => {
                let items = unpack_chunk::<A>(chunk);
                let f = Arc::clone(&self.f);
                self.awaiting = true;
                StepAction::Await(Box::pin(async move {
                    let mut result = Vec::with_capacity(items.len());
                    for item in items {
                        result.push(f(item).await?);
                    }
                    Ok(Some(pack_chunk(result)))
                }))
            }
            StepInput::Chunk(opt) => {
                self.awaiting = false;
                StepAction::Emit(opt)
            }
            StepInput::Error(e) => {
                self.awaiting = false;
                StepAction::Fail(e)
            }
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.child.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.child = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.child.take() {
            out.push(c);
        }
    }
}

pub(super) struct PullEvalFilter<B, F> {
    pub(super) child: Option<Box<dyn StepOperator>>,
    pub(super) f: Arc<F>,
    pub(super) awaiting: bool,
    pub(super) _marker: PhantomData<fn(&B)>,
}

impl<B: Send + 'static, Fut, F> StepOperator for PullEvalFilter<B, F>
where
    Fut: Future<Output = Result<bool, PipeError>> + Send + 'static,
    F: Fn(&B) -> Fut + Send + Sync + 'static,
{
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => StepAction::PullChild(0),
            StepInput::Chunk(Some(chunk)) if !self.awaiting => {
                let items = unpack_chunk::<B>(chunk);
                let f = Arc::clone(&self.f);
                self.awaiting = true;
                StepAction::Await(Box::pin(async move {
                    let mut filtered = Vec::new();
                    for item in items {
                        if f(&item).await? {
                            filtered.push(item);
                        }
                    }
                    if filtered.is_empty() {
                        Ok(None)
                    } else {
                        Ok(Some(pack_chunk(filtered)))
                    }
                }))
            }
            StepInput::Chunk(Some(chunk)) => {
                self.awaiting = false;
                StepAction::Emit(Some(chunk))
            }
            StepInput::Chunk(None) if self.awaiting => {
                self.awaiting = false;
                StepAction::PullChild(0)
            }
            StepInput::Chunk(None) => StepAction::Emit(None),
            StepInput::Error(e) => {
                self.awaiting = false;
                StepAction::Fail(e)
            }
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.child.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.child = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.child.take() {
            out.push(c);
        }
    }
}

pub(super) struct PullEvalTap<B, F> {
    pub(super) child: Option<Box<dyn StepOperator>>,
    pub(super) f: Arc<F>,
    pub(super) awaiting: bool,
    pub(super) _marker: PhantomData<fn(&B)>,
}

impl<B: Send + Sync + 'static, Fut, F> StepOperator for PullEvalTap<B, F>
where
    Fut: Future<Output = Result<(), PipeError>> + Send + 'static,
    F: Fn(&B) -> Fut + Send + Sync + 'static,
{
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => StepAction::PullChild(0),
            StepInput::Chunk(Some(chunk)) if !self.awaiting => {
                let items = unpack_chunk::<B>(chunk);
                let f = Arc::clone(&self.f);
                self.awaiting = true;
                StepAction::Await(Box::pin(async move {
                    for item in &items {
                        f(item).await?;
                    }
                    Ok(Some(pack_chunk(items)))
                }))
            }
            StepInput::Chunk(opt) => {
                self.awaiting = false;
                StepAction::Emit(opt)
            }
            StepInput::Error(e) => {
                self.awaiting = false;
                StepAction::Fail(e)
            }
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.child.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.child = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.child.take() {
            out.push(c);
        }
    }
}

pub(super) struct PullEvalFilterMap<A, B, F> {
    pub(super) child: Option<Box<dyn StepOperator>>,
    pub(super) f: Arc<F>,
    pub(super) awaiting: bool,
    pub(super) _marker: PhantomData<fn(A) -> B>,
}

impl<A: Send + 'static, B: Send + 'static, Fut, F> StepOperator for PullEvalFilterMap<A, B, F>
where
    Fut: Future<Output = Result<Option<B>, PipeError>> + Send + 'static,
    F: Fn(A) -> Fut + Send + Sync + 'static,
{
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => StepAction::PullChild(0),
            StepInput::Chunk(Some(chunk)) if !self.awaiting => {
                let items = unpack_chunk::<A>(chunk);
                let f = Arc::clone(&self.f);
                self.awaiting = true;
                StepAction::Await(Box::pin(async move {
                    let mut out = Vec::new();
                    for item in items {
                        if let Some(mapped) = f(item).await? {
                            out.push(mapped);
                        }
                    }
                    if out.is_empty() {
                        Ok(None)
                    } else {
                        Ok(Some(pack_chunk(out)))
                    }
                }))
            }
            StepInput::Chunk(Some(chunk)) => {
                self.awaiting = false;
                StepAction::Emit(Some(chunk))
            }
            StepInput::Chunk(None) if self.awaiting => {
                self.awaiting = false;
                StepAction::PullChild(0)
            }
            StepInput::Chunk(None) => StepAction::Emit(None),
            StepInput::Error(e) => {
                self.awaiting = false;
                StepAction::Fail(e)
            }
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.child.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.child = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.child.take() {
            out.push(c);
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum EvalFlatMapWait {
    Idle,
    Child,
    Awaiting,
    Sub,
}

pub(super) struct PullEvalFlatMap<A: Send + 'static, B: Send + 'static, F> {
    child: Option<Box<dyn StepOperator>>,
    f: Arc<F>,
    current_sub: Option<Box<dyn StepOperator>>,
    pending: VecDeque<Charged<A>>,
    waiting: EvalFlatMapWait,
    guard: ChargeGuard,
    sizer: Sizer<A>,
    _marker: PhantomData<fn() -> B>,
}

impl<A: Send + 'static, B: Send + 'static, F> PullEvalFlatMap<A, B, F> {
    pub(super) fn new(
        child: Box<dyn StepOperator>,
        f: Arc<F>,
        budget: Option<Arc<MemoryContext>>,
    ) -> Self {
        let sizer = budget
            .as_ref()
            .map(|ctx| ctx.sizer_for::<A>())
            .unwrap_or(Sizer::SizeOf);
        Self {
            child: Some(child),
            f,
            current_sub: None,
            pending: VecDeque::new(),
            waiting: EvalFlatMapWait::Idle,
            guard: ChargeGuard::new(budget),
            sizer,
            _marker: PhantomData,
        }
    }
}

impl<A: Send + 'static, B: Send + 'static, Fut, F> PullEvalFlatMap<A, B, F>
where
    Fut: Future<Output = Result<Pipe<B>, PipeError>> + Send + 'static,
    F: Fn(A) -> Fut + Send + Sync + 'static,
{
    fn pull_next_source(&mut self) -> StepAction {
        if let Some(sub) = self.current_sub.take() {
            self.waiting = EvalFlatMapWait::Sub;
            return StepAction::PushSub(sub);
        }
        if let Some(item) = self.guard.pop_front(&mut self.pending) {
            self.waiting = EvalFlatMapWait::Awaiting;
            let f = Arc::clone(&self.f);
            return StepAction::Await(Box::pin(async move {
                let pipe = f(item).await?;
                Ok(Some(Box::new(pipe) as AnyChunk))
            }));
        }
        self.waiting = EvalFlatMapWait::Child;
        StepAction::PullChild(0)
    }
}

impl<A: Send + 'static, B: Send + 'static, Fut, F> StepOperator for PullEvalFlatMap<A, B, F>
where
    Fut: Future<Output = Result<Pipe<B>, PipeError>> + Send + 'static,
    F: Fn(A) -> Fut + Send + Sync + 'static,
{
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => self.pull_next_source(),
            StepInput::SubChunk(chunk, sub) => {
                self.current_sub = Some(sub);
                self.waiting = EvalFlatMapWait::Idle;
                StepAction::Emit(Some(chunk))
            }
            StepInput::Chunk(Some(chunk)) => match self.waiting {
                EvalFlatMapWait::Child => {
                    if let Err(e) = self.guard.extend_queue(
                        &mut self.pending,
                        unpack_chunk::<A>(chunk),
                        &self.sizer,
                    ) {
                        self.waiting = EvalFlatMapWait::Idle;
                        return StepAction::Fail(e);
                    }
                    self.pull_next_source()
                }
                EvalFlatMapWait::Awaiting => {
                    let pipe = *chunk
                        .downcast::<Pipe<B>>()
                        .expect("eval_flat_map inner pipe type mismatch");
                    self.waiting = EvalFlatMapWait::Sub;
                    StepAction::PushSub(pipe.into_step_with_budget(self.guard.context_cloned()))
                }
                EvalFlatMapWait::Sub | EvalFlatMapWait::Idle => unreachable!(),
            },
            StepInput::Chunk(None) => match self.waiting {
                EvalFlatMapWait::Sub => self.pull_next_source(),
                EvalFlatMapWait::Child | EvalFlatMapWait::Idle => {
                    self.waiting = EvalFlatMapWait::Idle;
                    StepAction::Emit(None)
                }
                EvalFlatMapWait::Awaiting => unreachable!(),
            },
            StepInput::Error(e) => {
                self.waiting = EvalFlatMapWait::Idle;
                StepAction::Fail(e)
            }
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.child.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.child = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.child.take() {
            out.push(c);
        }
        if let Some(s) = self.current_sub.take() {
            out.push(s);
        }
    }
}

pub(super) struct PullEvalTakeWhile<B, F> {
    pub(super) child: Option<Box<dyn StepOperator>>,
    pub(super) f: Arc<F>,
    pub(super) done: bool,
    pub(super) awaiting: bool,
    pub(super) _marker: PhantomData<fn(&B)>,
}

impl<B: Send + 'static, Fut, F> StepOperator for PullEvalTakeWhile<B, F>
where
    Fut: Future<Output = Result<bool, PipeError>> + Send + 'static,
    F: Fn(&B) -> Fut + Send + Sync + 'static,
{
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => {
                if self.done {
                    StepAction::Emit(None)
                } else {
                    StepAction::PullChild(0)
                }
            }
            StepInput::Chunk(Some(chunk)) if !self.awaiting => {
                let items = unpack_chunk::<B>(chunk);
                let f = Arc::clone(&self.f);
                self.awaiting = true;
                StepAction::Await(Box::pin(async move {
                    let mut taken = Vec::new();
                    let mut stopped = false;
                    for item in items {
                        if f(&item).await? {
                            taken.push(item);
                        } else {
                            stopped = true;
                            break;
                        }
                    }
                    Ok(Some(Box::new((taken, stopped)) as AnyChunk))
                }))
            }
            StepInput::Chunk(Some(chunk)) => {
                self.awaiting = false;
                let (taken, stopped) = *chunk
                    .downcast::<(Vec<B>, bool)>()
                    .expect("eval_take_while result type mismatch");
                if stopped {
                    self.done = true;
                }
                if taken.is_empty() {
                    StepAction::Emit(None)
                } else {
                    StepAction::Emit(Some(pack_chunk(taken)))
                }
            }
            StepInput::Chunk(None) => {
                self.awaiting = false;
                StepAction::Emit(None)
            }
            StepInput::Error(e) => {
                self.awaiting = false;
                self.done = true;
                StepAction::Fail(e)
            }
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.child.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.child = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.child.take() {
            out.push(c);
        }
    }
}

pub(super) struct PullEvalSkipWhile<B, F> {
    pub(super) child: Option<Box<dyn StepOperator>>,
    pub(super) f: Arc<F>,
    pub(super) skipping: bool,
    pub(super) awaiting: bool,
    pub(super) _marker: PhantomData<fn(&B)>,
}

impl<B: Send + 'static, Fut, F> StepOperator for PullEvalSkipWhile<B, F>
where
    Fut: Future<Output = Result<bool, PipeError>> + Send + 'static,
    F: Fn(&B) -> Fut + Send + Sync + 'static,
{
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => StepAction::PullChild(0),
            StepInput::Chunk(Some(chunk)) if !self.awaiting => {
                if !self.skipping {
                    return StepAction::Emit(Some(chunk));
                }
                let items = unpack_chunk::<B>(chunk);
                let f = Arc::clone(&self.f);
                self.awaiting = true;
                StepAction::Await(Box::pin(async move {
                    let mut rest = Vec::new();
                    let mut skipping = true;
                    for item in items {
                        if skipping {
                            if !f(&item).await? {
                                skipping = false;
                                rest.push(item);
                            }
                        } else {
                            rest.push(item);
                        }
                    }
                    Ok(Some(Box::new((rest, skipping)) as AnyChunk))
                }))
            }
            StepInput::Chunk(Some(chunk)) => {
                self.awaiting = false;
                let (rest, still_skipping) = *chunk
                    .downcast::<(Vec<B>, bool)>()
                    .expect("eval_skip_while result type mismatch");
                self.skipping = still_skipping;
                if rest.is_empty() {
                    StepAction::PullChild(0)
                } else {
                    StepAction::Emit(Some(pack_chunk(rest)))
                }
            }
            StepInput::Chunk(None) => {
                self.awaiting = false;
                StepAction::Emit(None)
            }
            StepInput::Error(e) => {
                self.awaiting = false;
                StepAction::Fail(e)
            }
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.child.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.child = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.child.take() {
            out.push(c);
        }
    }
}

pub(super) struct PullEvalScan<A, B, S, F> {
    pub(super) child: Option<Box<dyn StepOperator>>,
    pub(super) state: Option<S>,
    pub(super) f: Arc<F>,
    pub(super) awaiting: bool,
    pub(super) _marker: PhantomData<fn(A) -> B>,
}

impl<A: Send + 'static, B: Send + 'static, S: Send + 'static, Fut, F> StepOperator
    for PullEvalScan<A, B, S, F>
where
    Fut: Future<Output = Result<(S, B), PipeError>> + Send + 'static,
    F: Fn(S, A) -> Fut + Send + Sync + 'static,
{
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => StepAction::PullChild(0),
            StepInput::Chunk(Some(chunk)) if !self.awaiting => {
                let Some(mut state) = self.state.take() else {
                    return StepAction::Emit(None);
                };
                let items = unpack_chunk::<A>(chunk);
                let f = Arc::clone(&self.f);
                self.awaiting = true;
                StepAction::Await(Box::pin(async move {
                    let mut out = Vec::with_capacity(items.len());
                    for item in items {
                        let (next_state, value) = f(state, item).await?;
                        state = next_state;
                        out.push(value);
                    }
                    Ok(Some(Box::new((state, out)) as AnyChunk))
                }))
            }
            StepInput::Chunk(Some(chunk)) => {
                self.awaiting = false;
                let (next_state, out) = *chunk
                    .downcast::<(S, Vec<B>)>()
                    .expect("eval_scan result type mismatch");
                self.state = Some(next_state);
                StepAction::Emit(Some(pack_chunk(out)))
            }
            StepInput::Chunk(None) => {
                self.awaiting = false;
                StepAction::Emit(None)
            }
            StepInput::Error(e) => {
                self.awaiting = false;
                StepAction::Fail(e)
            }
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.child.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.child = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.child.take() {
            out.push(c);
        }
    }
}

pub(super) struct PullHandleError<B: Send + 'static> {
    pub(super) child: Option<Box<dyn StepOperator>>,
    pub(super) handler: Box<dyn Fn(PipeError) -> Pipe<B> + Send>,
    pub(super) fallback: Option<Box<dyn StepOperator>>,
    pub(super) in_fallback: bool,
    pub(super) budget: Option<Arc<MemoryContext>>,
}

impl<B: Send + 'static> StepOperator for PullHandleError<B> {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => {
                if self.in_fallback {
                    match self.fallback.take() {
                        Some(fb) => StepAction::PushSub(fb),
                        None => StepAction::Emit(None),
                    }
                } else {
                    StepAction::PullChild(0)
                }
            }
            StepInput::SubChunk(chunk, fb) => {
                self.fallback = Some(fb);
                StepAction::Emit(Some(chunk))
            }
            StepInput::Chunk(opt) => StepAction::Emit(opt),
            StepInput::Error(e) => {
                if self.in_fallback {
                    StepAction::Fail(e)
                } else {
                    self.in_fallback = true;
                    if let Some(c) = self.child.take() {
                        drop_operator(c);
                    }
                    let fb = (self.handler)(e).into_step_with_budget(self.budget.clone());
                    StepAction::PushSub(fb)
                }
            }
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.child.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.child = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.child.take() {
            out.push(c);
        }
        if let Some(fb) = self.fallback.take() {
            out.push(fb);
        }
    }
}

pub(super) struct PullRetry<B: Send + 'static> {
    pub(super) factory: Box<dyn Fn() -> Pipe<B> + Send>,
    pub(super) current: Option<Box<dyn StepOperator>>,
    pub(super) remaining: usize,
    pub(super) done: bool,
    pub(super) budget: Option<Arc<MemoryContext>>,
}

impl<B: Send + 'static> StepOperator for PullRetry<B> {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => {
                if self.done {
                    return StepAction::Emit(None);
                }
                if let Some(cur) = self.current.take() {
                    return StepAction::PushSub(cur);
                }
                if self.remaining == 0 {
                    self.done = true;
                    return StepAction::Fail(PipeError::RetryExhausted);
                }
                self.remaining -= 1;
                StepAction::PushSub((self.factory)().into_step_with_budget(self.budget.clone()))
            }
            StepInput::SubChunk(chunk, cur) => {
                self.current = Some(cur);
                StepAction::Emit(Some(chunk))
            }
            StepInput::Chunk(None) => {
                self.done = true;
                StepAction::Emit(None)
            }
            StepInput::Error(e) => {
                if self.remaining > 0 {
                    self.remaining -= 1;
                    StepAction::PushSub((self.factory)().into_step_with_budget(self.budget.clone()))
                } else {
                    self.done = true;
                    StepAction::Fail(e)
                }
            }
            StepInput::Chunk(Some(_)) => unreachable!(),
        }
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.current.take() {
            out.push(c);
        }
    }
}

pub(super) struct PullConcurrently {
    pub(super) inner: Option<Box<dyn StepOperator>>,
    pub(super) bg_error: tokio::sync::watch::Receiver<Option<crate::panic::SharedError>>,
    pub(super) abort: Option<tokio::task::AbortHandle>,
}

impl Drop for PullConcurrently {
    fn drop(&mut self) {
        if let Some(handle) = self.abort.take() {
            handle.abort();
        }
    }
}

impl StepOperator for PullConcurrently {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => {
                if self.inner.is_none() {
                    return StepAction::Emit(None);
                }
                StepAction::PullChildGuarded {
                    slot: 0,
                    guard: StepGuard::BgError(self.bg_error.clone()),
                }
            }
            StepInput::Chunk(opt) => StepAction::Emit(opt),
            StepInput::Error(e) => StepAction::Fail(e),
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.inner.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.inner = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.inner.take() {
            out.push(c);
        }
    }
}

pub(super) struct PullAttempt<B: Send + 'static> {
    child: Option<Box<dyn StepOperator>>,
    done: bool,
    _marker: PhantomData<fn() -> B>,
}

impl<B: Send + 'static> PullAttempt<B> {
    pub(super) fn new(child: Box<dyn StepOperator>) -> Self {
        Self {
            child: Some(child),
            done: false,
            _marker: PhantomData,
        }
    }
}

impl<B: Send + 'static> StepOperator for PullAttempt<B> {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => {
                if self.done {
                    StepAction::Emit(None)
                } else {
                    StepAction::PullChild(0)
                }
            }
            StepInput::Chunk(Some(chunk)) => {
                let wrapped: Vec<Result<B, PipeError>> =
                    unpack_chunk::<B>(chunk).into_iter().map(Ok).collect();
                StepAction::Emit(Some(pack_chunk(wrapped)))
            }
            StepInput::Chunk(None) => StepAction::Emit(None),
            StepInput::Error(e) => {
                self.done = true;
                StepAction::Emit(Some(pack_chunk(vec![Err::<B, PipeError>(e)])))
            }
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.child.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.child = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.child.take() {
            out.push(c);
        }
    }
}

pub(super) struct PullNoneTerminate<B: Send + 'static> {
    pub(super) child: Option<Box<dyn StepOperator>>,
    pub(super) done: bool,
    pub(super) _marker: PhantomData<fn() -> B>,
}

impl<B: Send + 'static> StepOperator for PullNoneTerminate<B> {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => {
                if self.done {
                    StepAction::Emit(None)
                } else {
                    StepAction::PullChild(0)
                }
            }
            StepInput::Chunk(Some(chunk)) => {
                let wrapped: Vec<Option<B>> =
                    unpack_chunk::<B>(chunk).into_iter().map(Some).collect();
                StepAction::Emit(Some(pack_chunk(wrapped)))
            }
            StepInput::Chunk(None) => {
                self.done = true;
                StepAction::Emit(Some(pack_chunk(vec![None::<B>])))
            }
            StepInput::Error(e) => StepAction::Fail(e),
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.child.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.child = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.child.take() {
            out.push(c);
        }
    }
}

pub(super) struct PullUnNoneTerminate<B: Send + 'static> {
    child: Option<Box<dyn StepOperator>>,
    terminated: bool,
    _marker: PhantomData<fn() -> B>,
}

impl<B: Send + 'static> PullUnNoneTerminate<B> {
    pub(super) fn new(child: Box<dyn StepOperator>) -> Self {
        Self {
            child: Some(child),
            terminated: false,
            _marker: PhantomData,
        }
    }
}

impl<B: Send + 'static> StepOperator for PullUnNoneTerminate<B> {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => {
                if self.terminated {
                    StepAction::Emit(None)
                } else {
                    StepAction::PullChild(0)
                }
            }
            StepInput::Chunk(Some(chunk)) => {
                let raw = unpack_chunk::<Option<B>>(chunk);
                let mut items = Vec::with_capacity(raw.len());
                for item in raw {
                    match item {
                        Some(item) => items.push(item),
                        None => {
                            self.terminated = true;
                            break;
                        }
                    }
                }
                if !items.is_empty() {
                    StepAction::Emit(Some(pack_chunk(items)))
                } else if self.terminated {
                    StepAction::Emit(None)
                } else {
                    StepAction::PullChild(0)
                }
            }
            StepInput::Chunk(None) => StepAction::Emit(None),
            StepInput::Error(e) => StepAction::Fail(e),
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.child.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.child = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.child.take() {
            out.push(c);
        }
    }
}

pub(super) struct Keyed<K, B> {
    pub(super) key: K,
    pub(super) item: B,
}

impl<K: PartialEq, B> PartialEq for Keyed<K, B> {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
    }
}

impl<K: Eq, B> Eq for Keyed<K, B> {}

impl<K: PartialOrd, B> PartialOrd for Keyed<K, B> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        self.key.partial_cmp(&other.key)
    }
}

impl<K: Ord, B> Ord for Keyed<K, B> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.key.cmp(&other.key)
    }
}

pub(super) struct PullTopN<B: Send + 'static, K: Ord + Send + 'static> {
    child: Option<Box<dyn StepOperator>>,
    k: usize,
    key_fn: Arc<dyn Fn(&B) -> K + Send + Sync>,
    heap: BinaryHeap<Reverse<Keyed<K, Charged<B>>>>,
    done: bool,
    guard: ChargeGuard,
    sizer: Sizer<B>,
}

impl<B: Send + 'static, K: Ord + Send + 'static> PullTopN<B, K> {
    pub(super) fn new(
        child: Box<dyn StepOperator>,
        k: usize,
        key_fn: Arc<dyn Fn(&B) -> K + Send + Sync>,
        budget: Option<Arc<MemoryContext>>,
    ) -> Self {
        let sizer = budget
            .as_ref()
            .map(|ctx| ctx.sizer_for::<B>())
            .unwrap_or(Sizer::SizeOf);
        Self {
            child: Some(child),
            k,
            key_fn,
            heap: BinaryHeap::new(),
            done: false,
            guard: ChargeGuard::new(budget),
            sizer,
        }
    }
}

impl<B: Send + 'static, K: Ord + Send + 'static> StepOperator for PullTopN<B, K> {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => {
                if self.done || self.k == 0 {
                    self.done = true;
                    StepAction::Emit(None)
                } else {
                    StepAction::PullChild(0)
                }
            }
            StepInput::Chunk(Some(chunk)) => {
                for item in unpack_chunk::<B>(chunk) {
                    let key = (self.key_fn)(&item);
                    if self.heap.len() < self.k {
                        let charged = match self.guard.charge_item(item, &self.sizer) {
                            Ok(c) => c,
                            Err(e) => {
                                self.done = true;
                                self.heap.clear();
                                self.guard.release_all();
                                return StepAction::Fail(e);
                            }
                        };
                        self.heap.push(Reverse(Keyed { key, item: charged }));
                    } else if let Some(Reverse(min_entry)) = self.heap.peek() {
                        if key > min_entry.key {
                            if let Some(Reverse(evicted)) = self.heap.pop() {
                                self.guard.release(evicted.item.bytes);
                            }
                            let charged = match self.guard.charge_item(item, &self.sizer) {
                                Ok(c) => c,
                                Err(e) => {
                                    self.done = true;
                                    self.heap.clear();
                                    self.guard.release_all();
                                    return StepAction::Fail(e);
                                }
                            };
                            self.heap.push(Reverse(Keyed { key, item: charged }));
                        }
                    }
                }
                StepAction::PullChild(0)
            }
            StepInput::Chunk(None) => {
                self.done = true;
                let out: Vec<B> = std::mem::take(&mut self.heap)
                    .into_sorted_vec()
                    .into_iter()
                    .map(|Reverse(keyed)| keyed.item.value)
                    .collect();
                self.guard.release_all();
                if out.is_empty() {
                    StepAction::Emit(None)
                } else {
                    StepAction::Emit(Some(pack_chunk(out)))
                }
            }
            StepInput::Error(e) => {
                self.done = true;
                self.heap.clear();
                self.guard.release_all();
                StepAction::Fail(e)
            }
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.child.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.child = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.child.take() {
            out.push(c);
        }
    }
}

pub(super) struct PullFoldCollect<B: Send + 'static, C: Send + 'static> {
    child: Option<Box<dyn StepOperator>>,
    #[allow(clippy::type_complexity)]
    transform: Arc<dyn Fn(Vec<B>) -> Result<Vec<C>, PipeError> + Send + Sync>,
    buffer: Vec<B>,
    done: bool,
    guard: ChargeGuard,
    sizer: Sizer<B>,
}

impl<B: Send + 'static, C: Send + 'static> PullFoldCollect<B, C> {
    #[allow(clippy::type_complexity)]
    pub(super) fn new(
        child: Box<dyn StepOperator>,
        transform: Arc<dyn Fn(Vec<B>) -> Result<Vec<C>, PipeError> + Send + Sync>,
        budget: Option<Arc<MemoryContext>>,
    ) -> Self {
        let sizer = budget
            .as_ref()
            .map(|ctx| ctx.sizer_for::<B>())
            .unwrap_or(Sizer::SizeOf);
        Self {
            child: Some(child),
            transform,
            buffer: Vec::new(),
            done: false,
            guard: ChargeGuard::new(budget),
            sizer,
        }
    }
}

impl<B: Send + 'static, C: Send + 'static> StepOperator for PullFoldCollect<B, C> {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => {
                if self.done {
                    StepAction::Emit(None)
                } else {
                    StepAction::PullChild(0)
                }
            }
            StepInput::Chunk(Some(chunk)) => {
                let items = unpack_chunk::<B>(chunk);
                if self.guard.is_enabled() {
                    let bytes = self.sizer.size_of_slice(&items);
                    if let Err(e) = self.guard.charge(bytes) {
                        self.done = true;
                        self.buffer.clear();
                        self.guard.release_all();
                        return StepAction::Fail(e);
                    }
                }
                if self.buffer.is_empty() {
                    self.buffer = items;
                } else {
                    self.buffer.reserve(items.len());
                    self.buffer.extend(items);
                }
                StepAction::PullChild(0)
            }
            StepInput::Chunk(None) => {
                self.done = true;
                let buffer = std::mem::take(&mut self.buffer);
                self.guard.release_all();
                match (self.transform)(buffer) {
                    Ok(out) if out.is_empty() => StepAction::Emit(None),
                    Ok(out) => StepAction::Emit(Some(pack_chunk(out))),
                    Err(e) => StepAction::Fail(e),
                }
            }
            StepInput::Error(e) => {
                self.done = true;
                self.buffer.clear();
                self.guard.release_all();
                StepAction::Fail(e)
            }
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.child.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.child = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.child.take() {
            out.push(c);
        }
    }
}

pub(super) struct PullDistinct<B: Send + 'static> {
    child: Option<Box<dyn StepOperator>>,
    seen: HashSet<B>,
    guard: ChargeGuard,
    sizer: Sizer<B>,
}

impl<B: Hash + Eq + Clone + Send + 'static> PullDistinct<B> {
    pub(super) fn new(child: Box<dyn StepOperator>, budget: Option<Arc<MemoryContext>>) -> Self {
        let sizer = budget
            .as_ref()
            .map(|ctx| ctx.sizer_for::<B>())
            .unwrap_or(Sizer::SizeOf);
        Self {
            child: Some(child),
            seen: HashSet::new(),
            guard: ChargeGuard::new(budget),
            sizer,
        }
    }
}

impl<B: Hash + Eq + Clone + Send + 'static> StepOperator for PullDistinct<B> {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => StepAction::PullChild(0),
            StepInput::Chunk(Some(chunk)) => {
                let items = unpack_chunk::<B>(chunk);
                let mut out = Vec::new();
                if self.guard.is_enabled() {
                    for item in items {
                        if !self.seen.contains(&item) {
                            let bytes = self.sizer.size_of(&item);
                            if let Err(e) = self.guard.charge(bytes) {
                                self.seen.clear();
                                self.guard.release_all();
                                return StepAction::Fail(e);
                            }
                            self.seen.insert(item.clone());
                            out.push(item);
                        }
                    }
                } else {
                    for item in items {
                        if self.seen.insert(item.clone()) {
                            out.push(item);
                        }
                    }
                }
                if out.is_empty() {
                    StepAction::PullChild(0)
                } else {
                    StepAction::Emit(Some(pack_chunk(out)))
                }
            }
            StepInput::Chunk(None) => {
                self.seen.clear();
                self.guard.release_all();
                StepAction::Emit(None)
            }
            StepInput::Error(e) => {
                self.seen.clear();
                self.guard.release_all();
                StepAction::Fail(e)
            }
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.child.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.child = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.child.take() {
            out.push(c);
        }
    }
}

pub(super) struct PullDistinctBy<B: Send + 'static, K: Hash + Eq + Send + 'static> {
    child: Option<Box<dyn StepOperator>>,
    key_fn: Arc<dyn Fn(&B) -> K + Send + Sync>,
    seen: HashSet<K>,
    guard: ChargeGuard,
    sizer: Sizer<K>,
}

impl<B: Send + 'static, K: Hash + Eq + Send + 'static> PullDistinctBy<B, K> {
    pub(super) fn new(
        child: Box<dyn StepOperator>,
        key_fn: Arc<dyn Fn(&B) -> K + Send + Sync>,
        budget: Option<Arc<MemoryContext>>,
    ) -> Self {
        let sizer = budget
            .as_ref()
            .map(|ctx| ctx.sizer_for::<K>())
            .unwrap_or(Sizer::SizeOf);
        Self {
            child: Some(child),
            key_fn,
            seen: HashSet::new(),
            guard: ChargeGuard::new(budget),
            sizer,
        }
    }
}

impl<B: Send + 'static, K: Hash + Eq + Send + 'static> StepOperator for PullDistinctBy<B, K> {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => StepAction::PullChild(0),
            StepInput::Chunk(Some(chunk)) => {
                let items = unpack_chunk::<B>(chunk);
                let mut out = Vec::new();
                if self.guard.is_enabled() {
                    for item in items {
                        let k = (self.key_fn)(&item);
                        if !self.seen.contains(&k) {
                            let bytes = self.sizer.size_of(&k);
                            if let Err(e) = self.guard.charge(bytes) {
                                self.seen.clear();
                                self.guard.release_all();
                                return StepAction::Fail(e);
                            }
                            self.seen.insert(k);
                            out.push(item);
                        }
                    }
                } else {
                    for item in items {
                        if self.seen.insert((self.key_fn)(&item)) {
                            out.push(item);
                        }
                    }
                }
                if out.is_empty() {
                    StepAction::PullChild(0)
                } else {
                    StepAction::Emit(Some(pack_chunk(out)))
                }
            }
            StepInput::Chunk(None) => {
                self.seen.clear();
                self.guard.release_all();
                StepAction::Emit(None)
            }
            StepInput::Error(e) => {
                self.seen.clear();
                self.guard.release_all();
                StepAction::Fail(e)
            }
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        debug_assert_eq!(slot, 0);
        self.child.take()
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        debug_assert_eq!(slot, 0);
        self.child = Some(child);
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(c) = self.child.take() {
            out.push(c);
        }
    }
}
