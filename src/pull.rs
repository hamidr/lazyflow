//! Pull-based execution protocol.
//!
//! The [`PullOperator`] trait is the core execution interface. External
//! crates implement it to provide custom sources (SQL cursors, gRPC
//! streams, file readers) that compose with [`Pipe`](crate::pipeline::Pipe)
//! via [`Pipe::from_pull()`](crate::pipeline::Pipe::from_pull).
//!
//! Internally, elements flow through the pipeline in chunks (`Vec<B>`).
//! The chunk boundary is an implementation detail -- the public
//! [`Pipe`](crate::pipeline::Pipe) API exposes only element-level operations.

use std::collections::VecDeque;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;

use crate::budget::{ChargeGuard, Charged, MemoryContext, Sizer};
use crate::operator::Operator;
use crate::trampoline::{StepAction, StepInput, StepOperator, pack_chunk, unpack_chunk};

/// Error type for pipe operations.
///
/// Known error sources get dedicated variants for pattern matching.
/// User-defined errors (from `eval_map`, `eval_filter`, custom
/// `PullOperator` implementations) land in [`Custom`](PipeError::Custom).
#[derive(Debug)]
pub enum PipeError {
    /// I/O error from `AsyncRead`/`AsyncWrite` operations.
    Io(std::io::Error),
    /// Internal channel closed unexpectedly (producer or consumer dropped).
    Closed,
    /// All retry attempts exhausted.
    RetryExhausted,
    /// A pull took longer than its [`timeout`](crate::pipeline::Pipe::timeout).
    Timeout,
    /// Operator memory budget was exceeded.
    MemoryExceeded,
    /// A task running part of the pipe panicked; carries the panic message.
    /// Without it the task's channel would close as at a normal end of
    /// stream and the pipe would end short instead of failing.
    Panicked(String),
    /// User-defined or third-party error.
    Custom(Box<dyn std::error::Error + Send + Sync>),
}

impl PipeError {
    /// Wrap a typed error in [`PipeError::Custom`].
    pub fn custom<E: std::error::Error + Send + Sync + 'static>(err: E) -> Self {
        PipeError::Custom(Box::new(err))
    }

    /// Borrow the inner error if this is [`PipeError::Custom`] holding `E`.
    pub fn downcast_ref<E: std::error::Error + 'static>(&self) -> Option<&E> {
        match self {
            PipeError::Custom(err) => err.downcast_ref::<E>(),
            _ => None,
        }
    }

    /// Extract the inner error if this is [`PipeError::Custom`] holding `E`.
    pub fn downcast<E: std::error::Error + 'static>(self) -> Result<E, Self> {
        match self {
            PipeError::Custom(err) => match err.downcast::<E>() {
                Ok(inner) => Ok(*inner),
                Err(other) => Err(PipeError::Custom(other)),
            },
            other => Err(other),
        }
    }
}

impl std::fmt::Display for PipeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PipeError::Io(e) => write!(f, "I/O error: {e}"),
            PipeError::Closed => write!(f, "channel closed"),
            PipeError::RetryExhausted => write!(f, "retry exhausted"),
            PipeError::Timeout => write!(f, "timeout"),
            PipeError::MemoryExceeded => write!(f, "memory budget exceeded"),
            PipeError::Panicked(msg) => write!(f, "task panicked: {msg}"),
            PipeError::Custom(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for PipeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            PipeError::Io(e) => Some(e),
            PipeError::Custom(e) => Some(&**e),
            _ => None,
        }
    }
}

impl From<crate::budget::MemoryExceeded> for PipeError {
    fn from(_: crate::budget::MemoryExceeded) -> Self {
        PipeError::MemoryExceeded
    }
}

impl From<std::io::Error> for PipeError {
    fn from(e: std::io::Error) -> Self {
        PipeError::Io(e)
    }
}

impl From<Box<dyn std::error::Error + Send + Sync>> for PipeError {
    fn from(e: Box<dyn std::error::Error + Send + Sync>) -> Self {
        PipeError::Custom(e)
    }
}

impl From<String> for PipeError {
    fn from(s: String) -> Self {
        PipeError::Custom(s.into())
    }
}

impl From<&str> for PipeError {
    fn from(s: &str) -> Self {
        PipeError::Custom(s.into())
    }
}

/// Future returning an optional chunk of elements.
pub type ChunkFut<'a, B> =
    Pin<Box<dyn Future<Output = Result<Option<Vec<B>>, PipeError>> + Send + 'a>>;

/// Pull-based operator that yields chunks on demand.
///
/// This is the execution protocol for pipe. External crates
/// implement this trait to provide custom sources that compose with
/// [`Pipe`](crate::pipeline::Pipe):
///
/// ```ignore
/// struct MyCursor { /* ... */ }
///
/// impl PullOperator<MyRow> for MyCursor {
///     fn next_chunk(&mut self) -> ChunkFut<'_, MyRow> {
///         Box::pin(async move {
///             // fetch next batch from source
///             Ok(Some(vec![/* rows */]))
///         })
///     }
/// }
///
/// let pipe = Pipe::from_pull(Box::new(MyCursor { /* ... */ }));
/// let rows = pipe.collect().await?;
/// ```
pub trait PullOperator<B: Send + 'static>: Send {
    /// Pull the next chunk. Returns `None` when exhausted.
    fn next_chunk(&mut self) -> ChunkFut<'_, B>;
}

impl<B: Send + 'static, T: PullOperator<B> + ?Sized> PullOperator<B> for Box<T> {
    fn next_chunk(&mut self) -> ChunkFut<'_, B> {
        (**self).next_chunk()
    }
}

pub(crate) struct ErrorSource {
    error: Option<PipeError>,
}

impl ErrorSource {
    pub(crate) fn new(error: PipeError) -> Self {
        Self { error: Some(error) }
    }
}

impl StepOperator for ErrorSource {
    fn step(&mut self, _input: StepInput) -> StepAction {
        match self.error.take() {
            Some(e) => StepAction::Fail(e),
            None => StepAction::Emit(None),
        }
    }
}

pub(crate) struct PullSource<B> {
    items: Option<Vec<B>>,
}

impl<B> PullSource<B> {
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn new(items: Vec<B>) -> Self {
        if items.is_empty() {
            Self { items: None }
        } else {
            Self { items: Some(items) }
        }
    }

    pub(crate) fn empty() -> Self {
        Self { items: None }
    }
}

impl<B: Send + 'static> StepOperator for PullSource<B> {
    fn step(&mut self, _input: StepInput) -> StepAction {
        match self.items.take() {
            Some(chunk) => StepAction::Emit(Some(pack_chunk(chunk))),
            None => StepAction::Emit(None),
        }
    }
}

const ARC_SOURCE_CHUNK_SIZE: usize = 256;

pub(crate) struct ArcSource<B> {
    data: Arc<[B]>,
    offset: usize,
}

impl<B> ArcSource<B> {
    pub(crate) fn new(data: Arc<[B]>) -> Self {
        Self { data, offset: 0 }
    }
}

impl<B: Clone + Send + Sync + 'static> StepOperator for ArcSource<B> {
    fn step(&mut self, _input: StepInput) -> StepAction {
        if self.offset >= self.data.len() {
            return StepAction::Emit(None);
        }
        let end = (self.offset + ARC_SOURCE_CHUNK_SIZE).min(self.data.len());
        let chunk: Vec<B> = self.data[self.offset..end].to_vec();
        self.offset = end;
        StepAction::Emit(Some(pack_chunk(chunk)))
    }
}

const DEFAULT_CHUNK_SIZE: usize = 256;

pub(crate) struct PullUnfold<B, S, F> {
    state: Option<S>,
    step: F,
    chunk_size: usize,
    _phantom: PhantomData<fn() -> B>,
}

impl<B, S, F> PullUnfold<B, S, F> {
    pub(crate) fn new(seed: S, step: F) -> Self {
        Self {
            state: Some(seed),
            step,
            chunk_size: DEFAULT_CHUNK_SIZE,
            _phantom: PhantomData,
        }
    }
}

impl<B: Send + 'static, S: Send + 'static, F: Fn(&mut S) -> Option<B> + Send + 'static> StepOperator
    for PullUnfold<B, S, F>
{
    fn step(&mut self, _input: StepInput) -> StepAction {
        let Some(state) = self.state.as_mut() else {
            return StepAction::Emit(None);
        };
        let mut chunk = Vec::with_capacity(self.chunk_size);
        for _ in 0..self.chunk_size {
            match (self.step)(state) {
                Some(item) => chunk.push(item),
                None => {
                    self.state = None;
                    break;
                }
            }
        }
        if chunk.is_empty() {
            StepAction::Emit(None)
        } else {
            StepAction::Emit(Some(pack_chunk(chunk)))
        }
    }
}

pub(crate) struct PullIterate<B, F> {
    current: Option<B>,
    step: F,
    chunk_size: usize,
}

impl<B: Clone, F> PullIterate<B, F> {
    pub(crate) fn new(init: B, step: F) -> Self {
        Self {
            current: Some(init),
            step,
            chunk_size: DEFAULT_CHUNK_SIZE,
        }
    }
}

impl<B: Clone + Send + 'static, F: Fn(&B) -> B + Send + 'static> StepOperator
    for PullIterate<B, F>
{
    fn step(&mut self, _input: StepInput) -> StepAction {
        let Some(mut val) = self.current.take() else {
            return StepAction::Emit(None);
        };
        let mut chunk = Vec::with_capacity(self.chunk_size);
        chunk.push(val.clone());
        for _ in 1..self.chunk_size {
            val = (self.step)(&val);
            chunk.push(val.clone());
        }
        self.current = Some((self.step)(&val));
        StepAction::Emit(Some(pack_chunk(chunk)))
    }
}

pub(crate) struct PullMap<A, B, F> {
    pub(crate) child: Option<Box<dyn StepOperator>>,
    pub(crate) f: F,
    pub(crate) _marker: PhantomData<fn(A) -> B>,
}

impl<A: Send + 'static, B: Send + 'static, F: Fn(A) -> B + Send + 'static> StepOperator
    for PullMap<A, B, F>
{
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => StepAction::PullChild(0),
            StepInput::Chunk(Some(chunk)) => {
                let out: Vec<B> = unpack_chunk::<A>(chunk).into_iter().map(&self.f).collect();
                StepAction::Emit(Some(pack_chunk(out)))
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

pub(crate) struct PullTryMap<A, B, F> {
    pub(crate) child: Option<Box<dyn StepOperator>>,
    pub(crate) f: F,
    pub(crate) _marker: PhantomData<fn(A) -> B>,
}

impl<A: Send + 'static, B: Send + 'static, F: Fn(A) -> Result<B, PipeError> + Send + 'static>
    StepOperator for PullTryMap<A, B, F>
{
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => StepAction::PullChild(0),
            StepInput::Chunk(Some(chunk)) => {
                match unpack_chunk::<A>(chunk)
                    .into_iter()
                    .map(&self.f)
                    .collect::<Result<Vec<B>, _>>()
                {
                    Ok(out) => StepAction::Emit(Some(pack_chunk(out))),
                    Err(e) => StepAction::Fail(e),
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

pub(crate) struct PullFilter<B, F> {
    pub(crate) child: Option<Box<dyn StepOperator>>,
    pub(crate) f: F,
    pub(crate) _marker: PhantomData<fn(&B)>,
}

impl<B: Send + 'static, F: Fn(&B) -> bool + Send + 'static> StepOperator for PullFilter<B, F> {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => StepAction::PullChild(0),
            StepInput::Chunk(Some(mut chunk)) => {
                let items = chunk
                    .downcast_mut::<Vec<B>>()
                    .expect("trampoline chunk type mismatch");
                items.retain(|b| (self.f)(b));
                if items.is_empty() {
                    StepAction::PullChild(0)
                } else {
                    StepAction::Emit(Some(chunk))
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

pub(crate) struct PullAndThen<A, B, F> {
    pub(crate) child: Option<Box<dyn StepOperator>>,
    pub(crate) f: F,
    pub(crate) buf: Vec<B>,
    pub(crate) _marker: PhantomData<fn(A) -> B>,
}

impl<A: Send + 'static, B: Send + 'static, F: Fn(A) -> Option<B> + Send + 'static> StepOperator
    for PullAndThen<A, B, F>
{
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => StepAction::PullChild(0),
            StepInput::Chunk(Some(chunk)) => {
                self.buf.clear();
                self.buf.extend(
                    unpack_chunk::<A>(chunk)
                        .into_iter()
                        .filter_map(|a| (self.f)(a)),
                );
                if self.buf.is_empty() {
                    StepAction::PullChild(0)
                } else {
                    StepAction::Emit(Some(pack_chunk(std::mem::take(&mut self.buf))))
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

pub(crate) struct PullTryFilterMap<A, B, F> {
    pub(crate) child: Option<Box<dyn StepOperator>>,
    pub(crate) f: F,
    pub(crate) _marker: PhantomData<fn(A) -> B>,
}

impl<
    A: Send + 'static,
    B: Send + 'static,
    F: Fn(A) -> Result<Option<B>, PipeError> + Send + 'static,
> StepOperator for PullTryFilterMap<A, B, F>
{
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => StepAction::PullChild(0),
            StepInput::Chunk(Some(chunk)) => {
                match unpack_chunk::<A>(chunk)
                    .into_iter()
                    .filter_map(|a| (self.f)(a).transpose())
                    .collect::<Result<Vec<B>, _>>()
                {
                    Ok(out) if out.is_empty() => StepAction::PullChild(0),
                    Ok(out) => StepAction::Emit(Some(pack_chunk(out))),
                    Err(e) => StepAction::Fail(e),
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum FlatMapWait {
    Idle,
    Child,
    Sub,
}

pub(crate) struct PullFlatMap<A: Send + 'static, B: Send + 'static, F> {
    child: Option<Box<dyn StepOperator>>,
    f: F,
    current_sub: Option<Box<dyn StepOperator>>,
    pending: VecDeque<Charged<A>>,
    waiting: FlatMapWait,
    guard: ChargeGuard,
    sizer: Sizer<A>,
    _marker: PhantomData<fn() -> B>,
}

impl<A: Send + 'static, B: Send + 'static, F> PullFlatMap<A, B, F> {
    pub(crate) fn new(
        child: Box<dyn StepOperator>,
        f: F,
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
            waiting: FlatMapWait::Idle,
            guard: ChargeGuard::new(budget),
            sizer,
            _marker: PhantomData,
        }
    }
}

impl<A: Send + 'static, B: Send + 'static, F: Fn(A) -> crate::pipeline::Pipe<B> + Send + 'static>
    PullFlatMap<A, B, F>
{
    fn pull_next_source(&mut self) -> StepAction {
        if let Some(sub) = self.current_sub.take() {
            self.waiting = FlatMapWait::Sub;
            return StepAction::PushSub(sub);
        }
        if let Some(item) = self.guard.pop_front(&mut self.pending) {
            self.waiting = FlatMapWait::Sub;
            return StepAction::PushSub(
                (self.f)(item).into_step_with_budget(self.guard.context_cloned()),
            );
        }
        self.waiting = FlatMapWait::Child;
        StepAction::PullChild(0)
    }
}

impl<A: Send + 'static, B: Send + 'static, F: Fn(A) -> crate::pipeline::Pipe<B> + Send + 'static>
    StepOperator for PullFlatMap<A, B, F>
{
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => self.pull_next_source(),
            StepInput::SubChunk(chunk, sub) => {
                self.current_sub = Some(sub);
                self.waiting = FlatMapWait::Idle;
                StepAction::Emit(Some(chunk))
            }
            StepInput::Chunk(Some(chunk)) => {
                debug_assert!(self.waiting == FlatMapWait::Child);
                if let Err(e) = self.guard.extend_queue(
                    &mut self.pending,
                    unpack_chunk::<A>(chunk),
                    &self.sizer,
                ) {
                    self.waiting = FlatMapWait::Idle;
                    return StepAction::Fail(e);
                }
                self.pull_next_source()
            }
            StepInput::Chunk(None) => match self.waiting {
                FlatMapWait::Sub => self.pull_next_source(),
                FlatMapWait::Child | FlatMapWait::Idle => {
                    self.waiting = FlatMapWait::Idle;
                    StepAction::Emit(None)
                }
            },
            StepInput::Error(e) => {
                self.waiting = FlatMapWait::Idle;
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

pub(crate) struct PullTap<B, F> {
    pub(crate) child: Option<Box<dyn StepOperator>>,
    pub(crate) f: F,
    pub(crate) _marker: PhantomData<fn(&B)>,
}

impl<B: Send + 'static, F: Fn(&B) + Send + 'static> StepOperator for PullTap<B, F> {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => StepAction::PullChild(0),
            StepInput::Chunk(Some(chunk)) => {
                let items = unpack_chunk::<B>(chunk);
                for item in &items {
                    (self.f)(item);
                }
                StepAction::Emit(Some(pack_chunk(items)))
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

pub(crate) struct PullTake<B> {
    pub(crate) child: Option<Box<dyn StepOperator>>,
    pub(crate) remaining: usize,
    pub(crate) _marker: PhantomData<fn() -> B>,
}

impl<B: Send + 'static> StepOperator for PullTake<B> {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => {
                if self.remaining == 0 {
                    StepAction::Emit(None)
                } else {
                    StepAction::PullChild(0)
                }
            }
            StepInput::Chunk(Some(chunk)) => {
                let items = unpack_chunk::<B>(chunk);
                if items.len() <= self.remaining {
                    self.remaining -= items.len();
                    StepAction::Emit(Some(pack_chunk(items)))
                } else {
                    let taken: Vec<B> = items.into_iter().take(self.remaining).collect();
                    self.remaining = 0;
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

pub(crate) struct PullDrop<B> {
    pub(crate) child: Option<Box<dyn StepOperator>>,
    pub(crate) remaining: usize,
    pub(crate) _marker: PhantomData<fn() -> B>,
}

impl<B: Send + 'static> StepOperator for PullDrop<B> {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => StepAction::PullChild(0),
            StepInput::Chunk(Some(chunk)) => {
                if self.remaining == 0 {
                    return StepAction::Emit(Some(chunk));
                }
                let items = unpack_chunk::<B>(chunk);
                if items.len() <= self.remaining {
                    self.remaining -= items.len();
                    StepAction::PullChild(0)
                } else {
                    let rest: Vec<B> = items.into_iter().skip(self.remaining).collect();
                    self.remaining = 0;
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

pub(crate) struct PullScan<A, B, S, F> {
    pub(crate) child: Option<Box<dyn StepOperator>>,
    pub(crate) state: S,
    pub(crate) f: F,
    pub(crate) _marker: PhantomData<fn(A) -> B>,
}

impl<
    A: Send + 'static,
    B: Send + 'static,
    S: Send + 'static,
    F: Fn(&mut S, A) -> B + Send + 'static,
> StepOperator for PullScan<A, B, S, F>
{
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => StepAction::PullChild(0),
            StepInput::Chunk(Some(chunk)) => {
                let result: Vec<B> = unpack_chunk::<A>(chunk)
                    .into_iter()
                    .map(|a| (self.f)(&mut self.state, a))
                    .collect();
                StepAction::Emit(Some(pack_chunk(result)))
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

pub(crate) struct PullTryScan<A, B, S, F> {
    pub(crate) child: Option<Box<dyn StepOperator>>,
    pub(crate) state: S,
    pub(crate) f: F,
    pub(crate) _marker: PhantomData<fn(A) -> B>,
}

impl<
    A: Send + 'static,
    B: Send + 'static,
    S: Send + 'static,
    F: Fn(&mut S, A) -> Result<B, PipeError> + Send + 'static,
> StepOperator for PullTryScan<A, B, S, F>
{
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => StepAction::PullChild(0),
            StepInput::Chunk(Some(chunk)) => {
                let items = unpack_chunk::<A>(chunk);
                let mut out = Vec::with_capacity(items.len());
                for item in items {
                    match (self.f)(&mut self.state, item) {
                        Ok(value) => out.push(value),
                        Err(e) => return StepAction::Fail(e),
                    }
                }
                StepAction::Emit(Some(pack_chunk(out)))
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

pub(crate) struct PullPipe<A: Send + 'static, B: Send + 'static> {
    pub(crate) operator: Arc<dyn Operator<A, B> + Send + Sync>,
    pub(crate) child: Option<Box<dyn StepOperator>>,
    pub(crate) awaiting: bool,
}

impl<A: Send + 'static, B: Send + 'static> StepOperator for PullPipe<A, B> {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => StepAction::PullChild(0),
            StepInput::Chunk(Some(chunk)) if !self.awaiting => {
                let items = unpack_chunk::<A>(chunk);
                let operator = Arc::clone(&self.operator);
                self.awaiting = true;
                StepAction::Await(Box::pin(async move {
                    let mut result = Vec::with_capacity(items.len());
                    for item in items {
                        result.push(operator.execute(item).await?);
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

pub(crate) struct PullZip<A: Send + 'static, B: Send + 'static> {
    left: Option<Box<dyn StepOperator>>,
    right: Option<Box<dyn StepOperator>>,
    left_buf: VecDeque<Charged<A>>,
    right_buf: VecDeque<Charged<B>>,
    left_done: bool,
    right_done: bool,
    pulling_side: u8,
    guard: ChargeGuard,
    left_sizer: Sizer<A>,
    right_sizer: Sizer<B>,
}

impl<A: Send + 'static, B: Send + 'static> PullZip<A, B> {
    pub(crate) fn new(
        left: Box<dyn StepOperator>,
        right: Box<dyn StepOperator>,
        budget: Option<Arc<MemoryContext>>,
    ) -> Self {
        let left_sizer = budget
            .as_ref()
            .map(|ctx| ctx.sizer_for::<A>())
            .unwrap_or(Sizer::SizeOf);
        let right_sizer = budget
            .as_ref()
            .map(|ctx| ctx.sizer_for::<B>())
            .unwrap_or(Sizer::SizeOf);
        Self {
            left: Some(left),
            right: Some(right),
            left_buf: VecDeque::new(),
            right_buf: VecDeque::new(),
            left_done: false,
            right_done: false,
            pulling_side: 0,
            guard: ChargeGuard::new(budget),
            left_sizer,
            right_sizer,
        }
    }

    fn advance(&mut self) -> StepAction {
        if self.left_buf.is_empty() && !self.left_done {
            self.pulling_side = 0;
            return StepAction::PullChild(0);
        }
        if self.right_buf.is_empty() && !self.right_done {
            self.pulling_side = 1;
            return StepAction::PullChild(1);
        }
        let len = self.left_buf.len().min(self.right_buf.len());
        if len == 0 {
            self.left_buf.clear();
            self.right_buf.clear();
            self.guard.release_all();
            return StepAction::Emit(None);
        }
        let mut released = 0usize;
        let pairs: Vec<(A, B)> = self
            .left_buf
            .drain(..len)
            .zip(self.right_buf.drain(..len))
            .map(|(a, b)| {
                let (av, ab) = a.into_parts();
                let (bv, bb) = b.into_parts();
                released = released.saturating_add(ab).saturating_add(bb);
                (av, bv)
            })
            .collect();
        self.guard.release(released);
        StepAction::Emit(Some(pack_chunk(pairs)))
    }
}

impl<A: Send + 'static, B: Send + 'static> StepOperator for PullZip<A, B> {
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => self.advance(),
            StepInput::Chunk(Some(chunk)) => {
                let res = if self.pulling_side == 0 {
                    self.guard.extend_queue(
                        &mut self.left_buf,
                        unpack_chunk::<A>(chunk),
                        &self.left_sizer,
                    )
                } else {
                    self.guard.extend_queue(
                        &mut self.right_buf,
                        unpack_chunk::<B>(chunk),
                        &self.right_sizer,
                    )
                };
                if let Err(e) = res {
                    return StepAction::Fail(e);
                }
                self.advance()
            }
            StepInput::Chunk(None) => {
                if self.pulling_side == 0 {
                    self.left_done = true;
                } else {
                    self.right_done = true;
                }
                self.advance()
            }
            StepInput::Error(e) => StepAction::Fail(e),
            StepInput::SubChunk(_, _) => unreachable!(),
        }
    }

    fn take_child(&mut self, slot: usize) -> Option<Box<dyn StepOperator>> {
        match slot {
            0 => self.left.take(),
            1 => self.right.take(),
            _ => unreachable!("invalid zip slot"),
        }
    }

    fn put_child(&mut self, slot: usize, child: Box<dyn StepOperator>) {
        match slot {
            0 => self.left = Some(child),
            1 => self.right = Some(child),
            _ => unreachable!("invalid zip slot"),
        }
    }

    fn drain_children(&mut self, out: &mut Vec<Box<dyn StepOperator>>) {
        if let Some(l) = self.left.take() {
            out.push(l);
        }
        if let Some(r) = self.right.take() {
            out.push(r);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operator::PinFut;
    use crate::trampoline::PullDriver;

    #[derive(Debug)]
    struct ToStringOp;

    impl Operator<i64, String> for ToStringOp {
        fn execute<'a>(&'a self, input: i64) -> PinFut<'a, String> {
            Box::pin(async move { Ok(input.to_string()) })
        }
    }

    #[tokio::test]
    async fn source_yields_once() {
        let mut drv = PullDriver::<i64>::new(Box::new(PullSource::new(vec![1i64, 2, 3])));
        let chunk = drv.next_chunk().await.unwrap().unwrap();
        assert_eq!(chunk, vec![1, 2, 3]);
        assert!(drv.next_chunk().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn map_changes_type() {
        let src: Box<dyn StepOperator> = Box::new(PullSource::new(vec![1i64, 2, 3]));
        let mut drv = PullDriver::<String>::new(Box::new(PullMap {
            child: Some(src),
            f: |x: i64| x.to_string(),
            _marker: PhantomData,
        }));
        let chunk = drv.next_chunk().await.unwrap().unwrap();
        assert_eq!(chunk, vec!["1", "2", "3"]);
    }

    #[tokio::test]
    async fn pipe_changes_type() {
        let src: Box<dyn StepOperator> = Box::new(PullSource::new(vec![1i64, 2, 3]));
        let mut drv = PullDriver::<String>::new(Box::new(PullPipe {
            operator: Arc::new(ToStringOp),
            child: Some(src),
            awaiting: false,
        }));
        let chunk = drv.next_chunk().await.unwrap().unwrap();
        assert_eq!(chunk, vec!["1", "2", "3"]);
    }

    #[tokio::test]
    async fn filter_same_type() {
        let src: Box<dyn StepOperator> = Box::new(PullSource::new(vec![1i64, 2, 3, 4, 5]));
        let mut drv = PullDriver::<i64>::new(Box::new(PullFilter {
            child: Some(src),
            f: |x: &i64| x % 2 == 0,
            _marker: PhantomData,
        }));
        let chunk = drv.next_chunk().await.unwrap().unwrap();
        assert_eq!(chunk, vec![2, 4]);
    }
}
