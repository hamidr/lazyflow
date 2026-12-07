//! Opt-in shared memory budgets for buffering pipeline operators.
//!
//! Embedders implement [`MemoryBudget`] and wrap it in a [`MemoryContext`]
//! with optional per-type sizers registered via [`MemoryContext::with_sizer`],
//! [`MemoryContext::with_vec_sizer`], and [`MemoryContext::with_pair_sizer`].
//! Attach the context at the outermost point before execution with
//! [`Pipe::with_memory_budget`](crate::pipeline::Pipe::with_memory_budget).
//!
//! # Attachment and scoping
//!
//! - **Outermost attachment:** `with_memory_budget` propagates top-down during
//!   materialization to all upstream buffering operators, dynamic inner pipes
//!   (`flat_map`, `switch_map`, `par_join`, `retry`, `fixpoint`, etc.), and
//!   terminal `collect`.
//! - **Outer-wins scoping:** If an inner sub-pipeline attaches its own
//!   `with_memory_budget` while an outer budget is active, the outer budget
//!   wins and the inner override is ignored. This prevents a tenant pipeline
//!   from escaping a host arena cap.
//! - **Unregistered types:** Any element type without a registered sizer falls
//!   back to `std::mem::size_of::<T>()`. Register `.with_vec_sizer::<T>()` or
//!   `.with_pair_sizer::<A, B>()` after registering custom sizers for `T`, `A`,
//!   or `B` when `Vec<T>` or `(A, B)` flow into downstream buffers.
//!
//! # Example
//!
//! ```
//! use std::sync::Arc;
//! use std::sync::atomic::{AtomicUsize, Ordering};
//! use lazyflow::prelude::*;
//!
//! struct AtomicBudget {
//!     cap: usize,
//!     used: AtomicUsize,
//! }
//!
//! impl AtomicBudget {
//!     fn new(cap: usize) -> Arc<Self> {
//!         Arc::new(Self {
//!             cap,
//!             used: AtomicUsize::new(0),
//!         })
//!     }
//!
//!     fn used(&self) -> usize {
//!         self.used.load(Ordering::SeqCst)
//!     }
//! }
//!
//! impl MemoryBudget for AtomicBudget {
//!     fn charge(&self, bytes: usize) -> Result<(), MemoryExceeded> {
//!         loop {
//!             let current = self.used.load(Ordering::SeqCst);
//!             let next = current.checked_add(bytes).ok_or(MemoryExceeded)?;
//!             if next > self.cap {
//!                 return Err(MemoryExceeded);
//!             }
//!             if self
//!                 .used
//!                 .compare_exchange(current, next, Ordering::SeqCst, Ordering::SeqCst)
//!                 .is_ok()
//!             {
//!                 return Ok(());
//!             }
//!         }
//!     }
//!
//!     fn release(&self, bytes: usize) {
//!         self.used.fetch_sub(bytes, Ordering::SeqCst);
//!     }
//! }
//!
//! # tokio::runtime::Runtime::new().unwrap().block_on(async {
//! let budget = AtomicBudget::new(256);
//! let ctx = Arc::new(
//!     MemoryContext::new(Arc::clone(&budget) as Arc<dyn MemoryBudget>)
//!         .with_sizer::<String>(|s| std::mem::size_of::<String>() + s.capacity())
//!         .with_vec_sizer::<String>()
//!         .with_pair_sizer::<String, String>(),
//! );
//!
//! let items: Vec<String> = (0..10).map(|_| "x".repeat(64)).collect();
//! let err = Pipe::from_iter(items)
//!     .chunks(4)
//!     .with_memory_budget(Arc::clone(&ctx))
//!     .collect()
//!     .await
//!     .unwrap_err();
//!
//! assert!(matches!(err, PipeError::MemoryExceeded));
//! assert_eq!(budget.used(), 0);
//! # });
//! ```

use std::any::{Any, TypeId};
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::Arc;

use crate::pull::PipeError;

/// Error returned by [`MemoryBudget::charge`] when a budget cap is exceeded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryExceeded;

impl fmt::Display for MemoryExceeded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("memory budget exceeded")
    }
}

impl std::error::Error for MemoryExceeded {}

/// Shared memory accounting hook implemented by embedders.
pub trait MemoryBudget: Send + Sync {
    /// Reserve `bytes` from the budget, failing with [`MemoryExceeded`] if
    /// the allocation would exceed the configured cap.
    fn charge(&self, bytes: usize) -> Result<(), MemoryExceeded>;

    /// Return `bytes` previously reserved via [`MemoryBudget::charge`].
    fn release(&self, bytes: usize);
}

type ErasedSizer = Box<dyn Any + Send + Sync>;
type TypedSizer<T> = Arc<dyn Fn(&T) -> usize + Send + Sync>;

/// Resolved per-element sizer stored on a materialized operator.
pub(crate) enum Sizer<T> {
    SizeOf,
    Custom(TypedSizer<T>),
}

impl<T> Clone for Sizer<T> {
    fn clone(&self) -> Self {
        match self {
            Self::SizeOf => Self::SizeOf,
            Self::Custom(f) => Self::Custom(Arc::clone(f)),
        }
    }
}

impl<T> Sizer<T> {
    pub(crate) fn size_of(&self, value: &T) -> usize {
        match self {
            Self::SizeOf => std::mem::size_of::<T>(),
            Self::Custom(f) => f(value),
        }
    }

    pub(crate) fn size_of_slice(&self, items: &[T]) -> usize {
        match self {
            Self::SizeOf => items.len().saturating_mul(std::mem::size_of::<T>()),
            Self::Custom(f) => items
                .iter()
                .fold(0usize, |acc, item| acc.saturating_add(f(item))),
        }
    }
}

/// Budget handle and optional `TypeId`-indexed element sizers.
pub struct MemoryContext {
    budget: Arc<dyn MemoryBudget>,
    sizers: HashMap<TypeId, ErasedSizer>,
}

impl fmt::Debug for MemoryContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryContext")
            .field("sizers", &self.sizers.len())
            .finish_non_exhaustive()
    }
}

impl MemoryContext {
    /// Create a context backed by `budget` with default `std::mem::size_of`
    /// sizing for all element types.
    pub fn new(budget: Arc<dyn MemoryBudget>) -> Self {
        Self {
            budget,
            sizers: HashMap::new(),
        }
    }

    /// Register a custom byte-size function for elements of type `T`.
    pub fn with_sizer<T: 'static>(
        mut self,
        f: impl Fn(&T) -> usize + Send + Sync + 'static,
    ) -> Self {
        let typed: TypedSizer<T> = Arc::new(f);
        self.sizers.insert(TypeId::of::<T>(), Box::new(typed));
        self
    }

    /// Register a sizer for `Vec<T>` that sums the currently registered sizer
    /// for `T` over all elements plus `std::mem::size_of::<Vec<T>>()`.
    ///
    /// Register any custom sizer for `T` before calling this method.
    pub fn with_vec_sizer<T: 'static>(self) -> Self {
        let elem_sizer = self.sizer_for::<T>();
        self.with_sizer::<Vec<T>>(move |v: &Vec<T>| {
            std::mem::size_of::<Vec<T>>().saturating_add(elem_sizer.size_of_slice(v))
        })
    }

    /// Register a sizer for `(A, B)` that sums the currently registered sizers
    /// for `A` and `B`.
    ///
    /// Register any custom sizers for `A` and `B` before calling this method.
    pub fn with_pair_sizer<A: 'static, B: 'static>(self) -> Self {
        let a_sizer = self.sizer_for::<A>();
        let b_sizer = self.sizer_for::<B>();
        self.with_sizer::<(A, B)>(move |(a, b): &(A, B)| {
            a_sizer.size_of(a).saturating_add(b_sizer.size_of(b))
        })
    }

    pub(crate) fn sizer_for<T: 'static>(&self) -> Sizer<T> {
        self.sizers
            .get(&TypeId::of::<T>())
            .and_then(|erased| erased.downcast_ref::<TypedSizer<T>>())
            .cloned()
            .map(Sizer::Custom)
            .unwrap_or(Sizer::SizeOf)
    }

    pub(crate) fn charge(&self, bytes: usize) -> Result<(), MemoryExceeded> {
        if bytes == 0 {
            return Ok(());
        }
        self.budget.charge(bytes)
    }

    pub(crate) fn release(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        self.budget.release(bytes);
    }
}

/// RAII guard that tracks bytes charged by an operator and releases any
/// remaining balance on drop.
pub(crate) struct ChargeGuard {
    ctx: Option<Arc<MemoryContext>>,
    charged: usize,
}

impl ChargeGuard {
    pub(crate) fn new(ctx: Option<Arc<MemoryContext>>) -> Self {
        Self { ctx, charged: 0 }
    }

    pub(crate) fn context_cloned(&self) -> Option<Arc<MemoryContext>> {
        self.ctx.clone()
    }

    pub(crate) fn is_enabled(&self) -> bool {
        self.ctx.is_some()
    }

    #[cfg(test)]
    pub(crate) fn charged(&self) -> usize {
        self.charged
    }

    pub(crate) fn charge(&mut self, bytes: usize) -> Result<(), PipeError> {
        if bytes == 0 {
            return Ok(());
        }
        if let Some(ctx) = &self.ctx {
            ctx.charge(bytes)?;
            self.charged = self.charged.saturating_add(bytes);
        }
        Ok(())
    }

    pub(crate) fn release(&mut self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let to_release = bytes.min(self.charged);
        if to_release == 0 {
            return;
        }
        self.charged -= to_release;
        if let Some(ctx) = &self.ctx {
            ctx.release(to_release);
        }
    }

    pub(crate) fn release_all(&mut self) {
        let bytes = std::mem::take(&mut self.charged);
        if bytes > 0 {
            if let Some(ctx) = &self.ctx {
                ctx.release(bytes);
            }
        }
    }

    pub(crate) fn charge_item<T>(
        &mut self,
        value: T,
        sizer: &Sizer<T>,
    ) -> Result<Charged<T>, PipeError> {
        if self.ctx.is_none() {
            return Ok(Charged::new(value, 0));
        }
        let bytes = sizer.size_of(&value);
        self.charge(bytes)?;
        Ok(Charged::new(value, bytes))
    }

    pub(crate) fn release_item<T>(&mut self, item: Charged<T>) -> T {
        let (value, bytes) = item.into_parts();
        self.release(bytes);
        value
    }

    pub(crate) fn extend_queue<T>(
        &mut self,
        queue: &mut VecDeque<Charged<T>>,
        items: Vec<T>,
        sizer: &Sizer<T>,
    ) -> Result<(), PipeError> {
        if self.ctx.is_none() {
            queue.extend(items.into_iter().map(|v| Charged::new(v, 0)));
            return Ok(());
        }
        match sizer {
            Sizer::SizeOf => {
                let elem_bytes = std::mem::size_of::<T>();
                let total = items.len().saturating_mul(elem_bytes);
                self.charge(total)?;
                queue.extend(items.into_iter().map(|v| Charged::new(v, elem_bytes)));
            }
            Sizer::Custom(_) => {
                for item in items {
                    let charged = self.charge_item(item, sizer)?;
                    queue.push_back(charged);
                }
            }
        }
        Ok(())
    }

    pub(crate) fn pop_front<T>(&mut self, queue: &mut VecDeque<Charged<T>>) -> Option<T> {
        queue.pop_front().map(|item| self.release_item(item))
    }

    pub(crate) fn drain_front<T>(
        &mut self,
        queue: &mut VecDeque<Charged<T>>,
        count: usize,
    ) -> Vec<T> {
        let mut out = Vec::with_capacity(count);
        let mut released = 0usize;
        for item in queue.drain(..count) {
            let (value, bytes) = item.into_parts();
            released = released.saturating_add(bytes);
            out.push(value);
        }
        self.release(released);
        out
    }

    pub(crate) fn transfer_front<T>(
        &mut self,
        queue: &mut VecDeque<Charged<T>>,
        count: usize,
    ) -> ChargedItem<Vec<T>> {
        let mut out = Vec::with_capacity(count);
        let mut transferred = 0usize;
        for item in queue.drain(..count) {
            let (value, bytes) = item.into_parts();
            transferred = transferred.saturating_add(bytes);
            out.push(value);
        }
        let moved = transferred.min(self.charged);
        self.charged -= moved;
        ChargedItem::from_charged(out, moved, self.ctx.clone())
    }
}

impl Drop for ChargeGuard {
    fn drop(&mut self) {
        if self.charged > 0 {
            self.release_all();
        }
    }
}

/// Retained element paired with the exact byte count charged for it.
pub(crate) struct Charged<T> {
    pub(crate) value: T,
    pub(crate) bytes: usize,
}

impl<T> Charged<T> {
    pub(crate) fn new(value: T, bytes: usize) -> Self {
        Self { value, bytes }
    }

    pub(crate) fn into_parts(self) -> (T, usize) {
        (self.value, self.bytes)
    }
}

/// RAII single-item wrapper for channel-backed operators.
pub(crate) struct ChargedItem<T> {
    value: Option<T>,
    bytes: usize,
    ctx: Option<Arc<MemoryContext>>,
}

impl<T> ChargedItem<T> {
    pub(crate) fn charge(
        value: T,
        ctx: Option<Arc<MemoryContext>>,
        sizer: &Sizer<T>,
    ) -> Result<Self, PipeError> {
        match ctx {
            Some(ctx) => {
                let bytes = sizer.size_of(&value);
                ctx.charge(bytes)?;
                Ok(Self {
                    value: Some(value),
                    bytes,
                    ctx: Some(ctx),
                })
            }
            None => Ok(Self {
                value: Some(value),
                bytes: 0,
                ctx: None,
            }),
        }
    }

    pub(crate) fn from_charged(value: T, bytes: usize, ctx: Option<Arc<MemoryContext>>) -> Self {
        Self {
            value: Some(value),
            bytes,
            ctx,
        }
    }

    pub(crate) fn into_inner(mut self) -> T {
        let bytes = std::mem::take(&mut self.bytes);
        if bytes > 0 {
            if let Some(ctx) = self.ctx.take() {
                ctx.release(bytes);
            }
        }
        self.value.take().expect("ChargedItem already consumed")
    }
}

impl<T> Drop for ChargedItem<T> {
    fn drop(&mut self) {
        let bytes = std::mem::take(&mut self.bytes);
        if bytes > 0 {
            if let Some(ctx) = self.ctx.take() {
                ctx.release(bytes);
            }
        }
    }
}

/// RAII chunk wrapper for channel-backed operators.
pub(crate) struct ChargedChunk<B> {
    chunk: Vec<B>,
    bytes: usize,
    ctx: Option<Arc<MemoryContext>>,
}

impl<B> ChargedChunk<B> {
    pub(crate) fn charge(
        chunk: Vec<B>,
        ctx: Option<Arc<MemoryContext>>,
        sizer: &Sizer<B>,
    ) -> Result<Self, PipeError> {
        match ctx {
            Some(ctx) => {
                let bytes = sizer.size_of_slice(&chunk);
                ctx.charge(bytes)?;
                Ok(Self {
                    chunk,
                    bytes,
                    ctx: Some(ctx),
                })
            }
            None => Ok(Self {
                chunk,
                bytes: 0,
                ctx: None,
            }),
        }
    }

    #[cfg(test)]
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    pub(crate) fn as_slice(&self) -> &[B] {
        &self.chunk
    }

    pub(crate) fn into_inner(mut self) -> Vec<B> {
        let bytes = std::mem::take(&mut self.bytes);
        if bytes > 0 {
            if let Some(ctx) = self.ctx.take() {
                ctx.release(bytes);
            }
        }
        std::mem::take(&mut self.chunk)
    }
}

impl<B> Drop for ChargedChunk<B> {
    fn drop(&mut self) {
        let bytes = std::mem::take(&mut self.bytes);
        if bytes > 0 {
            if let Some(ctx) = self.ctx.take() {
                ctx.release(bytes);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    struct TestBudget {
        cap: usize,
        used: AtomicUsize,
        charge_calls: AtomicUsize,
        release_calls: AtomicUsize,
    }

    impl TestBudget {
        fn new(cap: usize) -> Arc<Self> {
            Arc::new(Self {
                cap,
                used: AtomicUsize::new(0),
                charge_calls: AtomicUsize::new(0),
                release_calls: AtomicUsize::new(0),
            })
        }

        fn used(&self) -> usize {
            self.used.load(Ordering::SeqCst)
        }

        fn charge_calls(&self) -> usize {
            self.charge_calls.load(Ordering::SeqCst)
        }

        fn release_calls(&self) -> usize {
            self.release_calls.load(Ordering::SeqCst)
        }
    }

    impl MemoryBudget for TestBudget {
        fn charge(&self, bytes: usize) -> Result<(), MemoryExceeded> {
            self.charge_calls.fetch_add(1, Ordering::SeqCst);
            loop {
                let current = self.used.load(Ordering::SeqCst);
                let next = current.checked_add(bytes).ok_or(MemoryExceeded)?;
                if next > self.cap {
                    return Err(MemoryExceeded);
                }
                if self
                    .used
                    .compare_exchange(current, next, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
                {
                    return Ok(());
                }
            }
        }

        fn release(&self, bytes: usize) {
            self.release_calls.fetch_add(1, Ordering::SeqCst);
            let prev = self.used.fetch_sub(bytes, Ordering::SeqCst);
            assert!(
                prev >= bytes,
                "underflow: released {bytes} with {prev} used"
            );
        }
    }

    #[test]
    fn memory_exceeded_display_and_error() {
        let err = MemoryExceeded;
        assert_eq!(err.to_string(), "memory budget exceeded");
        let copied = err;
        assert_eq!(err, copied);
        let dyn_err: &dyn std::error::Error = &err;
        assert!(dyn_err.source().is_none());
    }

    #[test]
    fn pipe_error_memory_exceeded_display_and_from() {
        let err: PipeError = MemoryExceeded.into();
        assert!(matches!(err, PipeError::MemoryExceeded));
        assert_eq!(err.to_string(), "memory budget exceeded");
        let dyn_err: &dyn std::error::Error = &err;
        assert!(dyn_err.source().is_none());

        let shared = crate::panic::SharedError::new(PipeError::MemoryExceeded).into_pipe_error();
        assert!(matches!(shared, PipeError::MemoryExceeded));
    }

    #[test]
    fn context_sizer_defaults_to_size_of() {
        let budget = TestBudget::new(1024);
        let ctx = MemoryContext::new(budget);

        let u64_sizer = ctx.sizer_for::<u64>();
        assert_eq!(u64_sizer.size_of(&42u64), std::mem::size_of::<u64>());
        assert_eq!(
            u64_sizer.size_of_slice(&[1u64, 2, 3]),
            3 * std::mem::size_of::<u64>()
        );

        let string_sizer = ctx.sizer_for::<String>();
        let s = String::from("hello world");
        assert_eq!(string_sizer.size_of(&s), std::mem::size_of::<String>());
    }

    #[test]
    fn context_custom_sizer_overrides_default() {
        let budget = TestBudget::new(1024);
        let ctx = MemoryContext::new(budget)
            .with_sizer::<String>(|s| std::mem::size_of::<String>() + s.capacity());

        let string_sizer = ctx.sizer_for::<String>();
        let s = String::with_capacity(64);
        assert_eq!(string_sizer.size_of(&s), std::mem::size_of::<String>() + 64);
        assert_eq!(
            string_sizer.size_of_slice(&[String::with_capacity(10), String::with_capacity(20)]),
            2 * std::mem::size_of::<String>() + 30
        );

        let u32_sizer = ctx.sizer_for::<u32>();
        assert_eq!(u32_sizer.size_of(&7u32), std::mem::size_of::<u32>());
    }

    #[test]
    fn context_vec_sizer_sums_elements_and_header() {
        let budget = TestBudget::new(4096);
        let ctx = MemoryContext::new(budget)
            .with_sizer::<String>(|s| std::mem::size_of::<String>() + s.len())
            .with_vec_sizer::<String>()
            .with_vec_sizer::<u32>();

        let vec_str_sizer = ctx.sizer_for::<Vec<String>>();
        let strings = vec![String::from("ab"), String::from("cde")];
        assert_eq!(
            vec_str_sizer.size_of(&strings),
            std::mem::size_of::<Vec<String>>() + 2 * std::mem::size_of::<String>() + 5
        );

        let vec_u32_sizer = ctx.sizer_for::<Vec<u32>>();
        let nums = vec![1u32, 2, 3, 4];
        assert_eq!(
            vec_u32_sizer.size_of(&nums),
            std::mem::size_of::<Vec<u32>>() + 4 * std::mem::size_of::<u32>()
        );
    }

    #[test]
    fn context_pair_sizer_sums_both_elements() {
        let budget = TestBudget::new(4096);
        let ctx = MemoryContext::new(budget)
            .with_sizer::<String>(|s| std::mem::size_of::<String>() + s.len())
            .with_pair_sizer::<String, u64>();

        let pair_sizer = ctx.sizer_for::<(String, u64)>();
        let pair = (String::from("abcd"), 99u64);
        assert_eq!(
            pair_sizer.size_of(&pair),
            std::mem::size_of::<String>() + 4 + std::mem::size_of::<u64>()
        );
    }

    #[test]
    fn context_charge_and_release_forward_to_budget() {
        let budget = TestBudget::new(100);
        let ctx = MemoryContext::new(Arc::clone(&budget) as Arc<dyn MemoryBudget>);

        assert!(ctx.charge(0).is_ok());
        ctx.release(0);
        assert_eq!(budget.charge_calls(), 0);
        assert_eq!(budget.release_calls(), 0);

        assert!(ctx.charge(60).is_ok());
        assert_eq!(budget.used(), 60);
        assert_eq!(ctx.charge(50), Err(MemoryExceeded));
        assert_eq!(budget.used(), 60);

        ctx.release(20);
        assert_eq!(budget.used(), 40);
        assert!(ctx.charge(50).is_ok());
        assert_eq!(budget.used(), 90);

        ctx.release(90);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn charge_guard_tracks_and_releases_on_drop() {
        let budget = TestBudget::new(200);
        let ctx = Arc::new(MemoryContext::new(
            Arc::clone(&budget) as Arc<dyn MemoryBudget>
        ));

        {
            let mut guard = ChargeGuard::new(Some(Arc::clone(&ctx)));
            assert!(guard.is_enabled());
            guard.charge(80).unwrap();
            guard.charge(40).unwrap();
            assert_eq!(guard.charged(), 120);
            assert_eq!(budget.used(), 120);

            guard.release(50);
            assert_eq!(guard.charged(), 70);
            assert_eq!(budget.used(), 70);
        }

        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn charge_guard_cap_failure_preserves_prior_charges() {
        let budget = TestBudget::new(100);
        let ctx = Arc::new(MemoryContext::new(
            Arc::clone(&budget) as Arc<dyn MemoryBudget>
        ));

        {
            let mut guard = ChargeGuard::new(Some(Arc::clone(&ctx)));
            guard.charge(70).unwrap();
            let err = guard.charge(40).unwrap_err();
            assert!(matches!(err, PipeError::MemoryExceeded));
            assert_eq!(guard.charged(), 70);
            assert_eq!(budget.used(), 70);
        }

        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn charge_guard_none_context_is_noop() {
        let mut guard = ChargeGuard::new(None);
        assert!(!guard.is_enabled());
        guard.charge(10_000).unwrap();
        assert_eq!(guard.charged(), 0);
        guard.release(500);
        guard.release_all();
        assert_eq!(guard.charged(), 0);
    }

    #[test]
    fn charge_guard_item_symmetry() {
        let budget = TestBudget::new(256);
        let ctx = Arc::new(
            MemoryContext::new(Arc::clone(&budget) as Arc<dyn MemoryBudget>)
                .with_sizer::<String>(|s| s.len()),
        );
        let sizer = ctx.sizer_for::<String>();

        let mut guard = ChargeGuard::new(Some(Arc::clone(&ctx)));
        let item = guard.charge_item(String::from("hello"), &sizer).unwrap();
        assert_eq!(item.bytes, 5);
        assert_eq!(budget.used(), 5);

        let value = guard.release_item(item);
        assert_eq!(value, "hello");
        assert_eq!(budget.used(), 0);
        assert_eq!(guard.charged(), 0);

        let _held = guard.charge_item(String::from("retained"), &sizer).unwrap();
        assert_eq!(budget.used(), 8);
        drop(guard);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn charged_chunk_into_inner_releases_once() {
        let budget = TestBudget::new(256);
        let ctx = Arc::new(MemoryContext::new(
            Arc::clone(&budget) as Arc<dyn MemoryBudget>
        ));
        let sizer = ctx.sizer_for::<u64>();

        let chunk = ChargedChunk::charge(vec![1u64, 2, 3], Some(Arc::clone(&ctx)), &sizer).unwrap();
        let expected = 3 * std::mem::size_of::<u64>();
        assert_eq!(chunk.bytes(), expected);
        assert_eq!(budget.used(), expected);

        let values = chunk.into_inner();
        assert_eq!(values, vec![1u64, 2, 3]);
        assert_eq!(budget.used(), 0);
        assert_eq!(budget.release_calls(), 1);
    }

    #[test]
    fn charged_chunk_drop_releases_unread_bytes() {
        let budget = TestBudget::new(256);
        let ctx = Arc::new(MemoryContext::new(
            Arc::clone(&budget) as Arc<dyn MemoryBudget>
        ));
        let sizer = ctx.sizer_for::<u64>();

        let chunk = ChargedChunk::charge(vec![10u64, 20], Some(Arc::clone(&ctx)), &sizer).unwrap();
        assert_eq!(budget.used(), 2 * std::mem::size_of::<u64>());

        drop(chunk);
        assert_eq!(budget.used(), 0);
        assert_eq!(budget.release_calls(), 1);
    }

    #[test]
    fn charged_chunk_exceeding_cap_fails_without_leak() {
        let budget = TestBudget::new(10);
        let ctx = Arc::new(MemoryContext::new(
            Arc::clone(&budget) as Arc<dyn MemoryBudget>
        ));
        let sizer = ctx.sizer_for::<u64>();

        let res = ChargedChunk::charge(vec![1u64, 2], Some(Arc::clone(&ctx)), &sizer);
        assert!(matches!(res, Err(PipeError::MemoryExceeded)));
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn charged_chunk_none_context_skips_budget() {
        let budget = TestBudget::new(0);
        let ctx = MemoryContext::new(Arc::clone(&budget) as Arc<dyn MemoryBudget>);
        let sizer = ctx.sizer_for::<u64>();

        let chunk = ChargedChunk::charge(vec![1u64, 2, 3], None, &sizer).unwrap();
        assert_eq!(chunk.bytes(), 0);
        assert_eq!(chunk.into_inner(), vec![1u64, 2, 3]);
        assert_eq!(budget.charge_calls(), 0);
        assert_eq!(budget.release_calls(), 0);
    }
}
