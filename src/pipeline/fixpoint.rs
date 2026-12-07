//! Semi-naive fixpoint iteration.
//!
//! A recursive definition (a transitive closure, a reachability set, a
//! recursive query) is a seed plus a step that derives more items from
//! the items found so far. Re-running the step over everything each
//! round repeats all earlier work; semi-naive iteration feeds each round
//! only the items first found in the round before (the delta), and lets
//! the step read the whole set found so far when it joins against it.

use std::collections::HashSet;
use std::hash::{BuildHasher, Hash};
use std::sync::Arc;

use super::Pipe;
use crate::budget::{ChargeGuard, MemoryContext, Sizer};
use crate::trampoline::{StepAction, StepInput, StepOperator, pack_chunk, unpack_chunk};

/// What one round of [`Pipe::fixpoint`] reads.
pub struct Round<B> {
    number: usize,
    /// The newest segment, the delta, linked back through every earlier
    /// round's. Rounds share the links, so starting one costs a pointer
    /// however many rounds came before, not a copy of the list.
    newest: Arc<Segment<B>>,
}

/// The items one round found first, and the segment of the round before.
struct Segment<B> {
    items: Arc<[B]>,
    earlier: Option<Arc<Segment<B>>>,
}

impl<B> Drop for Segment<B> {
    /// Unlinks the chain in a loop: the derived drop would recurse once per
    /// round and overflow the stack on a long fixpoint.
    fn drop(&mut self) {
        let mut next = self.earlier.take();
        while let Some(segment) = next {
            match Arc::try_unwrap(segment) {
                Ok(mut inner) => next = inner.earlier.take(),
                Err(_) => break,
            }
        }
    }
}

impl<B> Round<B> {
    /// 1 for the round that reads the seed, then 2, 3, ...
    pub fn number(&self) -> usize {
        self.number
    }

    /// The items first found in the previous round (the seed, in round 1).
    pub fn delta(&self) -> &[B] {
        &self.newest.items
    }

    /// Every item found so far, the delta included, each once, the earliest
    /// round's first.
    pub fn full(&self) -> impl Iterator<Item = &B> {
        let mut segments = Vec::new();
        let mut at = Some(&*self.newest);
        while let Some(segment) = at {
            segments.push(&segment.items[..]);
            at = segment.earlier.as_deref();
        }
        segments.into_iter().rev().flatten()
    }
}

type Step<B> = Arc<dyn Fn(Round<B>) -> Pipe<B> + Send + Sync>;

impl<B: Clone + Eq + Hash + Send + Sync + 'static> Pipe<B> {
    /// Iterate `step` from this pipe's items until a round finds nothing
    /// new, emitting each distinct item once, as soon as it is found.
    ///
    /// Round 1 reads the seed (this pipe, deduplicated) as its delta;
    /// each later round reads the items first found by the round before.
    /// An item the step yields again is dropped, which is what makes a
    /// cyclic definition terminate. A step that keeps inventing new items
    /// never terminates: bound it with [`fixpoint_bounded`](Self::fixpoint_bounded)
    /// or a cancel token.
    ///
    /// ```ignore
    /// // Reachability from node 0.
    /// let reach = Pipe::once(0).fixpoint(|round| {
    ///     Pipe::from_iter(round.delta().iter().flat_map(|n| neighbours(*n)).collect::<Vec<_>>())
    /// });
    /// ```
    pub fn fixpoint(self, step: impl Fn(Round<B>) -> Pipe<B> + Send + Sync + 'static) -> Self {
        self.fixpoint_with_hasher::<std::collections::hash_map::RandomState>(None, step)
    }

    /// [`fixpoint`](Self::fixpoint) that stops after `max_rounds` rounds
    /// even if the last one found something new. The seed is not a round:
    /// `max_rounds == 0` emits the seed alone.
    pub fn fixpoint_bounded(
        self,
        max_rounds: usize,
        step: impl Fn(Round<B>) -> Pipe<B> + Send + Sync + 'static,
    ) -> Self {
        self.fixpoint_with_hasher::<std::collections::hash_map::RandomState>(Some(max_rounds), step)
    }

    /// [`fixpoint`](Self::fixpoint) deduplicating through `S`, stopping
    /// after `max_rounds` rounds when it is `Some`. Every item found is
    /// hashed once, so on large or cheap-to-compare items the hasher can
    /// dominate; a caller that does not need SipHash's resistance to
    /// adversarial keys can pass a faster one.
    pub fn fixpoint_with_hasher<S>(
        self,
        max_rounds: Option<usize>,
        step: impl Fn(Round<B>) -> Pipe<B> + Send + Sync + 'static,
    ) -> Self
    where
        S: BuildHasher + Default + Send + 'static,
    {
        let step: Step<B> = Arc::new(step);
        Self::from_unary_with_ctx(self.plan, move |seed, mctx| {
            Box::new(PullFixpoint::<B, S>::new(
                seed,
                Arc::clone(&step),
                max_rounds,
                mctx.budget_cloned(),
            ))
        })
    }
}

struct PullFixpoint<B: Send + 'static, S> {
    current: Option<Box<dyn StepOperator>>,
    step: Step<B>,
    max_rounds: Option<usize>,
    rounds_run: usize,
    seen: HashSet<B, S>,
    newest: Option<Arc<Segment<B>>>,
    found: Vec<B>,
    guard: ChargeGuard,
    sizer: Sizer<B>,
}

impl<B: Clone + Eq + Hash + Send + Sync + 'static, S: BuildHasher + Default> PullFixpoint<B, S> {
    fn new(
        seed: Box<dyn StepOperator>,
        step: Step<B>,
        max_rounds: Option<usize>,
        budget: Option<Arc<MemoryContext>>,
    ) -> Self {
        let sizer = budget
            .as_ref()
            .map(|ctx| ctx.sizer_for::<B>())
            .unwrap_or(Sizer::SizeOf);
        Self {
            current: Some(seed),
            step,
            max_rounds,
            rounds_run: 0,
            seen: HashSet::<B, S>::default(),
            newest: None,
            found: Vec::new(),
            guard: ChargeGuard::new(budget),
            sizer,
        }
    }
}

impl<B: Clone + Eq + Hash + Send + Sync + 'static, S: BuildHasher> PullFixpoint<B, S> {
    fn clear_retained(&mut self) {
        self.seen.clear();
        self.found.clear();
        self.newest = None;
        self.guard.release_all();
    }

    fn next_round(&mut self) -> Option<Box<dyn StepOperator>> {
        if self.found.is_empty() || self.max_rounds.is_some_and(|m| self.rounds_run >= m) {
            return None;
        }
        let newest = Arc::new(Segment {
            items: std::mem::take(&mut self.found).into(),
            earlier: self.newest.take(),
        });
        self.newest = Some(newest.clone());
        self.rounds_run += 1;
        let round = Round {
            number: self.rounds_run,
            newest,
        };
        Some((self.step)(round).into_step_with_budget(self.guard.context_cloned()))
    }
}

impl<B, S> StepOperator for PullFixpoint<B, S>
where
    B: Clone + Eq + Hash + Send + Sync + 'static,
    S: BuildHasher + Send,
{
    fn step(&mut self, input: StepInput) -> StepAction {
        match input {
            StepInput::Start => match self.current.take() {
                Some(cur) => StepAction::PushSub(cur),
                None => StepAction::Emit(None),
            },
            StepInput::SubChunk(chunk, cur) => {
                let items = unpack_chunk::<B>(chunk);
                let mut new = Vec::new();
                if self.guard.is_enabled() {
                    for item in items {
                        if !self.seen.contains(&item) {
                            let retained_bytes = self.sizer.size_of(&item).saturating_mul(2);
                            if let Err(e) = self.guard.charge(retained_bytes) {
                                self.clear_retained();
                                return StepAction::Fail(e);
                            }
                            self.seen.insert(item.clone());
                            self.found.push(item.clone());
                            new.push(item);
                        }
                    }
                } else {
                    for item in items {
                        if self.seen.insert(item.clone()) {
                            self.found.push(item.clone());
                            new.push(item);
                        }
                    }
                }
                if new.is_empty() {
                    StepAction::PushSub(cur)
                } else {
                    self.current = Some(cur);
                    StepAction::Emit(Some(pack_chunk(new)))
                }
            }
            StepInput::Chunk(None) => match self.next_round() {
                Some(next) => StepAction::PushSub(next),
                None => {
                    self.clear_retained();
                    StepAction::Emit(None)
                }
            },
            StepInput::Error(e) => {
                self.clear_retained();
                StepAction::Fail(e)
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
