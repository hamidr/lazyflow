---
id: ADR-007
title: Shared Operator Memory Budgets in Pull Pipelines
status: implementing
date: 2026-12-07
status_date: 2026-12-07
summary: Propagate an optional shared MemoryBudget through PlanNode so buffering operators charge and release heap bytes
depends_on: [ADR-006]
supersedes: []
superseded_by: []
---

# ADR-007: Shared Operator Memory Budgets in Pull Pipelines

## Context

`lazyflow` pipelines run on an iterative `PlanNode` graph and heap-stack
trampoline (`ADR-006-trampoline-pull-execution`, `src/trampoline.rs:42-156`),
which bounds OS stack depth, and `MeterStats` (`src/meter.rs:19-30`) reports
element and chunk counts. Neither bounds heap memory held inside buffering
operators.

Several core operators retain elements across pulls in internal queues, sets,
heaps, or bounded channels:

- `chunks` (`src/pipeline/operators.rs:394`, `src/pipeline/pull_ops.rs:1362`),
  `sliding_window` (`src/pipeline/operators.rs:407-420`,
  `src/pipeline/pull_ops.rs:484`), and `chunks_timeout`
  (`src/pipeline/time.rs:112-120`) accumulate up to `N` elements before
  emitting.
- `zip` (`src/pull.rs:912-916`) and `interleave`
  (`src/pipeline/pull_ops.rs:158`) buffer unmatched elements in per-side
  `VecDeque` queues when upstream chunk sizes differ.
- `flat_map` (`src/pull.rs:537-541`), `eval_flat_map`
  (`src/pipeline/pull_ops.rs:1684-1688`), `flatten`
  (`src/pipeline/pull_ops.rs:402-405`), and `throttle`
  (`src/pipeline/pull_ops.rs:319-322`) hold pending upstream elements in
  `VecDeque` queues while draining inner streams or waiting on timers.
- `prefetch`, `merge`, `broadcast`, `broadcast_through`, `partition`,
  `par_join`, `par_join_unbounded`
  (`src/pipeline/concurrency.rs:47-58,64-94,113,186,222,265-355`,
  `src/pipeline/pull_ops.rs:728`), `switch_map`
  (`src/pipeline/operators.rs:192-240`), `debounce`
  (`src/pipeline/time.rs:45-104`), and `par_eval_map` /
  `par_eval_map_unordered` (`src/pipeline/async_ops.rs:179-294`) hold in-flight
  elements or chunks in `mpsc` channels and task windows.
- `collect` (`src/pipeline/terminals.rs:11-23`), `fold_collect` /
  `try_fold_collect` (`src/pipeline/operators.rs:581-606`,
  `src/pipeline/pull_ops.rs:2453`), `top_n` (`src/pipeline/operators.rs:617-632`,
  `src/pipeline/pull_ops.rs:2385`), `distinct` / `distinct_by`
  (`src/pipeline/operators.rs:502-536`), `group_adjacent_by`
  (`src/pipeline/operators.rs:546-562`, `src/pipeline/pull_ops.rs:854`), and
  `fixpoint` (`src/pipeline/fixpoint.rs:109-157`) retain elements, keys, or
  round segments until a group, round, or stream completes.

Multi-tenant embedders (such as `klisp-lazyflow` inside a query engine) run
multiple concurrent `Pipe<B>` instances under one shared memory arena. Without
a budget hook in `lazyflow`, a stream can overshoot the host arena inside
`chunks`, `zip`, `fold_collect`, or `merge` even when per-element callbacks are
budgeted.

## Decision

Add opt-in, zero-overhead shared memory accounting propagated through
`PlanNode` materialization without changing `Pipe<B>`'s `B: Send + 'static`
trait bound:

1. **Budget trait and error variant (`src/budget.rs`, `src/pull.rs`).**
   - Expose `pub struct MemoryExceeded;` and
     `pub trait MemoryBudget: Send + Sync { fn charge(&self, bytes: usize) -> Result<(), MemoryExceeded>; fn release(&self, bytes: usize); }`.
   - Add a dedicated `PipeError::MemoryExceeded` variant (matching
     `PipeError::Timeout` and `PipeError::Closed` in `src/pull.rs:27-42`),
     shipped as `0.15.0`.
2. **Type-indexed element sizing (`MemoryContext`).**
   - Because `Pipe<A>` changes element types across `map`, `zip`, and `chunks`,
     a single root `Fn(&B) -> usize` cannot measure upstream buffered types.
   - Wrap `Arc<dyn MemoryBudget>` in a `MemoryContext` that holds an optional
     `TypeId`-indexed map of sizer functions registered via
     `.with_sizer::<T>(|v: &T| ...)`, defaulting to `std::mem::size_of::<T>()`
     for unregistered types.
   - Because Rust without specialization cannot inspect `U = Vec<T>` or
     `U = (A, B)` inside a generic `sizer_for::<U>()` lookup, provide explicit
     composite registration helpers (`.with_vec_sizer::<T>()` and
     `.with_pair_sizer::<A, B>()`) for pipelines that pass `Vec<T>` or `(A, B)`
     into downstream buffering operators. Operators that statically hold `A`
     and `B` separately (`chunks`, `sliding_window`, `zip`) resolve
     `sizer_for::<A>()` / `sizer_for::<B>()` directly.
   - Resolve `MemoryContext::sizer_for::<T>()` once at `PlanNode::materialize`
     time and store the resolved sizer on the operator, avoiding per-chunk
     `HashMap` lookups inside hot pull loops.
3. **Attachment and propagation via `PlanNode::materialize` (`src/trampoline.rs`, `src/pipeline/mod.rs`).**
   - Expose `Pipe::with_memory_budget(self, ctx: Arc<MemoryContext>) -> Self`,
     implemented as a `PlanNode::WithBudget { upstream, ctx }` scope node.
     Attach it at the outermost point before execution so top-down
     `PlanNode::materialize` propagates the active `Option<&Arc<MemoryContext>>`
     to all upstream nodes (just like `.timeout()`). Push a `BuildTask::PopBudget`
     sentinel on the iterative worklist before visiting `upstream` so a budget
     scope on one branch of a `Binary` or `Nary` node never leaks into sibling
     branches.
   - If an inner `PlanNode::WithBudget` is encountered while an outer budget is
     already active, the outer budget wins (ignoring the inner override) so a
     sub-pipeline cannot escape a multi-tenant host arena cap by attaching an
     unlimited budget.
   - Wire `PlanNode::WithBudget` into `PlanNode::take_children`
     (`src/trampoline.rs:108-128`) to preserve iterative O(1)-stack drop from
     `ADR-006`.
   - Pass a small `MaterializeCtx` (holding `budget: Option<&Arc<MemoryContext>>`)
     through `PlanNode::materialize` and the four factory types (`LeafFactory`,
     `UnaryFactory`, `BinaryFactory`, `NaryFactory`). Keep existing
     `Pipe::from_leaf` / `from_unary` / `from_binary` / `from_nary` as thin
     defaults that ignore `MaterializeCtx`, and add `from_*_with_ctx` for
     budgeted and inner-materializing operators so non-buffering call sites
     remain untouched.
   - Carry the root `Option<Arc<MemoryContext>>` on `PullDriver` so terminal
     operations (`collect`) participate in the same budget.
   - Propagate `ctx` into every dynamic inner-pipe materialization site:
     `PullFlatMap` (`src/pull.rs:569`), `PullFlatten`
     (`src/pipeline/pull_ops.rs:426`), `PullEvalFlatMap`
     (`src/pipeline/pull_ops.rs:1752`), `PullBracket`
     (`src/pipeline/pull_ops.rs:107`), `PullHandleErrorWith`
     (`src/pipeline/pull_ops.rs:2059`), `PullRetry`
     (`src/pipeline/pull_ops.rs:2108,2121`), `PullFixpoint`
     (`src/pipeline/fixpoint.rs:157`), `switch_map`
     (`src/pipeline/operators.rs:223`), `par_join`
     (`src/pipeline/concurrency.rs:292`), and `par_join_unbounded`
     (`src/pipeline/concurrency.rs:344`).
   - When `ctx` is `None`, operators skip sizing and charging completely.
4. **RAII buffer accounting and phased rollout.**
   - Introduce crate-private `ChargeGuard` (holding
     `Option<Arc<MemoryContext>>` and `charged: usize`, releasing all remaining
     bytes in `Drop`) plus `Charged<T>` / `ChargedChunk<B>` wrappers that pair
     each retained item or chunk with its charged byte count. Pairing the exact
     charged count guarantees charge/release symmetry even if a sizer is
     approximate or container capacity changes, and avoids recomputing
     `size_of` on emit. Charge retained element bytes only (not container
     backing-table capacity growth) in Phases 1 and 2 to keep `ChargeGuard`
     exact and simple; revisit backing-table overhead only if profiling shows
     empty-slot growth matters.
   - Promote `distinct` and `distinct_by` from infallible `scan` closures to
     dedicated fallible `StepOperator`s so they can return
     `PipeError::MemoryExceeded`.
   - **Phase 1 (pull-only operators and `collect`)**: `chunks`,
     `sliding_window`, `zip`, `interleave`, `flat_map`, `eval_flat_map`,
     `flatten`, `throttle`, `collect`, `fold_collect` / `try_fold_collect`,
     `top_n`, `distinct` / `distinct_by`, `group_adjacent_by`, and `fixpoint`.
     `collect` charges as chunks accumulate and releases on return (when
     ownership of the `Vec<B>` transfers to the caller) as well as on error or
     cancellation.
   - **Phase 2 (channel-backed operators)**: `prefetch`, `merge`, `broadcast` /
     `broadcast_through` / `partition`, `chunks_timeout`, `debounce`,
     `switch_map`, `par_eval_map`, `par_eval_map_unordered`, `par_join`, and
     `par_join_unbounded`, using `ChargedChunk<B>` so producers charge before
     `tx.send(...)` and consumers release after `rx.recv(...)` (or `Drop`
     releases automatically if the channel closes with unread items).

### Rejected alternatives

- **Adding a `HeapSize` trait bound to `Pipe<B>` combinators**: breaks every
  existing caller using custom element structs that do not implement
  `HeapSize`.
- **Adding separate `*_budgeted` operator variants (`chunks_budgeted`,
  `zip_budgeted`)**: doubles the combinator surface and fails to cover
  pipelines constructed by generic helper code.
- **Charging only element counts via `MeterStats`**: cannot enforce byte caps
  when elements have variable heap sizes (strings, maps, nested lists).
- **Wrapping `MemoryExceeded` in `PipeError::Custom`**: avoids a minor bump
  but breaks consistency with `PipeError::Timeout` and `PipeError::Closed` in
  a pre-1.0 crate (`0.14.5`).

## Consequences

- Existing `Pipe<B>` callers keep identical type bounds and pay only a single
  `Option::is_some()` check per chunk when no budget is attached.
- Embedders sharing one `MemoryBudget` across concurrent pipelines bound both
  buffering operators and `collect` against one live arena, with guaranteed
  release on completion, error, cancellation, or drop.
- Adding `PipeError::MemoryExceeded` is a minor-version breaking change for
  exhaustive `match` arms on `PipeError` (requiring a `0.15.0` release).
- Unregistered heap-owning element types (and unregistered composite types such
  as `Vec<T>` or `(A, B)` flowing into downstream buffers) fall back to shallow
  `size_of::<T>()` until the caller registers a sizer.
- In `par_join` and `par_join_unbounded`, inner worker tasks are spawned without
  tracked `AbortHandle`s (`src/pipeline/concurrency.rs:290,342`), so bytes held
  by in-flight workers release asynchronously when those workers observe
  channel closure and exit rather than synchronously on consumer drop.

## Measurement plan

Run from `/Users/hamid/Src/lazyflow`. A `cargo test <filter>` gate passes only
if it runs at least one test.

- **Phase 1 unit and RAII release**: `cargo test memory_budget` verifies
  `chunks`, `sliding_window`, `zip`, `interleave`, `flat_map`, `eval_flat_map`,
  `flatten`, `throttle`, `collect`, `fold_collect`, `top_n`, `distinct`,
  `distinct_by`, `group_adjacent_by`, and `fixpoint` return
  `PipeError::MemoryExceeded` when the cap is exceeded and release charged
  bytes back to `0` on normal completion, error, cancellation, and early `take`
  drop.
- **Phase 2 channel-backed operators**: `cargo test memory_budget_channels`
  verifies `prefetch`, `merge`, `broadcast`, `partition`, `chunks_timeout`,
  `debounce`, `switch_map`, `par_eval_map`, `par_eval_map_unordered`,
  `par_join`, and `par_join_unbounded` enforce the cap across channel
  boundaries and release unread `ChargedChunk`s when the consumer drops early.
- **Concurrent shared arena and chaos check**:
  `cargo test memory_budget_concurrent` runs multiple concurrent pipes sharing
  one atomic `MemoryBudget` under randomized early `take`, cancellation, and
  tight caps, asserting peak charged bytes never exceed the cap and final
  charged bytes return to `0` once tasks settle.
- **No-budget regression check**: `cargo test --all-targets` passes with zero
  regressions in existing pipeline, trampoline, and cancellation suites.
- **Static checks**: `scripts/gate.sh` (fmt, clippy, tests, rustdoc with all
  features) passes cleanly.

## Tasks

- [x] T1 Add `src/budget.rs` (`MemoryExceeded`, `MemoryBudget`, `MemoryContext` with `.with_sizer`, `.with_vec_sizer`, `.with_pair_sizer`, `sizer_for`, `ChargeGuard`, `Charged<T>`, `ChargedChunk<B>`) and `PipeError::MemoryExceeded`
- [x] T2 Add `PlanNode::WithBudget` (outer-wins, `BuildTask::PopBudget`, `take_children`), `MaterializeCtx`, `Pipe::with_memory_budget`, `PullDriver` root budget, and propagate `ctx` through all 10 dynamic inner-pipe materialization sites (after: T1)
- [x] T3 Budget Phase 1 pull-only queue operators (`chunks`, `sliding_window`, `zip`, `interleave`, `flat_map`, `eval_flat_map`, `flatten`, `throttle`) with `ChargeGuard` / `Charged<T>` and RAII tests (after: T2)
- [x] T4 Budget Phase 1 accumulating/blocking operators (`collect`, `fold_collect` / `try_fold_collect`, `top_n`, `group_adjacent_by`, `fixpoint`) and promote `distinct` / `distinct_by` to fallible `StepOperator`s with RAII tests (after: T2)
- [x] T5 Budget Phase 2 channel-backed operators (`prefetch`, `merge`, `broadcast` / `broadcast_through` / `partition`, `chunks_timeout`, `debounce`, `switch_map`, `par_eval_map`, `par_eval_map_unordered`, `par_join`, `par_join_unbounded`) with `ChargedChunk<B>` and channel RAII tests (after: T2)
- [ ] T6 Add concurrent shared-arena chaos tests (`memory_budget_concurrent`) and update public rustdoc / guide docs for memory budgets (after: T3, T4, T5)
- [x] G1 Phase 1 unit and RAII release: `cargo test memory_budget` runs at least one test and passes (after: T3, T4)
- [ ] G2 Phase 2 channel-backed operators: `cargo test memory_budget_channels` runs at least one test and passes (after: T5)
- [ ] G3 Concurrent shared arena and chaos check: `cargo test memory_budget_concurrent` runs at least one test and passes (after: T6)
- [ ] G4 No-budget regression check: `cargo test --all-targets` passes cleanly (after: T6)
- [ ] G5 Static checks and full CI gate: `scripts/gate.sh` passes cleanly (after: G1, G2, G3, G4)
