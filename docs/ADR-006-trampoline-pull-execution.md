---
id: ADR-006
title: Trampoline Pull Execution and Iterative Pipeline Graph
status: implementing
date: 2026-12-01
status_date: 2026-12-01
summary: Replace recursive pull futures and closure factories with an iterative plan graph and heap-stack trampoline
depends_on: [ADR-005]
supersedes: []
superseded_by: []
---

# ADR-006: Trampoline Pull Execution and Iterative Pipeline Graph

## Context

`Pipe<B>` (`src/pipeline/mod.rs:65`) is currently a single closure
`Arc<dyn Fn() -> Box<dyn PullOperator<B>> + Send + Sync>`. Every combinator
wraps the upstream factory in a new closure, and every pull operator
(`src/pull.rs`, `src/pipeline/pull_ops.rs`) wraps its child
`Box<dyn PullOperator<A>>` and implements `PullOperator::next_chunk` by
`.await`ing `pull_next(&mut *self.child)`.

This couples pipeline depth to the OS thread stack in three places:

1. **Materialization and blueprint drop:** calling `(self.factory)()` and
   dropping a `Pipe<B>` recurse once per combinator through the nested
   `Arc<dyn Fn()>` closures.
2. **Pull polling:** polling a chain of N operators (or N nested `flat_map`s,
   `zip`s, or `chain`s) recurses N frames deep through nested
   `Pin<Box<dyn Future>>` `poll` calls.
3. **Operator teardown:** dropping the root `Box<dyn PullOperator<B>>`
   recursively drops `child`, `current_sub`, `left`, and `right`.

Downstream embedders (such as `klisp-lazyflow`) cannot bound this cleanly:
stack frame sizes vary by operator, target, and debug/release profile, forcing
embedders to hardcode fragile, platform-calibrated operator-depth caps.

## Decision

Keep the public `Pipe<B>` API and the public `PullOperator<B>` trait for
external sources unchanged, and eliminate internal OS-stack recursion across
construction, polling, and drop:

1. **Iterative blueprint graph (`PlanNode`).** Replace `Pipe<B>`'s nested
   factory closure with a typed handle over an `Arc<PlanNode>` enum (leaf
   sources, unary stages, `FlatMap`, `Zip`, `Chain`, `Interleave`, async/spawn
   boundaries). `Pipe::into_pull` materializes a `PlanNode` DAG iteratively
   with an explicit `Vec` worklist. `PlanNode::drop` drains sole-owned
   children iteratively.
2. **Chunk-level type erasure (`AnyChunk`).** Internal operators operate on
   `type AnyChunk = Box<dyn Any + Send>` holding `Vec<T>`, downcasting once
   per chunk rather than per element. External `PullOperator<B>` sources are
   adapted at the leaf boundary.
3. **Heap-stack trampoline (`PullDriver`).** Internal operators implement a
   crate-private `StepOperator` trait whose `step(&mut self, input)` returns a
   `StepAction`:
   - `PullChild(slot)` to push a child `StepOperator` onto the driver's heap
     `Vec<Frame>` stack and resume the parent when it yields;
   - `PushSub(op)` (used by `PullFlatMap`, `PullFlatten`, `PullChain`,
     `PullHandleError`, `PullRetry`, and `PullBracket`) to push a dynamically
     produced sub-pipe onto the same heap stack with pop-on-EOF;
   - `Await(fut)` for genuinely async leaves and boundaries (external
     `PullOperator::next_chunk`, `PullEvalMap`, `PullEvalFilter`,
     `PullEvalTap`, `PullThrottle`, channels), awaited at O(1) OS stack depth
     in the driver loop;
   - `Emit(Option<AnyChunk>)` or `Fail(PipeError)` to pop and deliver a result
     to the caller frame.
   Accumulating operators (`PullFoldCollect`, `PullTopN`) pull chunks through
   `PullChild` in a state-machine loop instead of calling `collect_all`.
4. **Driver-managed scoped async guards (`PullTimeout`, `PullConcurrently`).**
   When a `PullTimeout` or `PullConcurrently` frame sits on the heap stack, it
   registers its deadline (`Instant`) or `bg_error` watch on `PullDriver`.
   Whenever the driver awaits a leaf `Await(fut)`, it races `fut` against the
   earliest active deadline and active watches; if a guard trips, the driver
   unwinds all frames above that guard (LIFO) and delivers `PipeError::Timeout`
   or the background error to it.
5. **Direct root driving (`Pipe::into_driver`).** Internal terminals and drain
   loops (`terminals.rs`, `stream.rs`, `io.rs`, `concurrency.rs`) drive
   `PullDriver<B>::next_chunk()` directly without a root `Box::pin` per chunk,
   while `PullDriver<B>` also implements `PullOperator<B>` for boundaries that
   expect a trait object.
6. **Centralized cooperative budget (ADR-005).** `PullDriver` calls
   `tokio::task::coop::consume_budget().await` in its single trampoline loop,
   replacing scattered `pull_next` calls across internal pull operators while
   preserving ADR-005's fairness guarantees.
7. **Iterative operator drop.** `PullDriver::drop` pops frames LIFO from its
   heap stack and drains each frame's owned child `StepOperator`s through an
   explicit `Vec` worklist, so dropping a deep chain uses O(1) OS stack.
   `PullBracket::release`, `PullOnFinalize::finalizer`, and
   `GuardedPull::_guards` are all synchronous (`src/pipeline/pull_ops.rs:22,
   677, 707`), and LIFO unwinding ensures inner children drop before their
   enclosing `PullBracket` releases its resource.
8. **Single cutover.** Convert all internal pull operators to `PlanNode` and
   `StepOperator` directly and delete the old recursive internal
   `PullOperator` implementations in one cutover, with no temporary legacy
   bridge.

### Rejected alternatives

- **Growable stacks (`stacker`) or remaining-stack guards (`psm`):** adds a
  platform-specific low-level dependency and still relies on native stack
  layout rather than removing recursion.
- **Embedder-side depth caps (the current `klisp` workaround):** couples
  correctness to debug frame sizes on one target/rustc version and breaks
  silently when frames grow.
- **Spawning a tokio task per operator:** turns every synchronous stage into
  channel/task overhead and degrades throughput by orders of magnitude.
- **Fusing only stateless linear stages:** already done in `klisp-lazyflow`
  for `map`/`filter`/`filter_map`, but leaves stateful stages (`take`, `drop`,
  `scan`), `zip`, `chain`, and nested `flat_map` recursive.
- **Sub-driver `Await` boundary for `PullTimeout` and `PullConcurrently`:**
  simpler driver loop, but N nested `timeout` or `concurrently` combinators
  still recurse N frames on the OS stack.
- **Wrapping `PullDriver<B>` only behind `Box<dyn PullOperator<B>>`:** keeps
  a per-chunk `Box::pin` allocation at the root even after internal operators
  stop boxing futures.
- **Incremental migration via a temporary `LegacyPull` adapter:** avoids a
  large single diff, but adds temporary bridging code that must be maintained
  and deleted.

## Consequences

- Deep linear chains, nested `zip`/`chain`, and recursively nested `flat_map`
  pipes build, pull, and drop in O(1) OS stack depth, independent of target,
  rustc version, or debug vs release profile.
- Embedders can drop platform-calibrated `MAX_PIPE_DEPTH` caps for `lazyflow`
  chains and rely on standard heap/fuel limits instead.
- Internal operators move from `async move` `PullOperator` impls to explicit
  small state machines (`StepOperator`); this adds boilerplate in `src/pull.rs`
  and `src/pipeline/pull_ops.rs` and one `Any` downcast per chunk (amortized
  over chunk size).
- **Caller-closure boundary:** if a user closure inside `eval_map` or
  `for_each` recursively calls `Pipe::collect().await` on its own async stack,
  that recursion happens in the caller's future, not in `lazyflow`'s pull
  stack; callers that allow arbitrary user-code terminal recursion must bound
  or trampoline that edge themselves.

## Measurement plan

- **G1 (Deep linear chain on small stack):** `cargo test trampoline_deep_linear_10000_on_256k_stack`
  builds, collects, and drops a 10,000-stage mixed chain (`map`, `filter`,
  `take`, `drop`, `scan`, `enumerate`) on a 256 KiB thread in debug mode
  without overflowing.
- **G2 (Deep nested `zip` and `chain` on small stack):** `cargo test trampoline_deep_zip_and_chain_2000_on_256k_stack`
  builds, collects, and drops 2,000 nested `zip` and 2,000 nested `chain`
  combinators on a 256 KiB thread in debug mode.
- **G3 (Deep nested `flat_map` on small stack):** `cargo test trampoline_deep_flat_map_2000_on_256k_stack`
  runs a 2,000-level recursive `flat_map` on a 256 KiB thread in debug mode.
- **G4 (ADR-005 fairness preserved):** `cargo test` passes all existing
  cooperative-budget tests and the full `scripts/gate.sh` suite.
- **G5 (No throughput cliff):** benchmark `from_iter -> map -> filter -> collect`
  over 1M elements (chunked) before and after; regression is within 10% (or
  faster due to removing per-stage boxed futures).
  - Measured on macOS 27.2.1 (Darwin 27.2.0 arm64), `rustc 1.99.0 (b940084d7 2026-09-28)`,
    `cargo bench --bench operators -- "from_iter -> map -> filter -> collect \(1M\)"`:
    - Baseline (`df6be47`, pre-ADR-006): `1.4355 ms` (`[1.4307 ms, 1.4406 ms]`)
    - Trampoline before tuning (`b71ac3e`): `1.7265 ms` (`[1.7064 ms, 1.7502 ms]`, `+20.3%` vs baseline)
    - Trampoline after tuning (`step_sync` loop extraction, `COOP_STEP_INTERVAL = 6`, boxed `Frame::guard`, in-place `PullFilter` downcast): `1.5234 ms` (`[1.5150 ms, 1.5333 ms]`, `+6.1%` vs baseline, within 10% G5 budget)

## Tasks

- [x] T1 Core trampoline engine (`PlanNode`, `AnyChunk`, `StepOperator`, `PullDriver` with scoped async guards, centralized ADR-005 budget, `PullOperator` impl, and iterative drop) with unit tests
- [x] T2 Single cutover of `Pipe<B>`, all internal pull operators, and direct `Pipe::into_driver()` terminals/drains; delete old recursive internal `PullOperator` impls; TDD red->green tests for G1, G2, G3 and nested timeout/concurrently guards (after: T1)
- [x] T3 Benchmark `from_iter -> map -> filter -> collect` over 1M elements against parent baseline, tune if regression exceeds 10%, and record figures in ADR-006 (after: T2)
- [x] G1 `cargo test trampoline_deep_linear_10000_on_256k_stack` passes on a 256 KiB thread in debug mode (after: T2)
- [x] G2 `cargo test trampoline_deep_zip_and_chain_2000_on_256k_stack` passes on a 256 KiB thread in debug mode (after: T2)
- [x] G3 `cargo test trampoline_deep_flat_map_2000_on_256k_stack` passes on a 256 KiB thread in debug mode (after: T2)
- [x] G4 `scripts/gate.sh` passes including all ADR-005 cooperative-budget tests (after: T2, T3)
- [x] G5 1M-element `from_iter -> map -> filter -> collect` benchmark within 10% of baseline or faster (after: T3)
