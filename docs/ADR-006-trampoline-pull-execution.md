---
id: ADR-006
title: Trampoline Pull Execution and Iterative Pipeline Graph
status: proposed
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
   - `PushSub(op)` (used by `PullFlatMap`, `PullFlatten`, `PullChain`) to push
     a dynamically produced sub-pipe onto the same heap stack with pop-on-EOF;
   - `Await(fut)` for genuinely async leaves and boundaries (external
     `PullOperator::next_chunk`, `PullEvalMap`, `PullTimeout`, channels),
     awaited at O(1) OS stack depth in the driver loop;
   - `Emit(Option<AnyChunk>)` or `Fail(PipeError)` to pop and deliver a result
     to the caller frame.
4. **Centralized cooperative budget (ADR-005).** `PullDriver` calls
   `tokio::task::coop::consume_budget().await` in its single trampoline loop,
   replacing scattered `pull_next` calls across internal pull operators while
   preserving ADR-005's fairness guarantees.
5. **Iterative operator drop.** `PullDriver::drop` pops frames from its heap
   stack and drains each frame's owned child `StepOperator`s through an
   explicit `Vec` worklist, so dropping a deep chain uses O(1) OS stack.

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

## Open questions

1. **Finalizer unwinding (`PullBracket`, `PullOnFinalize`, `GuardedPull`):**
   when `PullDriver` is dropped mid-stream or hits `Fail`, must finalizers run
   in strict LIFO frame order, and do any finalizers need `.await` on drop?
2. **`PullOperator` trait compatibility:** should `Pipe::into_pull` still
   return `Box<dyn PullOperator<B>>` (wrapping `PullDriver<B>` at the root)
   so terminals and `stream.rs` stay unchanged, or should terminals drive
   `PullDriver<B>` directly?
3. **Concurrent `PullZip`:** `PullZip` currently pulls left then right; does
   any operator require polling two child `StepOperator`s concurrently inside
   one driver, or do all concurrent combinators (`merge`, `concurrently`)
   already cross a spawned task boundary?
4. **Migration granularity:** convert all internal operators in one cutover,
   or bridge legacy `PullOperator`s as `Await` leaves during incremental
   conversion (removing the bridge before release)?
