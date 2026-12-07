# Changelog

All notable changes to the lazyflow workspace are documented here.

Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

## [0.15.0] - 2026-12-07

### Added
- **lazyflow**: opt-in shared operator memory budgets (`MemoryBudget`,
  `MemoryContext`, `MemoryExceeded`, `Pipe::with_memory_budget`) propagated
  top-down through `PlanNode` materialization and dynamic inner pipes without
  changing `Pipe<B>` element bounds (ADR-007).
- **lazyflow**: `TypeId`-indexed sizers (`.with_sizer`, `.with_vec_sizer`,
  `.with_pair_sizer`) resolved once at materialization time, outer-wins
  multi-tenant budget scoping, and RAII byte accounting across Phase 1 pull
  operators (`chunks`, `sliding_window`, `zip`, `interleave`, `flat_map`,
  `eval_flat_map`, `flatten`, `throttle`, `collect`, `fold_collect`,
  `try_fold_collect`, `top_n`, `distinct`, `distinct_by`, `group_adjacent_by`,
  `fixpoint`) and Phase 2 channel-backed operators (`prefetch`, `merge`,
  `broadcast`, `broadcast_through`, `partition`, `chunks_timeout`, `debounce`,
  `switch_map`, `par_eval_map`, `par_eval_map_unordered`, `par_join`,
  `par_join_unbounded`).
- **lazyflow-grpc**: map `PipeError::MemoryExceeded` to
  `tonic::Status::resource_exhausted` in `pipe_error_to_status`.

### Breaking
- **lazyflow**: added `PipeError::MemoryExceeded` variant (requires handling in
  exhaustive `match` arms on `PipeError`).

## [0.14.5] - 2026-12-06

### Added
- **lazyflow**: `PipeError::custom`, `PipeError::downcast_ref`, and
  `PipeError::downcast` helpers for wrapping and recovering typed errors in
  `PipeError::Custom`.
- **lazyflow**: sync fallible stage combinators `Pipe::try_scan`,
  `Pipe::try_take_while`, and `Pipe::try_skip_while`, short-circuiting on the
  first `Err(PipeError)` without invoking the closure on later elements.
- **lazyflow**: sequential async fallible combinators `Pipe::eval_filter_map`,
  per-item lazy `Pipe::eval_flat_map`, `Pipe::eval_take_while`,
  `Pipe::eval_skip_while`, value-passing `Pipe::eval_scan`, and terminal
  `Pipe::eval_fold`.

## [0.14.4] - 2026-12-01

### Changed
- **lazyflow**: replace recursive pull futures and nested factory closures with
  an iterative plan graph and heap-stack trampoline (`PullDriver`), with
  driver-managed scoped guards for `timeout` and `concurrently`, direct root
  driving in terminals and drains, centralized cooperative budgeting, and
  iterative drop. Deep linear chains (10,000+ stages), nested `zip`/`chain`/
  `timeout`/`concurrently`, and recursive `flat_map` (2,000+ levels) now build,
  pull, and drop in O(1) OS stack depth on 256 KiB debug threads, with no
  public API change.

## [0.14.3] - 2026-12-01

### Documentation
- **lazyflow**: `try_map` and `try_filter_map` rows in the README operator
  table. Their docs and tests now pin that an `Err` discards the results of
  earlier elements in the same chunk.

## [0.14.2] - 2026-11-30

### Added
- **lazyflow**: `Pipe::try_filter_map`, a fused map + filter whose function
  returns `Result<Option<C>, PipeError>`. `Ok(Some(c))` emits, `Ok(None)`
  drops the element, and the first `Err` ends the pipe with that error. One
  pull level where `try_map` followed by `and_then` costs two.

## [0.14.1] - 2026-11-23

### Added
- **lazyflow**: `Pipe::try_map`, a per-element map whose `Err(PipeError)`
  ends the pipe with that error. The pull that reaches it fails, and the
  function is not called on any later element.

## [0.14.0] - 2026-11-08

### Changed
- **lazyflow**: every drive loop spends one unit of tokio's cooperative
  budget per pull (ADR-005), so a pipeline over an always-ready source yields
  its worker and a `timeout` around it fires. This replaces the yield after
  32 empty chunks in `filter`, `and_then` and `eval_filter`. Each pull costs
  about 15 ns more; `flat_map` over tiny inner pipes is about 20% slower.
- **lazyflow**: the tokio floor rises from 1.0 to 1.44, which
  `consume_budget` needs.

### Fixed
- **lazyflow**: `fixpoint` starts each round in constant time. It copied the
  list of every earlier round's items into the new `Round`, so a fixpoint of
  `n` rounds cost O(n^2); a chain of 16,000 one-row rounds took 399 ms and now
  takes 2.6 ms. `Round::full` still yields every item once, earliest round
  first.

## [0.13.0] - 2026-10-12

### Changed
- **lazyflow-http** (breaking): `SseConfig` gains `max_event_size`
  (default 16 MiB), bounding the bytes one event may hold while it is read:
  data, type and id plus the line in progress. A server exceeding it ends the
  pipe with an error and is not reconnected to. An exhaustive `SseConfig`
  struct literal needs the new field; `..Default::default()` covers it.
- **lazyflow-http**: a WebSocket connection now lives as long as its incoming
  pipe. Once that pipe ends or is dropped the socket closes and `WsSender`
  sends fail with `PipeError::Closed`.
- **lazyflow-http**: SSE decodes invalid UTF-8 to U+FFFD, as the
  specification requires, instead of failing the stream.
- **lazyflow**: `par_eval_map` keeps at most `concurrency` results in flight,
  running or finished but not yet emitted, and reports an upstream failure
  after the results of the items before it.
- **lazyflow**: `throttle` passes on one element per pull, so downstream sees
  each element as soon as its interval allows.
- **lazyflow**: `from_stream` hands over the items a stream has ready, up to
  the chunk size, instead of waiting to fill a chunk.

### Fixed
- **lazyflow**: `chunks_timeout` no longer drops data held by an upstream pull
  that is still running when the timer fires, and treats size 0 as 1 instead
  of emitting empty batches forever.
- **lazyflow**: `debounce` no longer drops an element or error held by an
  upstream pull that is still running when the quiet period ends.
- **lazyflow**: `par_eval_map` workers are cancelled when the pipe stops or an
  earlier worker fails, and finished results are emitted while upstream is
  pending.
- **lazyflow**: a `broadcast` or `partition` branch dropped before being
  consumed no longer stalls the other branches.
- **lazyflow**: a `concurrently` background failure ends a main pull that is
  waiting.
- **lazyflow**: `chunks(n)` emits full batches whatever the source chunking;
  only the last batch may be short.
- **lazyflow**: `un_none_terminate` stays terminated after the first `None`.
- **lazyflow**: `interleave` alternates element by element whatever the
  source chunking.
- **lazyflow**: `lines()` and `lines_with_max_len` apply the length limit to
  newline-terminated lines too.
- **lazyflow-http**: SSE handles characters and CRLF split across body
  chunks, bare CR line endings, and keeps the `Last-Event-ID` resume point
  across id-only frames and reconnects; an empty id clears it.
- **lazyflow-macros**: a bare-return `#[pipe_fn] async fn` may `.await`.

## [0.12.0] - 2026-10-09

### Changed
- **lazyflow** (breaking): `PipeError` gains `Timeout` and `Panicked(String)`,
  so a caller can match on a timeout or a panic instead of parsing a message.
  `timeout()` now fails with `PipeError::Timeout` rather than
  `Custom("timeout")`. An exhaustive `match` on `PipeError` needs the two new
  arms. A fan-out branch gets the same variant its source failed with.
- **lazyflow-grpc**: `pipe_error_to_status` maps `Timeout` to
  `DEADLINE_EXCEEDED` and `Panicked` to `INTERNAL`.
- **lazyflow**: `concurrently` fails the main pipe with the background
  pipe's own error variant, with any foreign error kept as `source()`, rather
  than a `Custom` holding only its message.

### Added
- **lazyflow**: `Pipe::fixpoint(step)` and `Pipe::fixpoint_bounded(n, step)`,
  semi-naive iteration to a fixpoint. Each round's step reads a `Round`: the
  items first found in the round before (`delta()`) and every item found so
  far (`full()`, shared per-round segments, never copied). Items are
  deduplicated and streamed out as found; iteration stops when a round finds
  nothing new, or after `n` rounds. A pull operator, so no task is spawned
  and a step's error or panic surfaces on the consumer's own poll.
- **lazyflow**: `Pipe::fixpoint_with_hasher::<S>(max_rounds, step)` dedups
  through a caller-chosen `BuildHasher` (`fixpoint` uses SipHash).

### Fixed
- **lazyflow**: a panic inside a spawned producer task now fails the pipe
  with `PipeError::Panicked(message)` instead of ending
  it early. The dead task dropped its sender, which closed the channel the
  same way a normal end of stream does, so a consumer got a short, successful
  result. Covers `generate`, `generate_once`, `prefetch`, every `merge`
  source, `switch_map` and its inner pipes, `debounce`, `chunks_timeout`,
  `par_eval_map`, `par_eval_map_unordered`, `par_join`,
  `par_join_unbounded`, `concurrently` and `into_stream`.
- **lazyflow**: `broadcast` and `partition` fail every branch when their
  source errors or panics. Their channels carried no error, so a failing
  source ended each branch early and successfully. Each branch now gets a
  `PipeError::Custom` whose `source()` is the original error.
- **lazyflow**: a `broadcast` or `partition` branch that stops reading no
  longer stops the others. Dropping one broadcast branch aborted the shared
  source, and either fan-out stopped feeding every branch at the first
  closed one; the rest ended early and successfully.
- **lazyflow**: `chunks_timeout` passes an upstream error on instead of
  ending the stream at it.

## [0.11.0] - 2026-09-30

### Added
- **lazyflow-grpc**: `serve::Server` builder (ADR-004 Phase 1):
  `.tls()`, `.client_ca()`, `.client_auth_optional()` (behind a new `tls`
  Cargo feature), and `.interceptor()`, eliminating the TLS/mTLS/auth
  bootstrap boilerplate a tonic service otherwise repeats.
  `.build()` hands back the real `tonic::transport::Server`, so
  `.serve()`, `.serve_with_shutdown()`, `.add_service()`, and every other
  tonic transport method keep working unchanged.

## [0.10.0] - 2026-06-12

### Added
- **lazyflow**: `Pipe::try_fold_chunks`, a chunk-granular fold with
  cooperative break. Drives the pipeline chunk by chunk, handing each whole
  chunk to the fold closure so a consumer can amortize per-item work
  (accounting, metering, budget checks) to once per chunk and stop
  cooperatively at a chunk boundary without a separate cancel token. The
  primitive behind a caller-defined budget-aware blocking operator (e.g. a
  bounded top-N that charges an external memory accountant per row) that
  `top_n`/`fold_collect` alone cannot express, since those buffer their
  whole input before the caller sees anything.

## [0.9.0] - 2026-05-20

### Added
- **lazyflow**: `Pipe::fold_collect` and `Pipe::try_fold_collect`, a
  blocking-operator primitive that drains the input, transforms the whole
  buffer, and re-emits it as a stream, replacing the hand-written
  collect-then-`from_iter` idiom.
- **lazyflow**: `Pipe::top_n`, a bounded top-N operator that keeps the `k`
  highest-ranked elements in O(k) memory and O(N log k) time, emitting them
  in descending key order.

## [0.8.0] - 2026-05-20

### Changed
- **lazyflow-grpc**: upgraded tonic from 0.12 to 0.14. The prost codec is now
  a separate crate, so consumers writing server-side RPCs must add `tonic-prost`
  and switch `build.rs` codegen from `tonic-build` to `tonic-prost-build`.
- Bumped the workspace to 0.8.0 (`lazyflow`, `lazyflow-macros`, `lazyflow-io`,
  `lazyflow-http`, `lazyflow-grpc`)

## [0.7.0] - 2026-05-20

### Changed
- Renamed the crate from `pipe` to `lazyflow` for crates.io availability; the
  workspace now publishes as `lazyflow`, `lazyflow-macros`, `lazyflow-io`,
  `lazyflow-http`, and `lazyflow-grpc`
- Updated dependencies to the latest semver-compatible versions
- Dropped the explicit version from the `lazyflow-io` dev-dependency so the
  workspace publishes cleanly

## [0.6.2] - 2026-04-14

### Added
- GitHub Actions CI workflow (fmt, clippy, test on Linux + macOS via Nix)
- Criterion benchmark suite for core operators (map, filter, flat_map, chunks, fold, merge)
- CHANGELOG.md covering full version history
- lazyflow-grpc in README: install instructions, streaming example, crate ecosystem table

### Changed
- Synced ADR statuses and TRACKER.md with shipped work
- Prepared crate metadata for crates.io publishing (version fields, keywords)

## [0.6.0] - 2026-04-11

### Added
- **lazyflow-grpc** crate (v0.1.0): tonic `Streaming<T>` source, server response adapter, TLS/mTLS server builder
- Re-exported tonic types from lazyflow-grpc so users don't need a direct tonic dependency

### Changed
- Rewrote README for clarity and narrative flow

## [0.5.1] - 2026-04-11

### Added
- WebSocket source + sink in lazyflow-http (lazy connect, cloneable sender, automatic ping/pong)

### Fixed
- WebSocket implementation: lazy connect, channel-based sender, safety improvements
- Code quality: docs, examples, duplicate Arc::clone

## [0.5.0] - 2026-04-11

### Added
- **lazyflow-http** crate: SSE source with auto-reconnect, exponential backoff, Last-Event-ID resume
- ADR-001: operator fusion strategy (deferred)
- ADR-002: connector strategy (SSE -> WebSocket -> brokers)

### Fixed
- SSE implementation: security, correctness, and test coverage

## [0.4.0] - 2026-04-11

### Fixed
- Integer overflow in PullChunks group calculation
- Integer overflow in intersperse capacity calculation
- OOM prevention: max line length limit in PullLines

### Added
- Safety documentation for tcp_server timeout, file path traversal, lossy UTF-8, distinct memory cost, group_adjacent_by unbounded groups

## [0.3.1] - 2026-04-11

### Changed
- Reworked `#[pipe_fn]` to generate functions instead of structs
- Vec::retain in PullFilter for in-place filtering
- Reuse Vec allocation in PullAndThen across chunks
- Replace oneshot channels with JoinHandles in par_eval_map
- Use Arc::try_unwrap in broadcast receiver to avoid cloning

### Added
- `#[pipe_fn]` macro to derive Operator from async functions
- `PipeResult<T>` type alias

### Fixed
- Error handling, safety, and testing improvements across codebase

## [0.3.0] - 2026-04-11

### Added
- Topic pub/sub primitive for multi-subscriber streaming
- Signal reactive state primitive and Pipe::hold
- switch_map operator (latest-wins stream switching)
- distinct / distinct_by operators for deduplication
- changes operator (emit only on value change)
- group_adjacent_by operator (consecutive grouping)
- on_finalize combinator (lightweight cleanup)
- delay_by operator (per-element delay)
- reduce terminal (fold without initial value)
- par_join / par_join_unbounded for concurrent stream merging
- generate_once / pipe_gen_once! for single-use sources
- eval_for_each async terminal

### Fixed
- par_eval_map: acquire permit before spawning
- bracket: release receives resource via Arc
- Error swallowing in prefetch, merge, debounce, generate, generate_once
- switch_map error propagation and task cleanup
- partition abort handle sharing
- Asserted chunks size > 0

## [0.2.0] - 2026-04-11

### Added
- pipe!, pipe_gen!, #[operator], #[pull_operator] macros (lazyflow-macros crate)
- CancelToken for cooperative graceful shutdown
- meter_with combinator for observability
- concurrently combinator
- attempt, zip_with, none_terminate, broadcast_through operators
- sliding_window, unzip, interleave, intersperse, flatten, throttle, debounce
- repeat, repeat_with, interval constructors
- par_eval_map / par_eval_map_unordered
- Pipe::generate for ergonomic async sources
- Sink trait for composable output destinations
- chunks_timeout and timeout combinators
- Transform trait for composable stream transforms
- bracket combinator for resource safety
- Integration tests for complex pipeline flows

### Changed
- Pipe<B> is now cloneable via factory pattern
- PipeError replaced type alias with typed error enum
- Reduced allocations on hot paths
- Broadcast and partition are fully lazy

## [0.1.0] - 2026-04-11

### Added
- Initial release extracted from knot-pipe
- Core Pipe<B> type: lazy, pull-based, async streaming
- Operators: map, filter, flat_map, scan, take, skip, chunks, zip, chain, enumerate, tap
- Terminals: collect, fold, for_each, first, last, count, into_writer, into_stream
- Concurrency: merge, broadcast, partition, prefetch
- Error handling: handle_error_with, retry
- lazyflow-io crate: file, TCP, UDP constructors
- Generic I/O adapters: AsyncRead source, AsyncWrite sink, lines
