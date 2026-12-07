# API reference

Every method below is on `Pipe<B>` unless noted. Full signatures are on
[docs.rs/lazyflow](https://docs.rs/lazyflow).

## Constructors

| Method | Description |
|--------|-------------|
| `from_iter(items)` | From `IntoIterator` (`B: Clone`) |
| `once(item)` | Single element |
| `empty()` | Empty stream |
| `unfold(seed, f)` | Lazy generation from seed |
| `iterate(init, f)` | Infinite: init, f(init), f(f(init)), ... |
| `repeat(value)` / `repeat_with(f)` | Infinite constant / factory |
| `interval(duration)` | Periodic `Instant` ticks |
| `generate(f)` / `generate_once(f)` | Async generator via `Emitter` |
| `from_reader(r)` / `from_reader_sized(r, n)` | `AsyncRead` source |
| `from_stream(s)` / `from_stream_buffered(s, n)` | `futures::Stream` source |
| `from_pull(factory)` / `from_pull_once(op)` | Custom `PullOperator` |
| `bracket(acquire, use_fn, release)` | Resource-safe pipeline |
| `retry(factory, max)` | Retry from scratch on error |

## Operators

| Method | Description |
|--------|-------------|
| `map(f)` | Transform elements (may change type) |
| `filter(p)` | Keep matching elements |
| `and_then(f)` | Fused map + filter via `Option` |
| `try_map(f)` | Fallible map: the first `Err` ends the stream, discarding earlier results of the same chunk |
| `try_filter_map(f)` | Fallible `and_then` via `Result<Option<_>>`: the first `Err` ends the stream, discarding earlier results of the same chunk |
| `flat_map(f)` / `switch_map(f)` | One-to-many / latest-wins expansion |
| `scan(init, f)` / `try_scan(init, f)` | Stateful / fallible stateful transform |
| `tap(f)` / `inspect(f)` | Side-effect, pass through |
| `take(n)` / `skip(n)` | First / drop N elements |
| `take_while(p)` / `skip_while(p)` | Predicate-based slicing |
| `try_take_while(p)` / `try_skip_while(p)` | Fallible predicate-based slicing |
| `enumerate()` | `(index, element)` pairs |
| `changes()` | Emit only when value changes (O(1) memory) |
| `distinct()` / `distinct_by(key)` | Deduplicate via `HashSet` (unbounded memory) |
| `fixpoint(step)` / `fixpoint_bounded(n, step)` / `fixpoint_with_hasher::<S>(max, step)` | Semi-naive recursion: each round reads the last round's new items (`Round::delta`) and everything so far (`Round::full`); stops when a round finds nothing new |
| `group_adjacent_by(key)` | Group consecutive same-key runs |
| `intersperse(sep)` | Insert separator between elements |
| `chunks(n)` / `sliding_window(n)` | Fixed / overlapping batches; only the last `chunks` batch may be short |
| `chain(other)` / `interleave(other)` | Sequential / element-by-element alternation |
| `zip(other)` / `zip_with(other, f)` | Positional pairing |
| `flatten()` / `unchunks()` | Unnest `Pipe<Pipe<B>>` / `Pipe<Vec<B>>` |
| `attempt()` | Errors become `Result` elements |
| `none_terminate()` / `un_none_terminate()` | Wrap in `Some` and end with `None` / stop at the first `None` |
| `lines()` / `lines_with_max_len(n)` | Split a `Pipe<Vec<u8>>` into lines; content over 1 MiB (or `n`) fails |
| `top_n(k, key)` | Keep the `k` highest-ranked elements in O(k) memory, descending |
| `fold_collect(f)` / `try_fold_collect(f)` | Drain, transform the whole buffer, re-emit |
| `on_finalize(f)` | Cleanup on completion/error/drop |
| `with_cancel(token)` | Stop on `CancelToken` signal |
| `with_memory_budget(ctx)` | Attach a shared `Arc<MemoryContext>` (outermost attachment; outer budget wins over inner overrides) |
| `meter_with(name, cb)` | Observability hook |

## Async operators

| Method | Description |
|--------|-------------|
| `eval_map(f)` / `eval_filter(f)` / `eval_filter_map(f)` / `eval_tap(f)` | Async per-element transform / filter / fused map+filter / side-effect |
| `eval_flat_map(f)` | Lazy async per-element expansion into a sub-stream |
| `eval_take_while(p)` / `eval_skip_while(p)` | Async fallible predicate-based slicing |
| `eval_scan(init, f)` | Stateful async fallible transform (`(S, B) -> Result<(S, C), PipeError>`) |
| `par_eval_map(n, f)` | Bounded parallel, ordered output; at most `n` results running or awaiting emission |
| `par_eval_map_unordered(n, f)` | Bounded parallel, unordered output |
| `pipe(operator)` | Custom `Operator<A, B>` |

## Time-based

| Method | Description |
|--------|-------------|
| `timeout(d)` | `PipeError::Timeout` if a pull exceeds the deadline |
| `throttle(d)` | Rate-limit output as the consumer receives it (delays, not drops) |
| `delay_by(d)` | Delay each element |
| `debounce(d)` | Emit after quiet period |
| `chunks_timeout(n, d)` | Batch by count or time; size 0 acts as 1 |

## Concurrency

| Method | Description |
|--------|-------------|
| `prefetch(n)` | Buffer N chunks ahead |
| `merge(pipes)` / `merge_with(other)` | Concurrent fan-in |
| `broadcast(n, buf)` | Fan-out to N consumers |
| `broadcast_through(buf, transforms)` | Fan-out + transform + merge |
| `partition(n, buf, key)` | Hash-partition across N branches |
| `unzip(buf)` | `Pipe<(A, B)>` into `(Pipe<A>, Pipe<B>)` |
| `concurrently(bg)` | Run background alongside self |
| `par_join(n)` / `par_join_unbounded()` | Flatten `Pipe<Pipe<B>>` concurrently |

## Error handling

| Method | Description |
|--------|-------------|
| `handle_error_with(f)` | Switch to fallback pipe on error |
| `attempt()` | Errors become `Result` elements |
| `bracket(acquire, use_fn, release)` | Guaranteed cleanup via `Arc<R>` |
| `retry(factory, max)` | Retry from scratch on error |

`PipeError` variants: `Io`, `Closed`, `RetryExhausted`, `Timeout`,
`MemoryExceeded` (a buffering operator or `collect` exceeded the attached
`MemoryBudget`), `Panicked(msg)` (a spawned task panicked, so the pipe fails
instead of ending short), and `Custom` (construct with `PipeError::custom`,
recover with `downcast_ref` / `downcast`). Fan-out branches and `concurrently`
keep the source's variant.

## Terminals

| Method | Description |
|--------|-------------|
| `collect().await?` | Collect into `Vec<B>` |
| `fold(init, f).await?` / `eval_fold(init, f).await?` | Sync / async fallible reduce to single value |
| `reduce(f).await?` | Reduce without initial value |
| `count().await?` | Count elements |
| `for_each(f).await?` / `eval_for_each(f).await?` | Sync / async side-effect |
| `first().await?` / `last().await?` | First / last element |
| `try_fold_chunks(init, f).await?` | Fold whole chunks; `ControlFlow::Break` stops early |
| `into_writer(w).await?` | Drain to `AsyncWrite` |
| `into_stream()` / `into_stream_buffered(n)` | Convert to `futures::Stream` |
| `drain_to(&sink).await?` | Consume via `Sink` |

## Reactive primitives

| Method | Description |
|--------|-------------|
| `Topic::new(buf)` | Pub/sub broadcast channel |
| `topic.subscribe()` | New subscriber as `Pipe<B>` |
| `topic.publish(value)` | Send to all subscribers |
| `Signal::new(init)` | Reactive state cell |
| `signal.get()` / `set(v)` / `modify(f)` | Read / write / mutate |
| `signal.subscribe()` | Changes as `Pipe<B>` |
| `pipe.hold(init)` | Convert pipe to signal |

## Composition

| Method | Description |
|--------|-------------|
| `through(f)` | Stream-level transform |
| `apply(&transform)` | Apply a `Transform<A, B>` |
| `Transform::new(f).and_then(other)` | Compose transforms |
| `Sink::new(f)` / `collect()` / `count()` / `first()` / `last()` / `drain()` | Output destinations |

