# Core concepts

## Properties

- **Lazy**: pipelines are blueprints, not live streams. Nothing executes until
  you call a terminal (`.collect()`, `.for_each()`, etc.)
- **Cloneable**: `Pipe` implements `Clone`. Each clone materializes an
  independent operator chain: free fan-out, retry, and parallel execution.
- **Back-pressured**: pull-based with bounded channels. A slow consumer
  naturally slows the producer. No unbounded buffering.
- **Type-changing**: operators like `.map()` and `.flat_map()` change the
  element type through the chain, fully checked at compile time.
- **Stack-safe**: building, pulling, nested `flat_map`/`zip`/`chain`/`timeout`/
  `concurrently`, and dropping run on an iterative heap-stack trampoline in O(1)
  OS stack depth (thousands of stages run on a 256 KiB thread).

## Core types

| Type | Role |
|------|------|
| `Pipe<B>` | Lazy stream blueprint. Cloneable: each clone runs independently. |
| `Operator<A, B>` | Per-element async transform with captured state. |
| `Transform<A, B>` | Reusable, composable stream transform. |
| `Sink<B, R>` | Reusable output destination. |
| `Topic<B>` | Pub/sub broadcast to multiple subscribers. |
| `Signal<B>` | Reactive state: holds current value, emits changes. |
| `CancelToken` | Cooperative cancellation for graceful shutdown. |
| `MemoryBudget` / `MemoryContext` | Opt-in shared memory accounting with per-type sizers for buffering operators and `collect`. |

## Clone and reuse

A `Pipe` is a description. Cloning it copies the description, and each clone
runs its own operator chain when a terminal pulls it.

```rust
let pipeline = Pipe::from_iter(1..=10)
    .filter(|x| x % 2 == 0)
    .map(|x| x * 10);

let sum = pipeline.clone().fold(0, |a, b| a + b).await?;
let first = pipeline.first().await?;
```

## Errors

Every fallible step returns `PipeError`. The variants and the operators that
recover from them are in [error handling](api.md#error-handling).
