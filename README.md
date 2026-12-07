# lazyflow

[![crates.io](https://img.shields.io/crates/v/lazyflow.svg)](https://crates.io/crates/lazyflow)
[![docs.rs](https://docs.rs/lazyflow/badge.svg)](https://docs.rs/lazyflow)
[![license](https://img.shields.io/crates/l/lazyflow.svg)](LICENSE)

Lazy, pull-based, back-pressured async streams for Rust, inspired by
[FS2](https://fs2.io/).

```rust
use lazyflow::prelude::*;

let result = Pipe::from_iter(1..=10)
    .filter(|x| x % 2 == 0)
    .map(|x| x * 10)
    .take(3)
    .collect().await?;

assert_eq!(result, vec![20, 40, 60]);
```

## Why lazyflow

- **Lazy.** A `Pipe` is a blueprint; nothing runs until a terminal like
  `.collect()` pulls it.
- **Cloneable.** Each clone runs its own operator chain: fan-out and retry
  come free.
- **Back-pressured.** Bounded channels; a slow consumer slows the producer.
- **Typed.** `.map()` and `.flat_map()` change the element type, checked at
  compile time.
- **Stack-safe.** Thousands of nested stages run in O(1) OS stack depth.
- **Memory-budgeted.** Opt-in shared `MemoryBudget` bounds buffering operators
  and `collect` across concurrent pipelines with RAII release.

## Install

```toml
[dependencies]
lazyflow = "0.14"
```

Requires Tokio. Optional connectors:

| Crate | Adds |
|-------|------|
| `lazyflow-io` | File, TCP, UDP |
| `lazyflow-http` | SSE, WebSocket |
| `lazyflow-grpc` | gRPC streaming |

## Documentation

- [Guide](docs/guide/index.md): concepts, cookbook, connectors, macros
- [API reference](docs/guide/api.md): every constructor, operator, and terminal
- [docs.rs](https://docs.rs/lazyflow): full rustdoc
- [Development](docs/guide/development.md): toolchain and the CI gate

## License

MIT
