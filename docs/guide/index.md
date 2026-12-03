# lazyflow guide

A lazy, effectful streaming library for Rust, inspired by [FS2](https://fs2.io/).
Pull-based, async, back-pressured. No data flows until a terminal is called.

## Where to start

- [Core concepts](concepts.md): what a `Pipe` is, laziness, cloning,
  back-pressure, and the core types.
- [Cookbook](cookbook.md): ETL, fan-out/fan-in, graceful shutdown, reusable
  transforms.
- [Connectors](connectors.md): TCP, SSE, WebSocket, and gRPC sources.
- [Macros](macros.md): `pipe!`, `pipe_gen!`, `#[operator]`, and friends.
- [API reference](api.md): every constructor, operator, and terminal.
- [Development](development.md): toolchain, CI gate, and formal models.

Full rustdoc lives on [docs.rs/lazyflow](https://docs.rs/lazyflow).
