# lazyflow

Lazy, pull-based, back-pressured async streams for Rust, inspired by
[FS2](https://fs2.io/). No data flows until a terminal is called.

<div class="hero">
<h2 class="hero-title">Describe the pipeline. Pull when ready.</h2>
<div class="hero-card">

```rust
use lazyflow::prelude::*;

let result = Pipe::from_iter(1..=10)
    .filter(|x| x % 2 == 0)
    .map(|x| x * 10)
    .take(3)
    .collect().await?;

assert_eq!(result, vec![20, 40, 60]);
```

</div>
</div>

```toml
[dependencies]
lazyflow = "0.14"
```

## Where to start

<div class="cards">
<a class="card" href="concepts.html"><strong>Core concepts</strong><span>Laziness, cloning, back-pressure, and the core types.</span></a>
<a class="card" href="cookbook.html"><strong>Cookbook</strong><span>ETL, fan-out/fan-in, graceful shutdown, reusable transforms.</span></a>
<a class="card" href="connectors.html"><strong>Connectors</strong><span>TCP, SSE, WebSocket, and gRPC sources.</span></a>
<a class="card" href="macros.html"><strong>Macros</strong><span><code>pipe!</code>, <code>pipe_gen!</code>, <code>#[operator]</code>, and friends.</span></a>
<a class="card" href="api.html"><strong>API reference</strong><span>Every constructor, operator, and terminal.</span></a>
<a class="card" href="development.html"><strong>Development</strong><span>Toolchain, CI gate, and formal models.</span></a>
</div>

Full rustdoc lives on [docs.rs/lazyflow](https://docs.rs/lazyflow).
