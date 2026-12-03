# Development

The Nix flake pins the toolchain (Rust 1.99.0), `protoc`, and `mdbook`. Run the
CI checks locally (fmt, clippy with warnings denied, all-features tests,
rustdoc with warnings denied):

```bash
scripts/gate.sh
```

Build this guide as a website into `tmp/site/`:

```bash
scripts/site.sh          # build once
scripts/site.sh serve    # live preview on localhost:3000
```

`models/` holds Quint models that supplement the regression tests; see
[`models/README.md`](https://github.com/hamidr/lazyflow/blob/main/models/README.md).

Design decisions are recorded as ADRs under
[`docs/`](https://github.com/hamidr/lazyflow/tree/main/docs); the
[tracker](https://github.com/hamidr/lazyflow/blob/main/docs/TRACKER.md) lists
their status.
