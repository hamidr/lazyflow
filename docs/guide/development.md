# Development

The Nix flake pins the toolchain (Rust 1.99.0) and `protoc`. Run the CI
checks locally (fmt, clippy with warnings denied, all-features tests, rustdoc
with warnings denied):

```bash
scripts/gate.sh
```

`models/` holds Quint models that supplement the regression tests; see
[`models/README.md`](../../models/README.md).

Design decisions are recorded as ADRs under [`docs/`](../); the
[tracker](../TRACKER.md) lists their status.
