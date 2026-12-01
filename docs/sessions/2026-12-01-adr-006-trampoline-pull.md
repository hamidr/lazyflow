# Session adr-006-trampoline-pull

Plan: ADR-006 (Trampoline Pull Execution and Iterative Pipeline Graph)

- [ ] S1 running p1 work required ADR-006 T1 Core trampoline engine (PlanNode, AnyChunk, StepOperator, PullDriver with scoped async guards, centralized ADR-005 budget, PullOperator impl, and iterative drop) with unit tests
  result: worker commit 09702e8 on adr-006-t1 (/Users/hamid/Src/lazyflow/tmp/wt-adr-006-t1); 16 trampoline unit tests + gate.sh (468 passed) green; awaiting review S10
- [ ] S2 pending p1 work required ADR-006 T2 Single cutover of Pipe<B>, all internal pull operators, and direct Pipe::into_driver() terminals/drains; delete old recursive internal PullOperator impls; TDD red->green tests for G1, G2, G3 and nested timeout/concurrently guards (after: S1)
- [ ] S3 pending p1 work required ADR-006 T3 Benchmark from_iter -> map -> filter -> collect over 1M elements against parent baseline, tune if regression exceeds 10%, and record figures in ADR-006 (after: S2)
- [ ] S4 pending p1 gate required ADR-006 G1 cargo test trampoline_deep_linear_10000_on_256k_stack passes on a 256 KiB thread in debug mode (after: S2)
- [ ] S5 pending p1 gate required ADR-006 G2 cargo test trampoline_deep_zip_and_chain_2000_on_256k_stack passes on a 256 KiB thread in debug mode (after: S2)
- [ ] S6 pending p1 gate required ADR-006 G3 cargo test trampoline_deep_flat_map_2000_on_256k_stack passes on a 256 KiB thread in debug mode (after: S2)
- [ ] S7 pending p1 gate required ADR-006 G4 scripts/gate.sh passes including all ADR-005 cooperative-budget tests (after: S2, S3)
- [ ] S8 pending p1 gate required ADR-006 G5 1M-element from_iter -> map -> filter -> collect benchmark within 10% of baseline or faster (after: S3)
- [ ] S9 pending p2 status required ADR-006 Report gate results and ask the user whether to set ADR-006 implemented (after: S4, S5, S6, S7, S8)
- [ ] S10 running p1 review required S1 Review S1 branch adr-006-t1 at 09702e8
