# Formal Verification Specs (`everystate` / TLA+)

Verified against commit `265a9bf0ae6cebb4b26eadc70fc0531f5255d9a8` with `everystate 0.4.9`.

## Quick Run

```bash
# Verified designs & fixed configurations (all should exit 0):
everystate -workers auto -config specs/audit/ParallelJsonl.cfg specs/audit/ParallelJsonl.tla
everystate -workers auto -config specs/audit/ParallelJsonl3W5C.cfg specs/audit/ParallelJsonl.tla
everystate -workers auto -config specs/audit/InPlaceRewrite.cfg specs/audit/InPlaceRewrite.tla
everystate -workers auto -config specs/audit/ResultWriterExitStatus.cfg specs/audit/ResultWriterExitStatus.tla
everystate -workers auto -config specs/audit/QueryControlFlow.cfg specs/audit/QueryControlFlow.tla
everystate -workers auto -config specs/audit/CowRetainFixed.cfg specs/audit/CowRetainLifecycle.tla

# Current-code bug counterexamples & mutation checks (expected non-zero):
everystate -config specs/audit/ParallelJsonlPanicBug.cfg specs/audit/ParallelJsonl.tla
everystate -config specs/audit/InPlaceRewriteCommitFail.cfg specs/audit/InPlaceRewrite.tla
everystate -config specs/audit/ResultWriterCollectedBug.cfg specs/audit/ResultWriterExitStatus.tla
everystate -config specs/audit/CowRetainBug.cfg specs/audit/CowRetainLifecycle.tla
everystate -config specs/audit/CowDropRaceBug.cfg specs/audit/CowRetainLifecycle.tla
```

## Summary of Models & Results

| Spec | Code Mapping | Bounds | Config | Result | States | Finding |
|---|---|---|---|---|---:|---|
| `ParallelJsonl.tla` | `ChunkQueue` & `evaluate_inputs_parallel` (`src/app.rs:2792-2921`) | 2W/4C/W=2, FailChunk=2 | `ParallelJsonl.cfg` | **PASS** | 57 | Ordering, backpressure, error-precedence, liveness hold when workers don't panic. |
| `ParallelJsonl.tla` | `src/app.rs:2812-2903` (current code) | 2W/4C/W=2, Panic=TRUE | `ParallelJsonlPanicBug.cfg` | **DEADLOCK** | 43 | **Real bug:** worker panic leaves peer blocked in `take()` holding `Sender` while main blocks in `recv()`. |
| `ParallelJsonl.tla` | With RAII panic drop guard | 3W/5C/W=3, Panic=TRUE, Guard=TRUE | `ParallelJsonl3W5C.cfg` | **PASS** | 1,974 | Adding RAII `queue.stop()` guard eliminates deadlock and satisfies `EventuallyTerminates`. |
| `ParallelJsonl.tla` | Mutation (`SkipReorder=TRUE`) | 2W/4C/W=2 | `ParallelJsonlBrokenOrder.cfg` | **FAIL (expected)** | 15 | Violates `InOrderOutput` (confirms check sensitivity). |
| `InPlaceRewrite.tla` | `StagedWrite` & `commit_rewrites` (`src/inplace.rs:20-69`, `src/app.rs:2477-2558`) | 3 files, StageFail=TRUE | `InPlaceRewrite.cfg` | **PASS** | 22 | Staging failures leave all targets untouched (`v0`) with zero leaked temp files. |
| `InPlaceRewrite.tla` | `src/app.rs:2533-2538` (commit failure) | 2 files, CommitFail=TRUE | `InPlaceRewriteCommitFail.cfg` | **INVARIANT FAIL** | 21 | **Design limit:** rename/fsync failure on file 2 leaves file 1 at `v1` and file 2 at `v0` (violates `AllOrNothingAtExit`; `NoTempLeaksAtExit` still holds). |
| `InPlaceRewrite.tla` | Mutation (`DropCleanup=FALSE`) | 2 files | `InPlaceRewriteNoDrop.cfg` | **FAIL (expected)** | 9 | Violates `NoTempLeaksAtExit`. |
| `ResultWriterExitStatus.tla` | `ResultWriter` & chunk merge (`src/app.rs:2925-3099`) | 4 inputs, all splits `0..4` | `ResultWriterExitStatus.cfg` | **PASS** | 2,561 | Exhaustively proves parallel chunk merge equals serial jq `-e` exit status across all $4^4 \times 5$ splits. |
| `ResultWriterExitStatus.tla` | `src/app.rs:3024-3027` (`Toml`/`Table`) | 3 inputs | `ResultWriterCollectedBug.cfg` | **INVARIANT FAIL** | 2 | **Real bug:** early `return Ok(())` skips `self.wrote_any = true` for collected formats. |
| `ResultWriterExitStatus.tla` | Mutation (`BrokenChunkMerge=TRUE`) | 3 inputs | `ResultWriterBrokenMerge.cfg` | **FAIL (expected)** | 332 | Violates `ParallelMatchesSerial` when empty trailing chunk resets `last_status`. |
| `QueryControlFlow.tla` | `stream_guarded`, `try`/`catch`, `label`/`break`, `is_uncatchable` (`src/query.rs:2835-2851, 3136-3199`, `src/error.rs:70-72`) | All 20 body×downstream pairs | `QueryControlFlow.cfg` | **PASS** | 65 | Downstream errors/breaks/halts never caught by inner `try`; `BreakLabel`/`Halt` pass through `try`. |
| `QueryControlFlow.tla` | Mutations (`NoGuard`, `NoUncatchable`) | All 20 pairs | `NoGuard.cfg`, `NoUncatchable.cfg` | **FAIL (expected)** | 65 / 44 | Both mutations immediately violate their respective invariants. |
| `CowRetainLifecycle.tla` | `retain_until_exit` (`src/app.rs:2666-2668`) + `owns_deep_storage` (`src/value.rs:1158-1180`) | 1 input + 2 concurrent droppers | `CowRetainBug.cfg` | **INVARIANT FAIL** | 5 | **Real perf bug:** `retain_until_exit` before eval bumps `rc` 1→2, defeating `Arc::make_mut` CoW. |
| `CowRetainLifecycle.tla` | `src/value.rs:425-439, 1158-1180` | 2 concurrent droppers | `CowDropRaceBug.cfg` | **INVARIANT FAIL** | 27 | **Real concurrency bug:** TOCTOU on `Arc::strong_count == 1` lets final dropper recurse instead of dropping iteratively. |
| `CowRetainLifecycle.tla` | Fixed design | 1 input + 2 droppers | `CowRetainFixed.cfg` | **PASS** | 27 | Both `NoUnnecessaryCloneOnUniqueMutate` and `LastDropperUsesIterativeDrop` hold exhaustively. |

## Assumptions & Scope Limits
- Models verify protocol/state-machine logic at the stated finite bounds (e.g., 2–3 workers, 4–5 chunks, 2–3 files, 4 inputs), not OS kernel crash semantics (`SIGKILL`/power-loss mid-`StagedWrite::new` can still leave temp files), memory allocation, or full jq expression semantics (for which `cargo test` and `scripts/large_benchmark.py` parity checks apply).
