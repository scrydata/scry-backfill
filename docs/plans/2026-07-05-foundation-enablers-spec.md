# Spec: Foundation Enablers — CI Gate + Orchestrator Extraction

**Date:** 2026-07-05
**Status:** Approved design, ready for implementation planning
**Parent:** [Production Readiness Vision](2026-07-05-production-readiness-vision.md), Pillar 4 (enabler phase)
**Why first:** The Pillar 1 correctness fixes live inside `main.rs`, a 1,721-line binary-crate file that tests cannot import, and merges are currently ungated (the only CI workflow publishes Docker images on tags). This spec makes the orchestrator testable and gates merges so subsequent pillars land as verified changes.

## Baseline (verified 2026-07-05, commit 200bf7f)

- `cargo test --workspace`: green — 175 unit tests pass, ~79 integration tests ignored (Docker-gated).
- `cargo fmt --check`: fails — drift in `scry-backfill-core/src/config/mod.rs` (and possibly others).
- `cargo clippy --workspace --all-targets`: fails — the workspace deny lints (`unwrap_used`, `expect_used`, `panic`) fire in test code (26 errors in core's lib tests, 52 in pg's) and in `scry-test-receiver` production code (15 `expect()`, 7 `unwrap()`); plus ~5 real style warnings (`derivable_impls` ×3 in core, `manual_div_ceil` and a manual char comparison in pg).
- `scry-backfill-pg` already has a lib target (`src/lib.rs` exposing `source`, `producer`, `protocol`, `types`). Only the orchestrator and CLI live in the binary.
- `main.rs` layout: clap structs (lines 36–72), `main()` + `init_logging` (74–112), six subcommand functions (113–281), `SNAPSHOT_BATCH_SIZE` (282), `PostgresOrchestrator` struct + impl (287–1530), `is_connection_non_retryable` (1531), `mod tests` (1543–end, DDL event-id tests only).
- Repo hygiene: zero-byte tracked files `ERROR` and `[builder` at repo root; justfile hard-codes `shell := ["powershell.exe", "-c"]`.

## Deliverable 1: CI workflow

New `.github/workflows/ci.yml`, triggered on `pull_request` and `push` to `main`. Two jobs:

### Job `checks` (required)

1. `cargo fmt --check`
2. `cargo clippy --workspace --all-targets -- -D warnings`
3. `cargo test --workspace`

Runner: `ubuntu-latest`. Use `Swatinem/rust-cache@v2` for incremental caching. Pin the toolchain to the version the Dockerfile uses (currently 1.88) via `dtolnay/rust-toolchain` with `components: rustfmt, clippy`, so CI and the release image agree.

### Job `integration` (non-blocking initially)

- `cargo test --workspace -- --include-ignored`
- Runs in parallel with `checks`; uses the runner's Docker daemon (testcontainers works on GitHub-hosted ubuntu runners without extra setup).
- Starts as **not required** for merge. Promote to required after it demonstrates a stable flake rate (a few weeks of PR history). Record promotion as a one-line branch-protection change, not a spec.

The existing `publish-image.yml` is untouched.

## Deliverable 2: Lint and formatting cleanup

Goal: `cargo clippy --workspace --all-targets -- -D warnings` passes with **no carve-outs in CI** — all exceptions are explicit in the source where they apply.

1. **Production code keeps the deny lints** (`unwrap_used`, `expect_used`, `panic`, `todo`, `unimplemented`, `unsafe_code = forbid`). No production `unwrap`/`expect` is introduced or grandfathered.
2. **Test code gets explicit allows.** Cargo has no per-target lint config, so:
   - Each of the ten integration test files in `scry-backfill-pg/tests/` (and `tests/common/mod.rs` if needed) gets a file-level `#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]`.
   - Inline `#[cfg(test)] mod tests` modules that currently violate the lints get the same allow at module level.
3. **`scry-test-receiver`** gets a crate-level allow for `unwrap_used`/`expect_used` in `lib.rs` and `main.rs`, with a comment stating it is a test utility, not production code. Rewriting its 22 panicking call sites is not worth the effort.
4. **Fix the ~5 real style warnings**: derive the three `derivable_impls` in core, use `div_ceil`, use the succinct char-comparison form in pg. These are behavior-neutral.
5. **One `cargo fmt` pass** across the workspace to clear the drift.

Ordering note: land the cleanup and the workflow in the same PR so CI is green from its first run.

## Deliverable 3: Orchestrator extraction

Move code out of `main.rs` into the existing lib, **verbatim, zero behavior change** — only visibility (`pub`) and import adjustments.

### New lib modules in `scry-backfill-pg`

- **`src/orchestrator.rs`** — `PostgresOrchestrator` struct + full impl, `SNAPSHOT_BATCH_SIZE`, `is_connection_non_retryable`, and the existing `mod tests` (DDL event-id tests), all moved as-is.
- **`src/commands.rs`** — the six subcommand functions: `run_backfill`, `validate_config`, `check_connections`, `slot_status`, `checkpoint`, `cleanup`.
- `src/lib.rs` adds `pub mod orchestrator;` and `pub mod commands;` with doc comments matching the existing module-doc style.

### What stays in `main.rs`

The clap `Cli`/`Command` definitions, `main()`, and `init_logging` — roughly 150 lines, hard ceiling 200.

### Explicit non-goals

- No decomposition of the orchestrator's ~25 methods into submodules — extraction first, surgery later (Pillar 1 will reshape the CDC/checkpoint paths anyway).
- No new abstractions (the dead `BackfillProtocol` factory stays untouched per the vision's deferred list).
- No fixing of the known bugs in the moved code (idle-death, ack-ignoring, etc.) — that is Pillar 1's job, and mixing it into a mechanical move would defeat the "no behavior change" verification.

### New test

One smoke test (unit, no Docker) proving the extraction achieved its purpose: import `scry_backfill_pg::orchestrator::PostgresOrchestrator` from a test context and construct it (or its cheapest constructible form). The real orchestrator test harness — mock producer, ack/checkpoint/resume tests — is deliberately **Pillar 1 scope**, because those tests should be written against the fixed semantics, not the buggy ones.

## Deliverable 4: Repo hygiene

- `git rm` the zero-byte `ERROR` and `[builder` files.
- justfile: switch `set shell` to bash (Linux-first; this checkout and CI are both Linux). Convert the PowerShell-specific recipes (`docker-build`/`docker-push` use `Push-Location`, `${env:...}`) to POSIX equivalents.
- Update CLAUDE.md's Testing and Module Structure sections to reflect the new layout (`orchestrator.rs`, `commands.rs`, thin `main.rs`) and the CI gate. Full claims-reconciliation of CLAUDE.md remains ongoing Pillar 4 work as each pillar lands.

## Verification

1. **Before the move:** run the full Docker-gated integration suite locally; record it green. This is the behavior lock.
2. **After the move:** `cargo fmt --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace`, and the full integration suite — all green.
3. **CI proof:** open a scratch PR with a deliberately failing test and a deliberate lint violation; confirm the `checks` job blocks it. Revert.
4. **Extraction proof:** the importability smoke test passes; `wc -l scry-backfill-pg/src/main.rs` ≤ 200.
5. **Binary equivalence sanity check:** `scry-backfill-pg validate-config` and `check-connections` behave identically before/after against the same config.

## Risks

- **Integration-test flakiness on shared runners** — mitigated by starting the job non-blocking.
- **Hidden coupling during the move** (e.g., items with crate-private visibility assumptions) — mitigated by moving verbatim and letting the compiler drive the visibility changes; any change beyond `pub`/imports is a red flag to stop and reassess.
- **Toolchain drift between CI and Dockerfile** — mitigated by pinning both to the same version and noting the pairing in a comment in each file.
