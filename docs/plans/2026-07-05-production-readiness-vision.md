# scry-backfill: Production Readiness Vision

**Date:** 2026-07-05
**Status:** Draft for review
**Audience:** Internal working document. Each pillar below becomes one spec (brainstorm → spec → plan → implementation cycle).
**Driver:** Production readiness for real design-partner databases. Roadmap features (RCA prerequisites, demo polish, MySQL) are slotted around that core, not ahead of it.

## Purpose

This document records what actually exists in scry-backfill, what is missing or broken, and what to build near-term. It is grounded in a full codebase audit (2026-07-05) rather than the status checklists in CLAUDE.md, several of which no longer match the code. Findings are organized into five pillars; each pillar is scoped to produce a single spec.

## Where Backfill Sits

```
Source PostgreSQL → scry-backfill → Receiver (HTTP/2) → NATS journals → CDC Processor → Shadow DB
```

Backfill owns the left half of the replication path: snapshot via COPY binary, then CDC via logical replication, streamed to scry-platform on two endpoints (`POST /events/ddl/{shadow_id}/binary`, `POST /events/cdc/{shadow_id}/binary`). The platform side provides journal semantics (NATS JetStream, 30-day retention), dedup via `Nats-Msg-Id` = `{source_id}-{sequence_number}`, and DDL-before-CDC ordering. Six control directives (`BackfillStart`, `DisableForeignKeys`, `EnableForeignKeys`, `SyncSequences`, `DdlComplete`, `BackfillComplete`) coordinate phases with the CDC Applicator.

Scope of this vision: primarily scry-backfill, but pillars name required platform/protocol touchpoints where backfill's correctness depends on them (ack semantics, dedup contract).

## What Exists Today

### Genuinely solid

- **PostgreSQL source layer** — types/OID handling (~900 lines), COPY binary streaming decoder, pgoutput logical decoding, replication slot management, DDL extraction across all catalog categories (schemas, types, sequences, tables, indexes, constraints, FKs, triggers, views, functions, extensions). This is the best-tested area: Docker-gated integration suites for connection lifecycle, all types end-to-end, COPY, schema, replication, CDC, e2e, WAL monitor, and DDL (integration_types.rs alone is 1,164 lines).
- **Auth** — cleartext, MD5, and SCRAM-SHA-256 all work, including in the replication-protocol handshake.
- **Prometheus metrics endpoint** — real and wired (`observability/metrics_server.rs`, default `0.0.0.0:9090`), with broad coverage: mode, snapshot rows/tables, CDC events by op, lag, throughput, LSN gauges, keepalives, restarts, errors, retries. Dockerfile exposes and healthchecks it.
- **Checkpointing mechanics** — atomic temp-file+rename JSON checkpoints with auto-detected path, tracking phase state, DDL categories sent, completed tables, and last LSN.
- **Hybrid orchestration flow** — the happy path works end to end: slot before snapshot, LSN capture, DDL phase with idempotent statements, FK disable/enable signals, sequence sync, snapshot-to-CDC transition.
- **Packaging** — multi-stage Dockerfile (non-root, healthcheck), multi-arch GHCR publishing on `v*` tags, committed Cargo.lock, published `scry-protocol 0.1.1` dependency.

### Works, with caveats

- **WAL monitor** — functions as designed (warning/critical thresholds, drop-slot-and-exit on critical), but it is currently the only backstop for a flush LSN that structurally never advances (see below). It is papering over a correctness bug, not guarding against a rare failure mode.
- **Snapshot restart semantics** — at-least-once with full-table replay: a partially-streamed table is re-COPYed from scratch, so correctness depends entirely on receiver-side dedup of snapshot inserts. There is no per-row/per-chunk checkpoint within a table.
- **Producer retry** — exists but only retries `Timeout` and `ConnectionFailed`; any platform 5xx fails the batch immediately.

### Claimed but dead or broken

| Claim (CLAUDE.md / docs) | Reality |
|---|---|
| "Reconnection with backoff on stream errors" | Not implemented. CDC read error → `break`, final checkpoint, process exits with success code (`main.rs:1451-1475`). |
| CDC "events sent to producer in real-time" | CDC stream completes permanently on the first ~1s idle gap (`cdc_client.rs:522-529` → `source/mod.rs:538`); orchestrator busy-loops on a dead stream while reporting healthy. |
| "Sends StandbyStatusUpdate for LSN acknowledgment" | Status updates are sent, but flush LSN is never advanced past the start position (`update_flushed_lsn` has no production callers), so PostgreSQL never releases WAL. |
| "Resilience layer (retry with backoff, circuit breaker)" | Circuit breaker (418 lines + 7 tests) has zero call sites. `retry_enabled`, `retry_max_attempts`, `retry_initial_backoff_ms`, `retry_max_backoff_ms` config fields have no readers. |
| DLQ (metrics + Dockerfile comment) | No dead-letter queue exists anywhere; the five `dlq_*` metrics are permanently zero. |
| Health checks | `/health` only distinguishes Error mode; the entire `observability/health.rs` module is dead code. |
| `source.ssl_mode` config | Every connection is hard-coded `NoTls`; `sslmode=require`/`verify-full` cannot work. Blocks TLS-required sources (e.g., default RDS). |
| `observability.json_logs`, `observability.log_filter` | Never read; logging is configured only from the CLI flag / `SCRY_BACKFILL_LOG`. |
| Trait-based multi-source design (`BackfillProtocol`) | Traits exist but nothing consumes the factory; the orchestrator is hard-wired to the concrete `PostgresSourceConnector` and calls inherent methods not on the trait. |

## What's Missing: The Core Problem

**Backfill's delivery semantics are fire-and-forget, and its own docs believe otherwise.**

1. **CDC data loss under producer failure.** `send_events_batch` failures during CDC are logged and swallowed, then the checkpoint LSN advances unconditionally (`main.rs:1414-1434`). After a producer outage, restart resumes *past* the lost events. At-most-once delivery, silently.
2. **Acks received but ignored.** The producer parses the platform's `BatchAck` but discards it (`main.rs:766-772`); `ack.is_ok()` is never called outside unit tests. HTTP 200 with an error body counts as success.
3. **CDC dies on idle and on error** (table above) — with a success exit code in the error case, and a healthy-looking busy-loop in the idle case.
4. **WAL grows without bound** because the slot's confirmed flush LSN never moves. On a real production source this is a slow-motion disk-exhaustion incident; today the "fix" is the WAL monitor killing the run.
5. **No backpressure** — the only flow control is the token-bucket rate limiter. Snapshot blocks synchronously per batch round-trip (no HTTP/2 pipelining); CDC drops on failure rather than slowing down.
6. **The code where all of this lives is untestable.** `main.rs` is a 1,721-line binary-crate god-file containing the CLI plus the entire `PostgresOrchestrator` (~25 async methods). Its only unit tests cover DDL event-id generation. The producer HTTP path has only trivial config tests. No CI workflow runs tests, clippy, or a build — the single GitHub Actions workflow only publishes images on tags.

Point 6 explains points 1–5: the two best-tested layers (source, decoders) work; the untested integration layer between them is where every serious bug sits.

## The Five Pillars

Each pillar becomes one spec. Success criteria are stated so specs inherit a definition of done.

### Pillar 1: CDC Correctness & Delivery Semantics

*The data-integrity pillar. Nothing else matters if change capture silently stops or loses events.*

**Problem.** CDC terminates on the first idle gap, exits successfully on stream errors, loses events on producer failure while advancing the checkpoint, and never releases source WAL.

**Work:**
- Fix the idle-death bug: a read timeout must yield "no event yet," not complete the stream (`source/mod.rs:522-549`, `replication.rs:180-266`, `cdc_client.rs:512-655`).
- Implement CDC reconnect with backoff on stream errors, resuming from the last acknowledged LSN (resolves the `main.rs:1451` TODO). A CDC halt must never exit with a success code.
- Enforce delivery acknowledgment: check `BatchAck` contents, treat error bodies and non-2xx as failures, and advance `last_position` / the checkpoint only after confirmed delivery. Target semantics: **at-least-once end-to-end**, relying on the platform's NATS dedup (`{source_id}-{sequence_number}`) for effective exactly-once. The spec must verify the dedup contract holds for retried CDC batches, not just DDL (platform touchpoint).
- Advance the replication slot's flush LSN after confirmed delivery so PostgreSQL releases WAL; the WAL monitor returns to being a safety net.
- Define snapshot failure semantics explicitly: producer failure mid-table aborts today and replays the table on restart — keep that (at-least-once + dedup), but state it in docs, and confirm receiver dedup covers snapshot re-sends (platform touchpoint).

**Success criteria:** a CDC run survives a 10-minute idle source, a producer restart, and a network partition with zero lost events (verified against a receiver that records everything); `pg_replication_slots.confirmed_flush_lsn` advances during steady-state CDC; a killed-and-resumed run produces no gaps in the shadow.

### Pillar 2: Resilience — Real, Not Decorative

*Make the resilience layer match its documentation, or shrink the documentation.*

**Problem.** The circuit breaker is dead code; four `retry_*` config fields have no readers; retry classification treats any 5xx as fatal; there is no backpressure beyond rate limiting.

**Work:**
- Decide the circuit breaker's fate: wire it into the producer send path (its documented purpose) or delete it and its five config fields. Recommendation: wire it — the pieces exist and Pillar 1's ack-checking creates the failure signal it needs.
- Consolidate retry configuration: one coherent set of knobs consumed by both `connect_with_retry` and the producer; delete dead fields (`retry_enabled`, `retry_max_attempts`, `retry_initial_backoff_ms`, `retry_max_backoff_ms` today).
- Widen retry classification: 5xx and transient transport errors retryable with backoff + jitter; 4xx and auth errors fatal.
- Backpressure: bound in-flight work so a slow platform slows the source read loop instead of growing memory or dropping events. (With Pillar 1's ack-gated checkpointing, blocking is the correct behavior; this pillar sets the bounds and observability around it.)

**Success criteria:** every `[resilience]`/retry/circuit-breaker config field is read by production code (enforced by a test or removed); a platform returning 5xx for 2 minutes causes zero data loss and bounded memory; sustained platform slowness surfaces as measured source-side throttling, not drops.

### Pillar 3: Trustworthy Observability

*An operator must be able to believe the dashboards. Today several gauges lie.*

**Problem.** The applied/flushed LSN gauges are all fed the same received position (`main.rs:1426`); `events_received_total` and all `dlq_*` metrics are permanently zero; `/health` is cosmetic and `health.rs` is dead; `json_logs` does nothing.

**Work:**
- Make LSN gauges honest: received vs. delivered (acked) vs. flushed-to-slot, wired from Pillar 1's real acknowledgment points.
- Remove permanently-zero metrics (`dlq_*`, `events_received_total`) — a DLQ, if ever wanted, is a deliberate future decision, not five zombie gauges.
- Real health/readiness: either wire `health.rs` component checks (source connection, producer reachability, CDC liveness — "last event or keepalive within N seconds") into `/health`, or delete the module and implement liveness directly. CDC liveness matters most: it is the check that would have caught the idle-death bug in production.
- Implement or remove `observability.json_logs` and `log_filter`; JSON logs are cheap with `tracing-subscriber` and worth doing for container deployments.

**Success criteria:** a Grafana panel of received/delivered/flushed LSNs shows three distinct, truthful series under load; a stalled CDC stream flips `/health` to unhealthy within a configurable window; no exported metric is structurally incapable of changing.

### Pillar 4: Engineering Foundation

*Make the orchestrator testable and gate merges, so Pillars 1–3 land as verified changes rather than hopeful ones.*

**Problem.** No CI runs tests or lints; the orchestrator is a god-file inside a binary crate and cannot be imported by tests; the producer HTTP path and orchestrator↔producer interaction — where every critical bug lives — have no coverage; repo hygiene issues (committed zero-byte `ERROR` and `[builder` files, PowerShell-only justfile) signal unreviewed merges.

**Work:**
- CI workflow on push/PR: `cargo fmt --check`, `cargo clippy` (scoped per the known pre-existing warnings, then ratcheted), `cargo test --workspace`; Docker-gated integration tests as a separate job.
- Extract `PostgresOrchestrator` (and CLI subcommand logic) from `main.rs` into library modules in `scry-backfill-pg` so it is importable; `main.rs` becomes a thin CLI shell.
- Orchestrator-level tests: unit tests for checkpoint/ack/resume logic against a mock producer; one end-to-end integration test driving the orchestrator against `scry-test-receiver` (which exists for exactly this and is currently unused by any test).
- Hygiene: delete `ERROR` and `[builder`; make the justfile cross-platform (or Linux-first); reconcile CLAUDE.md's status checklists with reality as pillars land.

**Success criteria:** a PR with a failing test cannot merge green; `PostgresOrchestrator` logic is covered by tests that run without Docker; one command runs an orchestrator→receiver e2e test locally.

### Pillar 5: Production Connectivity (TLS)

*Design partners run managed Postgres; managed Postgres wants TLS.*

**Problem.** All connections are `NoTls` while the config advertises the full `sslmode` range — `require`/`verify-ca`/`verify-full` are accepted and silently cannot work. RDS and most managed providers require or default to TLS.

**Work:**
- Implement TLS via `tokio-postgres-rustls` for all four connection sites (source queries, replication/CDC, WAL monitor), honoring `sslmode` semantics including certificate verification and custom CA files. Note the CDC client implements the wire protocol directly, so it needs its own TLS negotiation — this is the bulk of the work.
- Until (and unless) each mode is real, validate config honestly: reject `sslmode` values the binary cannot honor instead of failing obscurely at connect time.
- Document managed-Postgres setup (RDS logical replication parameters, `rds.logical_replication`, CA bundles).

**Success criteria:** `check-connections` and a full hybrid run succeed against a TLS-required PostgreSQL (integration test with `ssl=on` + a documented RDS walkthrough); invalid `sslmode` configurations fail at config validation with a clear message.

## Near-Term Sequencing

Enabler-first: two items from Pillar 4 come before everything else, because the Pillar 1 fixes live in currently-untestable code.

1. **Enablers (from Pillar 4):** CI gate (small, immediate — stops the bleeding on unverified merges), then orchestrator extraction from `main.rs` (mechanical refactor, no behavior change, verified by existing integration tests).
2. **Pillar 1 — CDC Correctness & Delivery Semantics.** The two critical bugs plus ack-gated checkpointing, landed with orchestrator-level tests that prove them.
3. **Pillar 2 — Resilience.** Builds directly on Pillar 1's failure signals.
4. **Pillar 3 — Observability.** Wires truthful gauges/health from the acknowledgment points Pillars 1–2 created.
5. **Pillar 5 — TLS.** Independent of 1–3; can run in parallel with Pillars 2–3 if capacity allows, and should land before the first design partner with managed Postgres.
6. **Pillar 4 remainder** (integration harness, hygiene, CLAUDE.md reconciliation) proceeds alongside throughout.

Spec order: Foundation-enablers → CDC Correctness → Resilience → Observability → TLS, with the Foundation spec covering both its enabler phase and its ongoing remainder.

## Explicitly Deferred

- **Second source database (MySQL).** Long-term per the product roadmap. The `BackfillProtocol`/`SourceConnector` abstraction is currently aspirational (orchestrator is hard-wired to Postgres, `ReplicationPosition` is a PG LSN scalar). Do not invest in generalizing it now; revisit when MySQL is scheduled. The Pillar 4 extraction should avoid *deepening* the coupling but need not remove it.
- **Dead-letter queue.** Removed from metrics in Pillar 3; implementing a real DLQ is a future decision that should follow evidence from Pillar 1's at-least-once semantics in production.
- **Per-row snapshot checkpointing.** Full-table replay on restart is acceptable at design-partner scale given receiver dedup; revisit for very large tables.
- **Demo/GTM ergonomics and RCA prerequisites.** Owned by the platform roadmap; backfill's contribution to both is simply being reliable.
- **Knowledge-base reconciliation.** The scrydata note on backfill still describes a `_scry_backfill_progress` table; checkpoints are file-based JSON. Update alongside Pillar 4's doc reconciliation.

## Source of Findings

Codebase audit of 2026-07-05 against workspace at `c7cb2fa`. Key locations: orchestrator `scry-backfill-pg/src/main.rs` (esp. 1328-1476, 748-773, 882-957); producer `scry-backfill-pg/src/producer/stream.rs:272-432`; CDC lifecycle `scry-backfill-pg/src/source/cdc_client.rs:512-655`, `source/replication.rs:180-266`, `source/mod.rs:522-549`; config `scry-backfill-core/src/config/mod.rs`; dead modules `scry-backfill-core/src/observability/health.rs`, `scry-backfill-core/src/resilience/circuit_breaker.rs`; CI `.github/workflows/publish-image.yml`.
