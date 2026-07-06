# Spec: CDC Correctness & Delivery Semantics

**Date:** 2026-07-06
**Status:** Approved design, ready for implementation planning
**Parent:** [Production Readiness Vision](2026-07-05-production-readiness-vision.md), Pillar 1
**Depends on:** [Foundation Enablers spec](2026-07-05-foundation-enablers-spec.md) (orchestrator extracted to lib, CI gate active)

## Problem

CDC delivery is fire-and-forget with four independent failure modes, all verified in code:

1. **Idle death.** `CdcClient::recv_message` returns `Ok(None)` on its ~1s read timeout; `ReplicationStream::next_event` propagates it; the `try_stream!` adapter in `PostgresSourceConnector::start_cdc` (`source/mod.rs:538-540`) treats `Ok(None)` as `break`, which **completes the stream**. The orchestrator then polls a fused, dead stream forever (`main.rs:1454-1457`, 10ms sleep loop), reporting healthy while capturing nothing. Any write gap longer than the read timeout kills capture permanently.
2. **Error exit with success code.** Any CDC stream read error hits the `TODO` at `main.rs:1447-1452`: log, `break`, final checkpoint, `Ok(())`. A transient network blip ends replication with exit code 0.
3. **Data loss under producer failure.** CDC send failures are logged and swallowed (`main.rs:1414-1422`), then `progress.last_position` advances unconditionally (`main.rs:1425`) and gets checkpointed. Restart resumes *past* the lost events. Additionally, the platform's `BatchAck` is parsed but discarded (`main.rs:766-773`); an HTTP 200 with an error body counts as delivered (`ack.is_ok()` has no production callers).
4. **Frozen flush LSN.** `ReplicationStream::update_flushed_lsn`/`update_processed_lsn` have no production callers; `StandbyStatusUpdate` forever reports the start LSN, so `pg_replication_slots.confirmed_flush_lsn` never advances and PostgreSQL never releases WAL. The WAL monitor's drop-slot-and-exit is currently the only backstop for a slot that structurally cannot progress.

The architectural root of (1) and (4): `start_cdc` moves the `ReplicationStream` into an opaque `Stream` closure. "No event yet" is unrepresentable in `Stream<Item = Result<ChangeEvent>>`, and the orchestrator has no handle to feed acknowledgments back. (A side effect: `stop_cdc` takes `self.replication_stream`, which this path never populates — it is a silent no-op.)

## Target Semantics

**At-least-once delivery end-to-end**, with effective exactly-once provided by deterministic dedup identities at the platform boundary. Concretely:

- An event's LSN is checkpointed and acknowledged to PostgreSQL **only after** the platform has confirmed receipt (2xx + clean `BatchAck`).
- The resume watermark only advances at **transaction commit boundaries**, so a restart never resumes mid-transaction.
- Duplicates are possible (crash between platform-ack and checkpoint write; snapshot table replay); they are absorbed by deterministic dedup identities (see Deliverable 4).
- A CDC halt is always loud: nonzero exit, never a success code, never a healthy-looking busy-loop.

## Deliverable 1: Pull-based `CdcSession` (replaces the CDC stream adapter)

Replace the `try_stream!` adapter with a session object the orchestrator owns and drives directly:

```rust
pub struct CdcSession { /* owns ReplicationStream, config, last_acked_lsn, backoff state */ }

pub enum CdcPoll {
    Event(ChangeEvent),   // decoded DML or Begin/Commit
    Idle,                 // read timeout elapsed; normal, poll again
    Keepalive,            // server keepalive processed (status reply sent if requested)
}

impl CdcSession {
    pub async fn next(&mut self) -> Result<CdcPoll>;   // Err = stream failure after internal reconnect attempts exhausted
    pub fn ack(&mut self, lsn: u64);                    // advance flushed/processed watermark (commit-boundary LSNs only)
    pub async fn shutdown(self) -> Result<()>;          // graceful: final status update, close
}
```

- `Idle` and `Keepalive` are ordinary poll outcomes — the idle-death class of bug becomes unrepresentable.
- `ack()` calls `ReplicationStream::update_flushed_lsn`/`update_processed_lsn`; the session's periodic `StandbyStatusUpdate` (existing 10s cadence in `CdcClient`) then reports the true watermark. Fixes Problem 4 with the existing plumbing — the setters already exist and already propagate to `CdcClient`; they just have no callers today.
- `SourceConnector::start_cdc` changes signature to return the session (or an equivalent handle). The trait has no other implementors or consumers (multi-source is explicitly deferred in the vision), so this is a contained change. `stop_cdc` is subsumed by `CdcSession::shutdown` and removed or made real.

## Deliverable 2: Reconnect with backoff inside the session

On a read/protocol error, `CdcSession::next` internally reconnects: tear down the connection, reconnect with exponential backoff + jitter, `START_REPLICATION` from `last_acked_lsn`, and resume polling. Reuses the `RetryStrategy` from `scry-backfill-core::resilience` and is bounded by `resilience.connection_retry_timeout_secs` (the same window `connect_with_retry` honors today). Behavior:

- Each successful reconnect increments `cdc_stream_restarts` (the metric finally measures restarts that actually restart).
- If the retry window is exhausted, `next()` returns `Err`; the orchestrator saves progress and **exits nonzero**. Resolves the `main.rs:1451` TODO; eliminates Problem 2.
- Reconnecting from `last_acked_lsn` (not `last_received_lsn`) means unacked in-flight events are redelivered — correct under at-least-once.

## Deliverable 3: Ack-gated checkpointing in the orchestrator

Rework `run_cdc_phase`'s event handling:

1. `send_events_batch` becomes strict: non-2xx **and** `BatchAck` error bodies are failures (`ack.is_ok()` gets its first production caller). Applies to snapshot and DDL sends too — one shared semantics.
2. On confirmed delivery of an event at a **commit boundary**: update `watermark = commit_lsn`, call `session.ack(watermark)`, set `progress.last_position = watermark`. Between commits, delivered events update counters but not the watermark.
3. On send failure (after the producer's internal transient retries): **hold position** — do not advance `progress.last_position`, do not `ack()`. Retry the send with exponential backoff up to a new config knob `producer.outage_retry_timeout_secs` (default 300). If exhausted: save progress (still at the last acked commit), **exit nonzero**. Supervisor restart resumes with no loss. (Decision: bounded-retry-then-exit over retry-forever or disk spooling; spooling is the deferred DLQ.)
4. The periodic checkpoint write persists only acked watermarks. A crash at any point loses no data; it can only cause redelivery of unacked events.

Note for Pillar 2: CDC currently sends **one event per HTTP round trip** (`main.rs:1413-1414`). Ack-gating makes that latency-visible. This spec keeps per-event sends (correctness first); transaction-scoped micro-batching is named as the first Pillar 2 backpressure/throughput work item.

## Deliverable 4: Deterministic delivery identity (platform touchpoint)

New finding beyond the vision doc: the NATS dedup key is `{source_id}-{sequence_number}` where the sequence is `control_batch_seq`, an **in-memory counter starting at 0 each process start** (`main.rs:756-758`). Consequences: (a) after a restart, re-sent events carry *new* sequence numbers — the dedup layer cannot recognize them as duplicates; (b) a restarted process re-issues low sequence numbers — within the NATS dedup window, *new* events can be falsely dropped as duplicates of old ones.

Work:

1. **CDC batch identity derived from content**: dedup ID becomes `{source_id}-cdc-{commit_lsn}-{lsn}` (or equivalent LSN-deterministic scheme) so redelivery after crash/reconnect dedups correctly and restarts cannot collide.
2. **Snapshot identity defined explicitly.** Snapshot restart replays whole tables (per the vision, per-row checkpointing is deferred). Options to evaluate in implementation planning, with the CDC Applicator's behavior as the deciding input: LSN+table+row-ordinal dedup IDs, or applicator-side idempotent apply (upsert/truncate-before-replay on table restart). The spec requires that **one** of these is verified to hold, not assumed.
3. **Verification against scry-platform**: an integration check that (a) a re-sent CDC batch with the same identity is applied once, (b) a snapshot table replay does not duplicate rows in the shadow. Any platform-side change this requires is named in the implementation plan as a scry-platform work item (in-scope per the vision's interface rule).

## Deliverable 5: Orchestrator test harness

This is where the Foundation spec's deliberately-deferred orchestrator tests land, written against the fixed semantics:

- **Unit (no Docker), against a mock producer** (`mockall` is already a dev-dependency): ack advances watermark; failed send holds watermark; `BatchAck` error body is a failure; commit-boundary-only advancement; resume-from-checkpoint math; outage deadline triggers nonzero-exit path.
- **Integration (Docker), orchestrator ↔ scry-test-receiver** — its first actual use by any test:
  - *Idle survival*: CDC stays live across a quiet period ≫ the read timeout, then captures a subsequent write. (Timeouts made configurable so the test compresses "10 minutes" into seconds.)
  - *Kill-and-resume*: SIGKILL mid-CDC, restart, no gaps and no unabsorbed duplicates at the receiver.
  - *Producer outage*: stop the receiver mid-stream, restart it within the deadline → zero loss; keep it down past the deadline → nonzero exit with watermark intact.
  - *WAL release*: `pg_replication_slots.confirmed_flush_lsn` advances during steady-state CDC.

## Config Changes

- New: `producer.outage_retry_timeout_secs` (default 300) — post-transient-retry outage deadline before nonzero exit.
- New: CDC read timeout and status-update interval become configurable (currently hard-coded in `CdcClient`) — needed for test compression; defaults preserve current behavior.
- Per the config pattern: struct fields, `Default` impls, `set_default()` in `Config::load()`, CLAUDE.md docs.

## Success Criteria (from the vision, made concrete)

1. A CDC run survives a quiet source (≫ read timeout), a producer restart, and a killed-and-restarted backfill process with **zero lost events**, verified against scry-test-receiver's record of everything received.
2. `confirmed_flush_lsn` advances during steady-state CDC; WAL on the source does not grow unboundedly under normal operation.
3. No code path ends CDC with exit code 0 except operator-requested shutdown.
4. Redelivered CDC batches and replayed snapshot tables produce no duplicates in the shadow (dedup contract verified, not assumed).
5. All of the above enforced by the Deliverable 5 tests in CI (integration job).

## Out of Scope

- Transaction-scoped micro-batching / HTTP pipelining (named Pillar 2 hook), circuit breaker wiring (Pillar 2), bounded-queue backpressure (Pillar 2).
- Honest LSN gauges and CDC-liveness health checks (Pillar 3) — though this spec creates the real ack points Pillar 3 will read from.
- Disk spooling of unacked events (deferred DLQ decision).
- Per-row snapshot checkpointing (deferred; table replay + dedup identity covers correctness).

## Risks

- **`SourceConnector` trait change** ripples into `scry-backfill-core`. Contained: no other implementors; the CDC-related trait surface simply becomes honest about the session model.
- **Dedup contract may require platform changes** (receiver dedup-ID extraction, applicator idempotency). Flagged as cross-repo work up front; Deliverable 4's verification decides how much is needed before Deliverables 1–3 can claim end-to-end success.
- **Commit-boundary watermarking with very large transactions** delays acknowledgment (WAL held until commit delivered). Acceptable: PostgreSQL's own logical replication has the same property; the WAL monitor guards the pathological case.
