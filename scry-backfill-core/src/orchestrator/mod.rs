//! Hybrid backfill orchestrator.
//!
//! Manages the state machine for snapshot + CDC replication:
//! - Idle → Snapshotting → Streaming → (loop)
//! - Error handling and recovery
//! - Progress checkpointing

// TODO: Implement orchestrator
// - State machine (Idle, Snapshotting, Streaming, Paused, Error)
// - Table iteration for snapshot
// - CDC stream management
// - Checkpoint coordination
