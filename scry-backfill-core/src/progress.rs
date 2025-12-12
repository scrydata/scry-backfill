//! File-based progress checkpoint storage.
//!
//! Provides persistent checkpoint storage using JSON files with atomic writes.

use anyhow::{Context, Result};
use std::fs;
use std::path::{Path, PathBuf};

use crate::protocol::Progress;

/// Default checkpoint directory.
pub const DEFAULT_CHECKPOINT_DIR: &str = ".scry-backfill";

/// Default checkpoint filename.
pub const DEFAULT_CHECKPOINT_FILE: &str = "checkpoint.json";

/// Get the default checkpoint path.
pub fn default_checkpoint_path() -> PathBuf {
    PathBuf::from(DEFAULT_CHECKPOINT_DIR).join(DEFAULT_CHECKPOINT_FILE)
}

/// Save progress to a JSON file.
///
/// Uses atomic write (temp file + rename) to prevent corruption.
pub fn save_progress(path: &Path, progress: &Progress) -> Result<()> {
    // Ensure parent directory exists
    if let Some(parent) = path.parent() {
        if !parent.exists() {
            fs::create_dir_all(parent)
                .with_context(|| format!("Failed to create checkpoint directory: {:?}", parent))?;
        }
    }

    // Serialize to JSON with pretty formatting
    let json = serde_json::to_string_pretty(progress)
        .context("Failed to serialize progress to JSON")?;

    // Write to temp file first (atomic write pattern)
    let temp_path = path.with_extension("json.tmp");
    fs::write(&temp_path, &json)
        .with_context(|| format!("Failed to write temp checkpoint file: {:?}", temp_path))?;

    // Atomic rename
    fs::rename(&temp_path, path)
        .with_context(|| format!("Failed to rename checkpoint file to: {:?}", path))?;

    tracing::debug!(path = ?path, "Saved progress checkpoint");
    Ok(())
}

/// Load progress from a JSON file.
///
/// Returns `Ok(None)` if the file doesn't exist.
pub fn load_progress(path: &Path) -> Result<Option<Progress>> {
    if !path.exists() {
        tracing::debug!(path = ?path, "No checkpoint file found");
        return Ok(None);
    }

    let json = fs::read_to_string(path)
        .with_context(|| format!("Failed to read checkpoint file: {:?}", path))?;

    let progress: Progress = serde_json::from_str(&json)
        .with_context(|| format!("Failed to parse checkpoint file: {:?}", path))?;

    tracing::info!(
        path = ?path,
        state = %progress.state,
        position = ?progress.last_position,
        "Loaded progress checkpoint"
    );

    Ok(Some(progress))
}

/// Delete checkpoint file if it exists.
pub fn delete_checkpoint(path: &Path) -> Result<()> {
    if path.exists() {
        fs::remove_file(path)
            .with_context(|| format!("Failed to delete checkpoint file: {:?}", path))?;
        tracing::info!(path = ?path, "Deleted checkpoint file");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{BackfillState, ReplicationPosition, TableRef};
    use tempfile::TempDir;

    #[test]
    fn test_save_and_load_progress() {
        let temp_dir = TempDir::new().expect("create temp dir");
        let checkpoint_path = temp_dir.path().join("checkpoint.json");

        // Create progress
        let mut progress = Progress::new();
        progress.state = BackfillState::Streaming;
        progress.last_position = Some(ReplicationPosition::new(12345));
        progress.completed_tables = vec![TableRef::public("users"), TableRef::public("orders")];
        progress.cdc_events_processed = 1000;

        // Save
        save_progress(&checkpoint_path, &progress).expect("save progress");

        // Verify file exists
        assert!(checkpoint_path.exists());

        // Load
        let loaded = load_progress(&checkpoint_path)
            .expect("load progress")
            .expect("should have progress");

        assert_eq!(loaded.state, BackfillState::Streaming);
        assert_eq!(loaded.last_position, Some(ReplicationPosition::new(12345)));
        assert_eq!(loaded.completed_tables.len(), 2);
        assert_eq!(loaded.cdc_events_processed, 1000);
    }

    #[test]
    fn test_load_nonexistent_returns_none() {
        let temp_dir = TempDir::new().expect("create temp dir");
        let checkpoint_path = temp_dir.path().join("nonexistent.json");

        let result = load_progress(&checkpoint_path).expect("load progress");
        assert!(result.is_none());
    }

    #[test]
    fn test_creates_parent_directories() {
        let temp_dir = TempDir::new().expect("create temp dir");
        let checkpoint_path = temp_dir.path().join("nested").join("dir").join("checkpoint.json");

        let progress = Progress::new();
        save_progress(&checkpoint_path, &progress).expect("save progress");

        assert!(checkpoint_path.exists());
    }

    #[test]
    fn test_delete_checkpoint() {
        let temp_dir = TempDir::new().expect("create temp dir");
        let checkpoint_path = temp_dir.path().join("checkpoint.json");

        // Create and save
        let progress = Progress::new();
        save_progress(&checkpoint_path, &progress).expect("save progress");
        assert!(checkpoint_path.exists());

        // Delete
        delete_checkpoint(&checkpoint_path).expect("delete checkpoint");
        assert!(!checkpoint_path.exists());
    }

    #[test]
    fn test_delete_nonexistent_is_ok() {
        let temp_dir = TempDir::new().expect("create temp dir");
        let checkpoint_path = temp_dir.path().join("nonexistent.json");

        // Should not error
        delete_checkpoint(&checkpoint_path).expect("delete checkpoint");
    }
}
