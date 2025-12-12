//! File-based progress checkpoint storage.
//!
//! Provides persistent checkpoint storage using JSON files with atomic writes.

use anyhow::{Context, Result};
use std::fs;
use std::path::{Path, PathBuf};

use crate::protocol::Progress;

/// System-level checkpoint directory (used by Docker/production).
pub const SYSTEM_CHECKPOINT_DIR: &str = "/var/lib/scry-backfill";

/// Default checkpoint directory (relative fallback).
pub const DEFAULT_CHECKPOINT_DIR: &str = ".scry-backfill";

/// Default checkpoint filename.
pub const DEFAULT_CHECKPOINT_FILE: &str = "checkpoint.json";

/// Get the default checkpoint path using priority-based resolution.
///
/// Priority order:
/// 1. `/var/lib/scry-backfill/checkpoint.json` - if directory exists (Docker/production)
/// 2. `~/.scry-backfill/checkpoint.json` - if home directory available
/// 3. `.scry-backfill/checkpoint.json` - relative fallback
pub fn default_checkpoint_path() -> PathBuf {
    // Priority 1: System directory (Docker/production)
    let system_dir = Path::new(SYSTEM_CHECKPOINT_DIR);
    if system_dir.exists() {
        return system_dir.join(DEFAULT_CHECKPOINT_FILE);
    }

    // Priority 2: User home directory
    if let Some(home) = dirs::home_dir() {
        return home.join(DEFAULT_CHECKPOINT_DIR).join(DEFAULT_CHECKPOINT_FILE);
    }

    // Priority 3: Relative fallback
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

    #[test]
    fn test_default_checkpoint_path_is_writable() {
        // Get the default checkpoint path
        let checkpoint_path = default_checkpoint_path();

        // Verify the path is not empty and has a filename
        assert!(
            checkpoint_path.file_name().is_some(),
            "Default checkpoint path should have a filename"
        );

        // The path should be absolute (either system dir or home dir)
        // or relative (fallback case)
        // In any case, let's verify we can create the parent directory and write to it
        let parent = checkpoint_path.parent().expect("checkpoint path should have parent");

        // Create parent directory if it doesn't exist
        if !parent.exists() {
            fs::create_dir_all(parent).expect("should be able to create checkpoint directory");
        }

        // Verify we can write a test file
        let test_file = parent.join(".write_test");
        fs::write(&test_file, "test").expect("should be able to write to checkpoint directory");

        // Clean up test file
        let _ = fs::remove_file(&test_file);
    }

    #[test]
    fn test_default_checkpoint_path_priority() {
        let path = default_checkpoint_path();

        // The path should end with checkpoint.json
        assert_eq!(
            path.file_name().and_then(|f| f.to_str()),
            Some(DEFAULT_CHECKPOINT_FILE)
        );

        // If /var/lib/scry-backfill exists, it should be used
        // Otherwise it should be in home dir or relative
        let system_dir = Path::new(SYSTEM_CHECKPOINT_DIR);
        if system_dir.exists() {
            assert!(
                path.starts_with(SYSTEM_CHECKPOINT_DIR),
                "When system dir exists, checkpoint should be in system dir"
            );
        } else if let Some(home) = dirs::home_dir() {
            assert!(
                path.starts_with(&home),
                "When home dir available, checkpoint should be in home dir"
            );
        } else {
            assert!(
                path.starts_with(DEFAULT_CHECKPOINT_DIR),
                "Fallback should use relative path"
            );
        }
    }
}
