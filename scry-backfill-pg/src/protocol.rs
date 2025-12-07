//! PostgreSQL implementation of the BackfillProtocol trait.

use anyhow::Result;
use async_trait::async_trait;
use scry_backfill_core::config::{SourceConfig, TargetConfig};
use scry_backfill_core::protocol::{BackfillProtocol, SourceConnector, TargetWriter};

use crate::source::PostgresSourceConnector;
use crate::target::PostgresTargetWriter;

/// PostgreSQL implementation of BackfillProtocol.
pub struct PostgresBackfillProtocol;

impl PostgresBackfillProtocol {
    /// Create a new PostgreSQL protocol implementation.
    pub fn new() -> Self {
        Self
    }
}

impl Default for PostgresBackfillProtocol {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl BackfillProtocol for PostgresBackfillProtocol {
    fn name(&self) -> &'static str {
        "postgres"
    }

    fn default_port(&self) -> u16 {
        5432
    }

    fn create_source_connector(
        &self,
        config: &SourceConfig,
    ) -> Result<Box<dyn SourceConnector>> {
        Ok(Box::new(PostgresSourceConnector::new(config.clone())))
    }

    fn create_target_writer(&self, config: &TargetConfig) -> Result<Box<dyn TargetWriter>> {
        Ok(Box::new(PostgresTargetWriter::new(config.clone())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_protocol_name() {
        let protocol = PostgresBackfillProtocol::new();
        assert_eq!(protocol.name(), "postgres");
        assert_eq!(protocol.default_port(), 5432);
    }
}
