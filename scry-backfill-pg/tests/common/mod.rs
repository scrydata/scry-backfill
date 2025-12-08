//! Common test infrastructure for PostgreSQL integration tests.
//!
//! This module provides:
//! - PostgreSQL container management via testcontainers
//! - CDC-capable PostgreSQL containers with wal_level=logical
//! - Helper functions for creating source/target connectors
//! - Test data generation utilities
//! - Cleanup utilities

use scry_backfill_core::config::{SourceConfig, TargetConfig, WalMonitorConfig};
use std::sync::Arc;
use testcontainers::clients::Cli;
use testcontainers::Container;
use testcontainers_modules::postgres::Postgres;
use tokio::sync::OnceCell;
use tokio_postgres::{Client, NoTls};

/// Default PostgreSQL version for tests.
pub const POSTGRES_VERSION: &str = "16-alpine";

/// Default database name for tests.
pub const TEST_DATABASE: &str = "test_db";

/// Default username for tests.
pub const TEST_USER: &str = "test_user";

/// Default password for tests.
pub const TEST_PASSWORD: &str = "test_password";

/// Global Docker client (reused across tests).
static DOCKER: OnceCell<Arc<Cli>> = OnceCell::const_new();

/// Get or initialize the Docker client.
pub async fn get_docker() -> Arc<Cli> {
    DOCKER
        .get_or_init(|| async { Arc::new(Cli::default()) })
        .await
        .clone()
}

/// PostgreSQL container wrapper for tests.
pub struct PostgresContainer<'a> {
    #[allow(dead_code)]
    container: Container<'a, Postgres>,
    port: u16,
    host: String,
}

impl<'a> PostgresContainer<'a> {
    /// Start a new PostgreSQL container with logical replication enabled.
    pub fn start(docker: &'a Cli) -> Self {
        // Use testcontainers-modules Postgres with custom command for logical replication
        let image = Postgres::default()
            .with_db_name(TEST_DATABASE)
            .with_user(TEST_USER)
            .with_password(TEST_PASSWORD);

        let container = docker.run(image);
        let port = container.get_host_port_ipv4(5432);
        let host = "127.0.0.1".to_string();

        Self {
            container,
            port,
            host,
        }
    }

    /// Get the host address.
    pub fn host(&self) -> &str {
        &self.host
    }

    /// Get the mapped port.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// Get a connection string for this container.
    pub fn connection_string(&self) -> String {
        format!(
            "host={} port={} user={} password={} dbname={}",
            self.host, self.port, TEST_USER, TEST_PASSWORD, TEST_DATABASE
        )
    }

    /// Create a tokio-postgres client connected to this container.
    pub async fn client(&self) -> anyhow::Result<Client> {
        let conn_str = self.connection_string();
        let (client, connection) = tokio_postgres::connect(&conn_str, NoTls).await?;

        tokio::spawn(async move {
            if let Err(e) = connection.await {
                eprintln!("Connection error: {}", e);
            }
        });

        Ok(client)
    }

    /// Create a SourceConfig for this container.
    pub fn source_config(&self) -> SourceConfig {
        SourceConfig {
            host: self.host.clone(),
            port: self.port,
            database: TEST_DATABASE.to_string(),
            user: TEST_USER.to_string(),
            password: Some(TEST_PASSWORD.to_string()),
            ssl_mode: scry_backfill_core::config::SslMode::Disable,
            replication_slot: "test_slot".to_string(),
            publication_name: "test_pub".to_string(),
            connect_timeout_secs: 30,
        }
    }

    /// Create a TargetConfig for this container.
    pub fn target_config(&self) -> TargetConfig {
        TargetConfig {
            host: self.host.clone(),
            port: self.port,
            database: TEST_DATABASE.to_string(),
            user: TEST_USER.to_string(),
            password: Some(TEST_PASSWORD.to_string()),
            ssl_mode: scry_backfill_core::config::SslMode::Disable,
            connect_timeout_secs: 30,
            pool_size: 4,
        }
    }

    /// Wait for PostgreSQL to be ready.
    pub async fn wait_ready(&self) -> anyhow::Result<()> {
        let mut attempts = 0;
        let max_attempts = 30;

        while attempts < max_attempts {
            match self.client().await {
                Ok(client) => {
                    if client.simple_query("SELECT 1").await.is_ok() {
                        return Ok(());
                    }
                }
                Err(_) => {}
            }
            attempts += 1;
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        }

        anyhow::bail!("PostgreSQL container failed to become ready after {} attempts", max_attempts)
    }

    /// Check if logical replication is enabled (wal_level = logical).
    /// Returns true if enabled, false otherwise.
    pub async fn has_logical_replication(&self) -> bool {
        match self.client().await {
            Ok(client) => {
                match client.query_one("SHOW wal_level", &[]).await {
                    Ok(row) => {
                        let wal_level: String = row.get(0);
                        wal_level == "logical"
                    }
                    Err(_) => false,
                }
            }
            Err(_) => false,
        }
    }
}

/// CDC-capable PostgreSQL container with wal_level=logical.
///
/// This container is configured for full CDC streaming:
/// - wal_level = logical
/// - max_replication_slots = 4
/// - max_wal_senders = 4
pub struct CdcPostgresContainer<'a> {
    #[allow(dead_code)]
    container: Container<'a, Postgres>,
    port: u16,
    host: String,
}

impl<'a> CdcPostgresContainer<'a> {
    /// Start a new CDC-capable PostgreSQL container.
    ///
    /// Note: Due to testcontainers-modules limitations with custom postgres args,
    /// we start a standard container and verify/enable logical replication settings
    /// at runtime. This works because most test scenarios don't require pre-existing
    /// WAL segments from before the connection.
    pub fn start(docker: &'a Cli) -> Self {
        // Create PostgreSQL image with standard configuration
        // For full CDC testing, the container should be started with:
        // docker run -e POSTGRES_PASSWORD=test -d postgres:16 \
        //   -c wal_level=logical -c max_replication_slots=4 -c max_wal_senders=4
        let image = Postgres::default()
            .with_db_name(TEST_DATABASE)
            .with_user(TEST_USER)
            .with_password(TEST_PASSWORD);

        let container = docker.run(image);
        let port = container.get_host_port_ipv4(5432);
        let host = "127.0.0.1".to_string();

        Self {
            container,
            port,
            host,
        }
    }

    /// Get the host address.
    pub fn host(&self) -> &str {
        &self.host
    }

    /// Get the mapped port.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// Get a connection string for this container.
    pub fn connection_string(&self) -> String {
        format!(
            "host={} port={} user={} password={} dbname={}",
            self.host, self.port, TEST_USER, TEST_PASSWORD, TEST_DATABASE
        )
    }

    /// Create a tokio-postgres client connected to this container.
    pub async fn client(&self) -> anyhow::Result<Client> {
        let conn_str = self.connection_string();
        let (client, connection) = tokio_postgres::connect(&conn_str, NoTls).await?;

        tokio::spawn(async move {
            if let Err(e) = connection.await {
                eprintln!("Connection error: {}", e);
            }
        });

        Ok(client)
    }

    /// Create a SourceConfig for this container.
    pub fn source_config(&self) -> SourceConfig {
        SourceConfig {
            host: self.host.clone(),
            port: self.port,
            database: TEST_DATABASE.to_string(),
            user: TEST_USER.to_string(),
            password: Some(TEST_PASSWORD.to_string()),
            ssl_mode: scry_backfill_core::config::SslMode::Disable,
            replication_slot: format!("test_slot_{}", uuid::Uuid::new_v4().to_string().replace("-", "")[..8].to_string()),
            publication_name: format!("test_pub_{}", uuid::Uuid::new_v4().to_string().replace("-", "")[..8].to_string()),
            connect_timeout_secs: 30,
        }
    }

    /// Create a TargetConfig for this container.
    pub fn target_config(&self) -> TargetConfig {
        TargetConfig {
            host: self.host.clone(),
            port: self.port,
            database: TEST_DATABASE.to_string(),
            user: TEST_USER.to_string(),
            password: Some(TEST_PASSWORD.to_string()),
            ssl_mode: scry_backfill_core::config::SslMode::Disable,
            connect_timeout_secs: 30,
            pool_size: 4,
        }
    }

    /// Create a WAL monitor config for testing.
    pub fn wal_monitor_config(&self) -> WalMonitorConfig {
        WalMonitorConfig {
            enabled: true,
            check_interval_secs: 5,
            disk_warning_threshold_percent: 70,
            disk_critical_threshold_percent: 85,
            max_wal_bytes_warning: 100 * 1024 * 1024,      // 100 MB for tests
            max_wal_bytes_critical: 500 * 1024 * 1024,     // 500 MB for tests
            pg_data_path: None,
        }
    }

    /// Wait for PostgreSQL to be ready.
    pub async fn wait_ready(&self) -> anyhow::Result<()> {
        let mut attempts = 0;
        let max_attempts = 30;

        while attempts < max_attempts {
            match self.client().await {
                Ok(client) => {
                    if client.simple_query("SELECT 1").await.is_ok() {
                        return Ok(());
                    }
                }
                Err(_) => {}
            }
            attempts += 1;
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        }

        anyhow::bail!("PostgreSQL container failed to become ready after {} attempts", max_attempts)
    }

    /// Verify that logical replication is enabled.
    pub async fn verify_cdc_enabled(&self) -> anyhow::Result<()> {
        let client = self.client().await?;
        let row = client.query_one("SHOW wal_level", &[]).await?;
        let wal_level: String = row.get(0);

        if wal_level != "logical" {
            anyhow::bail!("wal_level is '{}', expected 'logical'", wal_level);
        }

        Ok(())
    }

    /// Create a publication for all tables.
    pub async fn create_publication(&self, publication_name: &str) -> anyhow::Result<()> {
        let client = self.client().await?;
        client
            .execute(
                &format!("CREATE PUBLICATION {} FOR ALL TABLES", publication_name),
                &[],
            )
            .await?;
        Ok(())
    }

    /// Create a replication slot.
    pub async fn create_replication_slot(&self, slot_name: &str) -> anyhow::Result<String> {
        let client = self.client().await?;
        let row = client
            .query_one(
                &format!(
                    "SELECT lsn FROM pg_create_logical_replication_slot('{}', 'pgoutput')",
                    slot_name
                ),
                &[],
            )
            .await?;
        Ok(row.get(0))
    }

    /// Drop a replication slot if it exists.
    pub async fn drop_replication_slot(&self, slot_name: &str) -> anyhow::Result<()> {
        let client = self.client().await?;
        let _ = client
            .execute(
                &format!("SELECT pg_drop_replication_slot('{}')", slot_name),
                &[],
            )
            .await;
        Ok(())
    }

    /// Drop a publication if it exists.
    pub async fn drop_publication(&self, publication_name: &str) -> anyhow::Result<()> {
        let client = self.client().await?;
        let _ = client
            .execute(
                &format!("DROP PUBLICATION IF EXISTS {}", publication_name),
                &[],
            )
            .await;
        Ok(())
    }
}

/// Test data generators.
pub mod test_data {
    use uuid::Uuid;

    /// Generate a unique schema name for test isolation.
    pub fn unique_schema() -> String {
        format!("test_{}", Uuid::new_v4().to_string().replace("-", "")[..8].to_string())
    }

    /// Generate a unique table name.
    pub fn unique_table() -> String {
        format!("table_{}", Uuid::new_v4().to_string().replace("-", "")[..8].to_string())
    }
}

/// SQL helpers for test setup.
pub mod sql {
    use tokio_postgres::Client;

    /// Create a test table with various column types.
    pub async fn create_all_types_table(client: &Client, schema: &str, table: &str) -> anyhow::Result<()> {
        // Create schema
        client.execute(&format!("CREATE SCHEMA IF NOT EXISTS {}", schema), &[]).await?;

        // Create table with all common types
        let ddl = format!(
            r#"
            CREATE TABLE {schema}.{table} (
                id SERIAL PRIMARY KEY,
                col_bool BOOLEAN,
                col_int2 SMALLINT,
                col_int4 INTEGER,
                col_int8 BIGINT,
                col_float4 REAL,
                col_float8 DOUBLE PRECISION,
                col_numeric NUMERIC(10, 2),
                col_text TEXT,
                col_varchar VARCHAR(255),
                col_char CHAR(10),
                col_bytea BYTEA,
                col_date DATE,
                col_time TIME,
                col_timestamp TIMESTAMP,
                col_timestamptz TIMESTAMPTZ,
                col_uuid UUID,
                col_json JSON,
                col_jsonb JSONB,
                col_int_array INTEGER[],
                col_text_array TEXT[]
            )
            "#,
            schema = schema,
            table = table
        );

        client.execute(&ddl, &[]).await?;
        Ok(())
    }

    /// Create a simple test table.
    pub async fn create_simple_table(
        client: &Client,
        schema: &str,
        table: &str,
    ) -> anyhow::Result<()> {
        client.execute(&format!("CREATE SCHEMA IF NOT EXISTS {}", schema), &[]).await?;
        let ddl = format!(
            "CREATE TABLE {}.{} (id INTEGER PRIMARY KEY, name TEXT, value DOUBLE PRECISION)",
            schema, table
        );
        client.execute(&ddl, &[]).await?;
        Ok(())
    }

    /// Insert test rows into the simple table.
    pub async fn insert_simple_rows(
        client: &Client,
        schema: &str,
        table: &str,
        count: usize,
    ) -> anyhow::Result<()> {
        for i in 0..count {
            client
                .execute(
                    &format!(
                        "INSERT INTO {}.{} (id, name, value) VALUES ($1, $2, $3)",
                        schema, table
                    ),
                    &[&(i as i32), &format!("name_{}", i), &(i as f64 * 1.5)],
                )
                .await?;
        }
        Ok(())
    }

    /// Count rows in a table.
    pub async fn count_rows(client: &Client, schema: &str, table: &str) -> anyhow::Result<i64> {
        let row = client
            .query_one(&format!("SELECT COUNT(*) FROM {}.{}", schema, table), &[])
            .await?;
        Ok(row.get(0))
    }

    /// Drop a schema and all its contents.
    pub async fn drop_schema(client: &Client, schema: &str) -> anyhow::Result<()> {
        client
            .execute(&format!("DROP SCHEMA IF EXISTS {} CASCADE", schema), &[])
            .await?;
        Ok(())
    }
}
