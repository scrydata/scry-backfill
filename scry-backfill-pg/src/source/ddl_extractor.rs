//! DDL extraction from PostgreSQL system catalogs.
//!
//! Extracts CREATE TABLE, indexes, constraints, triggers, and views as idempotent SQL statements
//! for schema replication to shadow databases.

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use tokio_postgres::Client;
use tracing::{debug, info};

/// Type of DDL object being extracted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DdlObjectType {
    Extension,
    Schema,
    Function,
    Type,
    Sequence,
    Table,
    Index,
    Constraint,
    ForeignKey,
    Trigger,
    View,
}

impl std::fmt::Display for DdlObjectType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Extension => write!(f, "Extension"),
            Self::Schema => write!(f, "Schema"),
            Self::Function => write!(f, "Function"),
            Self::Type => write!(f, "Type"),
            Self::Sequence => write!(f, "Sequence"),
            Self::Table => write!(f, "Table"),
            Self::Index => write!(f, "Index"),
            Self::Constraint => write!(f, "Constraint"),
            Self::ForeignKey => write!(f, "ForeignKey"),
            Self::Trigger => write!(f, "Trigger"),
            Self::View => write!(f, "View"),
        }
    }
}

/// A DDL statement for schema replication.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DdlStatement {
    /// Type of DDL object.
    pub object_type: DdlObjectType,
    /// Schema containing the object.
    pub schema: String,
    /// Object name.
    pub object_name: String,
    /// The raw SQL DDL statement to execute.
    pub sql: String,
}

impl DdlStatement {
    /// Create a new DDL statement.
    pub fn new(
        object_type: DdlObjectType,
        schema: impl Into<String>,
        object_name: impl Into<String>,
        sql: impl Into<String>,
    ) -> Self {
        Self {
            object_type,
            schema: schema.into(),
            object_name: object_name.into(),
            sql: sql.into(),
        }
    }
}

/// Extracts DDL statements from PostgreSQL system catalogs.
pub struct DdlExtractor<'a> {
    client: &'a Client,
}

impl<'a> DdlExtractor<'a> {
    /// Create a new DDL extractor.
    pub fn new(client: &'a Client) -> Self {
        Self { client }
    }

    /// Extract all installed extensions (except system extensions).
    ///
    /// Extensions must be created before any DDL that depends on them
    /// (e.g., tables using uuid_generate_v4() from uuid-ossp).
    pub async fn extract_extensions(&self) -> Result<Vec<DdlStatement>> {
        let rows = self
            .client
            .query(
                r#"
                SELECT extname
                FROM pg_extension
                WHERE extname NOT IN ('plpgsql')
                ORDER BY extname
                "#,
                &[],
            )
            .await
            .context("Failed to query extensions")?;

        let statements: Vec<DdlStatement> = rows
            .iter()
            .map(|row| {
                let name: String = row.get(0);
                // CREATE EXTENSION IF NOT EXISTS is idempotent
                let sql = format!("CREATE EXTENSION IF NOT EXISTS \"{}\";", name.replace('"', "\"\""));
                DdlStatement::new(DdlObjectType::Extension, "pg_catalog", &name, sql)
            })
            .collect();

        info!(count = statements.len(), "Extracted extensions");
        Ok(statements)
    }

    /// Extract all schemas (except system schemas).
    pub async fn extract_schemas(&self) -> Result<Vec<DdlStatement>> {
        let rows = self
            .client
            .query(
                r#"
                SELECT nspname
                FROM pg_namespace
                WHERE nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
                  AND nspname NOT LIKE 'pg_temp_%'
                  AND nspname NOT LIKE 'pg_toast_temp_%'
                ORDER BY nspname
                "#,
                &[],
            )
            .await
            .context("Failed to query schemas")?;

        let statements: Vec<DdlStatement> = rows
            .iter()
            .map(|row| {
                let schema: String = row.get(0);
                let sql = format!("CREATE SCHEMA IF NOT EXISTS {};", quote_ident(&schema));
                DdlStatement::new(DdlObjectType::Schema, &schema, &schema, sql)
            })
            .collect();

        info!(count = statements.len(), "Extracted schemas");
        Ok(statements)
    }

    /// Extract all user-defined functions and procedures.
    ///
    /// Functions must be created before triggers that depend on them.
    /// Uses `pg_get_functiondef()` to get complete, executable CREATE statements.
    pub async fn extract_functions(&self) -> Result<Vec<DdlStatement>> {
        let rows = self
            .client
            .query(
                r#"
                SELECT
                    n.nspname AS schema,
                    p.proname AS name,
                    p.prokind AS kind,
                    pg_get_functiondef(p.oid) AS definition
                FROM pg_proc p
                JOIN pg_namespace n ON n.oid = p.pronamespace
                WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
                  AND p.prokind IN ('f', 'p')
                ORDER BY n.nspname, p.proname
                "#,
                &[],
            )
            .await
            .context("Failed to query functions")?;

        let statements: Vec<DdlStatement> = rows
            .iter()
            .map(|row| {
                let schema: String = row.get(0);
                let name: String = row.get(1);
                let kind: i8 = row.get(2);
                let definition: String = row.get(3);

                // pg_get_functiondef returns CREATE FUNCTION/PROCEDURE statement
                // Use CREATE OR REPLACE for idempotency
                let sql = if definition.starts_with("CREATE FUNCTION") {
                    definition.replacen("CREATE FUNCTION", "CREATE OR REPLACE FUNCTION", 1)
                } else if definition.starts_with("CREATE PROCEDURE") {
                    definition.replacen("CREATE PROCEDURE", "CREATE OR REPLACE PROCEDURE", 1)
                } else {
                    definition
                };

                let kind_str = if kind == b'p' as i8 { "procedure" } else { "function" };
                debug!(schema = %schema, name = %name, kind = kind_str, "Extracted function/procedure");

                DdlStatement::new(DdlObjectType::Function, schema, name, sql)
            })
            .collect();

        info!(count = statements.len(), "Extracted functions and procedures");
        Ok(statements)
    }

    /// Extract all enum types.
    pub async fn extract_types(&self) -> Result<Vec<DdlStatement>> {
        let rows = self
            .client
            .query(
                r#"
                SELECT
                    n.nspname AS schema,
                    t.typname AS name,
                    string_agg(quote_literal(e.enumlabel), ', ' ORDER BY e.enumsortorder) AS labels
                FROM pg_type t
                JOIN pg_namespace n ON n.oid = t.typnamespace
                JOIN pg_enum e ON e.enumtypid = t.oid
                WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
                GROUP BY n.nspname, t.typname
                ORDER BY n.nspname, t.typname
                "#,
                &[],
            )
            .await
            .context("Failed to query enum types")?;

        let statements: Vec<DdlStatement> = rows
            .iter()
            .map(|row| {
                let schema: String = row.get(0);
                let name: String = row.get(1);
                let labels: String = row.get(2);

                // Wrap in DO block for idempotency
                let sql = format!(
                    "DO $$ BEGIN CREATE TYPE {}.{} AS ENUM ({}); EXCEPTION WHEN duplicate_object THEN NULL; END $$;",
                    quote_ident(&schema),
                    quote_ident(&name),
                    labels
                );
                DdlStatement::new(DdlObjectType::Type, schema, name, sql)
            })
            .collect();

        info!(count = statements.len(), "Extracted enum types");
        Ok(statements)
    }

    /// Extract all sequences with full options.
    pub async fn extract_sequences(&self) -> Result<Vec<DdlStatement>> {
        let rows = self
            .client
            .query(
                r#"
                SELECT
                    schemaname,
                    sequencename,
                    start_value,
                    min_value,
                    max_value,
                    increment_by,
                    cycle,
                    cache_size
                FROM pg_sequences
                WHERE schemaname NOT IN ('pg_catalog', 'information_schema')
                ORDER BY schemaname, sequencename
                "#,
                &[],
            )
            .await
            .context("Failed to query sequences")?;

        let statements: Vec<DdlStatement> = rows
            .iter()
            .map(|row| {
                let schema: String = row.get(0);
                let name: String = row.get(1);
                let start_value: i64 = row.get(2);
                let min_value: i64 = row.get(3);
                let max_value: i64 = row.get(4);
                let increment_by: i64 = row.get(5);
                let cycle: bool = row.get(6);
                let cache_size: i64 = row.get(7);

                let cycle_str = if cycle { " CYCLE" } else { " NO CYCLE" };

                let sql = format!(
                    "CREATE SEQUENCE IF NOT EXISTS {}.{} START {} INCREMENT {} MINVALUE {} MAXVALUE {} CACHE {}{};",
                    quote_ident(&schema),
                    quote_ident(&name),
                    start_value,
                    increment_by,
                    min_value,
                    max_value,
                    cache_size,
                    cycle_str
                );
                DdlStatement::new(DdlObjectType::Sequence, schema, name, sql)
            })
            .collect();

        info!(count = statements.len(), "Extracted sequences");
        Ok(statements)
    }

    /// Extract all tables with columns, defaults, and primary keys.
    pub async fn extract_tables(&self) -> Result<Vec<DdlStatement>> {
        // Get list of tables first
        let tables = self
            .client
            .query(
                r#"
                SELECT n.nspname, c.relname
                FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE c.relkind = 'r'
                  AND n.nspname NOT IN ('pg_catalog', 'information_schema')
                ORDER BY n.nspname, c.relname
                "#,
                &[],
            )
            .await
            .context("Failed to list tables")?;

        let mut statements = Vec::new();

        for table_row in &tables {
            let schema: String = table_row.get(0);
            let table_name: String = table_row.get(1);

            // Get columns for this table
            let cols = self
                .client
                .query(
                    r#"
                    SELECT
                        a.attname,
                        pg_catalog.format_type(a.atttypid, a.atttypmod) as data_type,
                        a.attnotnull,
                        pg_get_expr(d.adbin, d.adrelid) as default_expr
                    FROM pg_attribute a
                    JOIN pg_class c ON c.oid = a.attrelid
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
                    WHERE n.nspname = $1
                      AND c.relname = $2
                      AND a.attnum > 0
                      AND NOT a.attisdropped
                    ORDER BY a.attnum
                    "#,
                    &[&schema, &table_name],
                )
                .await
                .context("Failed to get table columns")?;

            // Get primary key columns
            let pk_cols = self
                .client
                .query(
                    r#"
                    SELECT a.attname
                    FROM pg_constraint con
                    JOIN pg_class c ON c.oid = con.conrelid
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = ANY(con.conkey)
                    WHERE con.contype = 'p'
                      AND n.nspname = $1
                      AND c.relname = $2
                    ORDER BY array_position(con.conkey, a.attnum)
                    "#,
                    &[&schema, &table_name],
                )
                .await
                .context("Failed to get primary key columns")?;

            let pk_names: Vec<String> = pk_cols.iter().map(|r| r.get(0)).collect();

            // Build column definitions
            let col_defs: Vec<String> = cols
                .iter()
                .map(|col| {
                    let col_name: String = col.get(0);
                    let data_type: String = col.get(1);
                    let not_null: bool = col.get(2);
                    let default_expr: Option<String> = col.get(3);

                    let mut def = format!("{} {}", quote_ident(&col_name), data_type);
                    if not_null {
                        def.push_str(" NOT NULL");
                    }
                    if let Some(default) = default_expr {
                        def.push_str(&format!(" DEFAULT {}", default));
                    }
                    def
                })
                .collect();

            // Build primary key constraint
            let pk_clause = if !pk_names.is_empty() {
                let pk_cols_str: Vec<String> = pk_names.iter().map(|n| quote_ident(n)).collect();
                format!(", PRIMARY KEY ({})", pk_cols_str.join(", "))
            } else {
                String::new()
            };

            let sql = format!(
                "CREATE TABLE IF NOT EXISTS {}.{} ({}{});",
                quote_ident(&schema),
                quote_ident(&table_name),
                col_defs.join(", "),
                pk_clause
            );

            statements.push(DdlStatement::new(
                DdlObjectType::Table,
                schema,
                table_name,
                sql,
            ));
        }

        info!(count = statements.len(), "Extracted tables");
        Ok(statements)
    }

    /// Extract all indexes (excluding primary keys).
    pub async fn extract_indexes(&self) -> Result<Vec<DdlStatement>> {
        let rows = self
            .client
            .query(
                r#"
                SELECT
                    schemaname,
                    tablename,
                    indexname,
                    indexdef
                FROM pg_indexes
                WHERE schemaname NOT IN ('pg_catalog', 'information_schema')
                  AND indexname NOT IN (
                      SELECT conname FROM pg_constraint WHERE contype = 'p'
                  )
                ORDER BY schemaname, tablename, indexname
                "#,
                &[],
            )
            .await
            .context("Failed to query indexes")?;

        let statements: Vec<DdlStatement> = rows
            .iter()
            .map(|row| {
                let schema: String = row.get(0);
                let _table: String = row.get(1);
                let index_name: String = row.get(2);
                let indexdef: String = row.get(3);

                // Convert to IF NOT EXISTS form (handle both regular and unique indexes)
                let sql = indexdef
                    .replace("CREATE UNIQUE INDEX", "CREATE UNIQUE INDEX IF NOT EXISTS")
                    .replace("CREATE INDEX", "CREATE INDEX IF NOT EXISTS") + ";";

                DdlStatement::new(DdlObjectType::Index, schema, index_name, sql)
            })
            .collect();

        info!(count = statements.len(), "Extracted indexes");
        Ok(statements)
    }

    /// Extract check and unique constraints.
    pub async fn extract_constraints(&self) -> Result<Vec<DdlStatement>> {
        let rows = self
            .client
            .query(
                r#"
                SELECT
                    n.nspname AS schema,
                    c.relname AS table_name,
                    con.conname AS constraint_name,
                    con.contype AS constraint_type,
                    pg_get_constraintdef(con.oid) AS constraint_def
                FROM pg_constraint con
                JOIN pg_class c ON c.oid = con.conrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE con.contype IN ('c', 'u')
                  AND n.nspname NOT IN ('pg_catalog', 'information_schema')
                ORDER BY n.nspname, c.relname, con.conname
                "#,
                &[],
            )
            .await
            .context("Failed to query constraints")?;

        let statements: Vec<DdlStatement> = rows
            .iter()
            .map(|row| {
                let schema: String = row.get(0);
                let table_name: String = row.get(1);
                let constraint_name: String = row.get(2);
                let constraint_def: String = row.get(4);

                // Wrap in DO block for idempotency
                // Catch both duplicate_object (constraint exists) and duplicate_table (underlying index exists)
                let sql = format!(
                    "DO $$ BEGIN ALTER TABLE {}.{} ADD CONSTRAINT {} {}; EXCEPTION WHEN duplicate_object OR duplicate_table THEN NULL; END $$;",
                    quote_ident(&schema),
                    quote_ident(&table_name),
                    quote_ident(&constraint_name),
                    constraint_def
                );

                DdlStatement::new(DdlObjectType::Constraint, schema, constraint_name, sql)
            })
            .collect();

        info!(count = statements.len(), "Extracted constraints");
        Ok(statements)
    }

    /// Extract foreign key constraints.
    pub async fn extract_foreign_keys(&self) -> Result<Vec<DdlStatement>> {
        let rows = self
            .client
            .query(
                r#"
                SELECT
                    n.nspname AS schema,
                    c.relname AS table_name,
                    con.conname AS constraint_name,
                    pg_get_constraintdef(con.oid) AS constraint_def
                FROM pg_constraint con
                JOIN pg_class c ON c.oid = con.conrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE con.contype = 'f'
                  AND n.nspname NOT IN ('pg_catalog', 'information_schema')
                ORDER BY n.nspname, c.relname, con.conname
                "#,
                &[],
            )
            .await
            .context("Failed to query foreign keys")?;

        let statements: Vec<DdlStatement> = rows
            .iter()
            .map(|row| {
                let schema: String = row.get(0);
                let table_name: String = row.get(1);
                let constraint_name: String = row.get(2);
                let constraint_def: String = row.get(3);

                // Wrap in DO block for idempotency
                // Catch both duplicate_object (constraint exists) and duplicate_table (underlying index exists)
                let sql = format!(
                    "DO $$ BEGIN ALTER TABLE {}.{} ADD CONSTRAINT {} {}; EXCEPTION WHEN duplicate_object OR duplicate_table THEN NULL; END $$;",
                    quote_ident(&schema),
                    quote_ident(&table_name),
                    quote_ident(&constraint_name),
                    constraint_def
                );

                DdlStatement::new(DdlObjectType::ForeignKey, schema, constraint_name, sql)
            })
            .collect();

        info!(count = statements.len(), "Extracted foreign keys");
        Ok(statements)
    }

    /// Extract triggers.
    pub async fn extract_triggers(&self) -> Result<Vec<DdlStatement>> {
        let rows = self
            .client
            .query(
                r#"
                SELECT
                    n.nspname AS schema,
                    c.relname AS table_name,
                    t.tgname AS trigger_name,
                    pg_get_triggerdef(t.oid) AS trigger_def
                FROM pg_trigger t
                JOIN pg_class c ON c.oid = t.tgrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE NOT t.tgisinternal
                  AND n.nspname NOT IN ('pg_catalog', 'information_schema')
                ORDER BY n.nspname, c.relname, t.tgname
                "#,
                &[],
            )
            .await
            .context("Failed to query triggers")?;

        let statements: Vec<DdlStatement> = rows
            .iter()
            .map(|row| {
                let schema: String = row.get(0);
                let table_name: String = row.get(1);
                let trigger_name: String = row.get(2);
                let trigger_def: String = row.get(3);

                // Drop then create for idempotency
                let sql = format!(
                    "DROP TRIGGER IF EXISTS {} ON {}.{}; {};",
                    quote_ident(&trigger_name),
                    quote_ident(&schema),
                    quote_ident(&table_name),
                    trigger_def
                );

                DdlStatement::new(DdlObjectType::Trigger, schema, trigger_name, sql)
            })
            .collect();

        info!(count = statements.len(), "Extracted triggers");
        Ok(statements)
    }

    /// Extract views.
    pub async fn extract_views(&self) -> Result<Vec<DdlStatement>> {
        let rows = self
            .client
            .query(
                r#"
                SELECT
                    schemaname,
                    viewname,
                    definition
                FROM pg_views
                WHERE schemaname NOT IN ('pg_catalog', 'information_schema')
                ORDER BY schemaname, viewname
                "#,
                &[],
            )
            .await
            .context("Failed to query views")?;

        let statements: Vec<DdlStatement> = rows
            .iter()
            .map(|row| {
                let schema: String = row.get(0);
                let view_name: String = row.get(1);
                let definition: String = row.get(2);

                // CREATE OR REPLACE is idempotent
                let sql = format!(
                    "CREATE OR REPLACE VIEW {}.{} AS {}",
                    quote_ident(&schema),
                    quote_ident(&view_name),
                    definition
                );

                DdlStatement::new(DdlObjectType::View, schema, view_name, sql)
            })
            .collect();

        info!(count = statements.len(), "Extracted views");
        Ok(statements)
    }

    /// Extract all DDL in dependency order.
    ///
    /// Returns DDL statements in the correct order for schema creation:
    /// 1. Extensions (must be first - other DDL may depend on extension functions)
    /// 2. Schemas
    /// 3. Functions/Procedures (must be before triggers that depend on them)
    /// 4. Types (enums, etc.)
    /// 5. Sequences
    /// 6. Tables (with columns and primary keys)
    /// 7. Indexes
    /// 8. Constraints (check, unique)
    /// 9. Foreign keys
    /// 10. Triggers
    /// 11. Views
    pub async fn extract_all(&self) -> Result<Vec<DdlStatement>> {
        let mut all = Vec::new();

        debug!("Extracting extensions...");
        all.extend(self.extract_extensions().await?);

        debug!("Extracting schemas...");
        all.extend(self.extract_schemas().await?);

        debug!("Extracting functions...");
        all.extend(self.extract_functions().await?);

        debug!("Extracting types...");
        all.extend(self.extract_types().await?);

        debug!("Extracting sequences...");
        all.extend(self.extract_sequences().await?);

        debug!("Extracting tables...");
        all.extend(self.extract_tables().await?);

        debug!("Extracting indexes...");
        all.extend(self.extract_indexes().await?);

        debug!("Extracting constraints...");
        all.extend(self.extract_constraints().await?);

        debug!("Extracting foreign keys...");
        all.extend(self.extract_foreign_keys().await?);

        debug!("Extracting triggers...");
        all.extend(self.extract_triggers().await?);

        debug!("Extracting views...");
        all.extend(self.extract_views().await?);

        info!(total = all.len(), "Extracted all DDL statements");
        Ok(all)
    }
}

/// Quote a PostgreSQL identifier.
fn quote_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_quote_ident() {
        assert_eq!(quote_ident("users"), "\"users\"");
        assert_eq!(quote_ident("my table"), "\"my table\"");
        assert_eq!(quote_ident("has\"quote"), "\"has\"\"quote\"");
    }

    #[test]
    fn test_ddl_statement_creation() {
        let stmt = DdlStatement::new(
            DdlObjectType::Table,
            "public",
            "users",
            "CREATE TABLE IF NOT EXISTS public.users (id INT);",
        );
        assert_eq!(stmt.object_type, DdlObjectType::Table);
        assert_eq!(stmt.schema, "public");
        assert_eq!(stmt.object_name, "users");
    }

    #[test]
    fn test_ddl_object_type_display() {
        assert_eq!(DdlObjectType::Schema.to_string(), "Schema");
        assert_eq!(DdlObjectType::Function.to_string(), "Function");
        assert_eq!(DdlObjectType::Table.to_string(), "Table");
        assert_eq!(DdlObjectType::ForeignKey.to_string(), "ForeignKey");
    }
}
