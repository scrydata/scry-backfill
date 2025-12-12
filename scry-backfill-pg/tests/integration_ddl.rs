//! Integration tests for DDL extraction from PostgreSQL.
//!
//! Tests verify:
//! - Correct DDL extraction for all object types
//! - Idempotency of generated DDL statements
//! - Proper handling of special characters and edge cases
//! - Dependency ordering of DDL statements

mod common;

use common::{get_docker, sql, test_data, PostgresContainer};
use scry_backfill_pg::source::ddl_extractor::{DdlExtractor, DdlObjectType};

/// Test extraction of custom schemas.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_extract_schemas() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let client = pg.client().await.expect("Should connect");
    let schema1 = test_data::unique_schema();
    let schema2 = test_data::unique_schema();

    // Create custom schemas
    client
        .execute(&format!("CREATE SCHEMA {}", schema1), &[])
        .await
        .unwrap();
    client
        .execute(&format!("CREATE SCHEMA {}", schema2), &[])
        .await
        .unwrap();

    // Extract DDL
    let extractor = DdlExtractor::new(&client);
    let statements = extractor.extract_schemas().await.unwrap();

    // Verify our schemas are in the list
    let schema_names: Vec<&str> = statements.iter().map(|s| s.object_name.as_str()).collect();
    assert!(
        schema_names.contains(&schema1.as_str()),
        "Should contain schema1"
    );
    assert!(
        schema_names.contains(&schema2.as_str()),
        "Should contain schema2"
    );

    // Verify DDL is idempotent (CREATE SCHEMA IF NOT EXISTS)
    for stmt in &statements {
        assert!(
            stmt.sql.contains("IF NOT EXISTS"),
            "Schema DDL should be idempotent: {}",
            stmt.sql
        );
        assert_eq!(stmt.object_type, DdlObjectType::Schema);
    }

    // Verify system schemas are excluded
    assert!(
        !schema_names.contains(&"pg_catalog"),
        "Should not contain pg_catalog"
    );
    assert!(
        !schema_names.contains(&"information_schema"),
        "Should not contain information_schema"
    );

    // Cleanup
    sql::drop_schema(&client, &schema1).await.unwrap();
    sql::drop_schema(&client, &schema2).await.unwrap();
}

/// Test extraction of enum types.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_extract_enum_types() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let client = pg.client().await.expect("Should connect");
    let schema = test_data::unique_schema();

    // Create schema and enum type
    client
        .execute(&format!("CREATE SCHEMA {}", schema), &[])
        .await
        .unwrap();
    client
        .execute(
            &format!(
                "CREATE TYPE {}.status_type AS ENUM ('pending', 'active', 'completed')",
                schema
            ),
            &[],
        )
        .await
        .unwrap();
    client
        .execute(
            &format!(
                "CREATE TYPE {}.priority_type AS ENUM ('low', 'medium', 'high')",
                schema
            ),
            &[],
        )
        .await
        .unwrap();

    // Extract DDL
    let extractor = DdlExtractor::new(&client);
    let statements = extractor.extract_types().await.unwrap();

    // Find our types
    let our_types: Vec<_> = statements
        .iter()
        .filter(|s| s.schema == schema)
        .collect();

    assert_eq!(our_types.len(), 2, "Should extract both enum types");

    // Verify DDL uses idempotent DO block pattern
    for stmt in &our_types {
        assert_eq!(stmt.object_type, DdlObjectType::Type);
        assert!(
            stmt.sql.contains("DO $$ BEGIN"),
            "Should use DO block: {}",
            stmt.sql
        );
        assert!(
            stmt.sql.contains("EXCEPTION WHEN duplicate_object THEN NULL"),
            "Should handle duplicate: {}",
            stmt.sql
        );
        assert!(
            stmt.sql.contains("AS ENUM"),
            "Should be enum type: {}",
            stmt.sql
        );
    }

    // Cleanup
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test extraction of sequences with full options.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_extract_sequences() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let client = pg.client().await.expect("Should connect");
    let schema = test_data::unique_schema();

    // Create schema and sequences with various options
    client
        .execute(&format!("CREATE SCHEMA {}", schema), &[])
        .await
        .unwrap();
    client
        .execute(
            &format!(
                "CREATE SEQUENCE {}.seq1 START 100 INCREMENT 5 MINVALUE 1 MAXVALUE 10000 CACHE 10",
                schema
            ),
            &[],
        )
        .await
        .unwrap();
    client
        .execute(
            &format!(
                "CREATE SEQUENCE {}.seq2 START 1 INCREMENT 1 CYCLE",
                schema
            ),
            &[],
        )
        .await
        .unwrap();

    // Extract DDL
    let extractor = DdlExtractor::new(&client);
    let statements = extractor.extract_sequences().await.unwrap();

    // Find our sequences
    let our_seqs: Vec<_> = statements
        .iter()
        .filter(|s| s.schema == schema)
        .collect();

    assert_eq!(our_seqs.len(), 2, "Should extract both sequences");

    // Verify DDL is idempotent
    for stmt in &our_seqs {
        assert_eq!(stmt.object_type, DdlObjectType::Sequence);
        assert!(
            stmt.sql.contains("IF NOT EXISTS"),
            "Should be idempotent: {}",
            stmt.sql
        );
        assert!(stmt.sql.contains("START"), "Should have START: {}", stmt.sql);
        assert!(
            stmt.sql.contains("INCREMENT"),
            "Should have INCREMENT: {}",
            stmt.sql
        );
    }

    // Verify seq2 has CYCLE
    let seq2 = our_seqs.iter().find(|s| s.object_name == "seq2").unwrap();
    assert!(
        seq2.sql.contains("CYCLE") && !seq2.sql.contains("NO CYCLE"),
        "seq2 should have CYCLE: {}",
        seq2.sql
    );

    // Cleanup
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test extraction of tables with columns, primary keys, and defaults.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_extract_tables() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let client = pg.client().await.expect("Should connect");
    let schema = test_data::unique_schema();

    // Create schema and tables
    client
        .execute(&format!("CREATE SCHEMA {}", schema), &[])
        .await
        .unwrap();
    client
        .execute(
            &format!(
                r#"CREATE TABLE {}.users (
                    id SERIAL PRIMARY KEY,
                    email TEXT NOT NULL,
                    name TEXT,
                    created_at TIMESTAMPTZ DEFAULT NOW()
                )"#,
                schema
            ),
            &[],
        )
        .await
        .unwrap();
    client
        .execute(
            &format!(
                r#"CREATE TABLE {}.orders (
                    id BIGSERIAL PRIMARY KEY,
                    user_id INTEGER NOT NULL,
                    total NUMERIC(10, 2) DEFAULT 0.00,
                    status TEXT DEFAULT 'pending'
                )"#,
                schema
            ),
            &[],
        )
        .await
        .unwrap();
    // Table with composite primary key
    client
        .execute(
            &format!(
                r#"CREATE TABLE {}.order_items (
                    order_id BIGINT,
                    product_id INTEGER,
                    quantity INTEGER NOT NULL DEFAULT 1,
                    PRIMARY KEY (order_id, product_id)
                )"#,
                schema
            ),
            &[],
        )
        .await
        .unwrap();

    // Extract DDL
    let extractor = DdlExtractor::new(&client);
    let statements = extractor.extract_tables().await.unwrap();

    // Find our tables
    let our_tables: Vec<_> = statements
        .iter()
        .filter(|s| s.schema == schema)
        .collect();

    assert_eq!(our_tables.len(), 3, "Should extract all three tables");

    // Verify all have IF NOT EXISTS
    for stmt in &our_tables {
        assert_eq!(stmt.object_type, DdlObjectType::Table);
        assert!(
            stmt.sql.contains("IF NOT EXISTS"),
            "Should be idempotent: {}",
            stmt.sql
        );
    }

    // Verify users table
    let users = our_tables.iter().find(|s| s.object_name == "users").unwrap();
    assert!(users.sql.contains("NOT NULL"), "Should have NOT NULL");
    assert!(users.sql.contains("PRIMARY KEY"), "Should have PRIMARY KEY");
    assert!(users.sql.contains("DEFAULT"), "Should have DEFAULT");

    // Verify composite PK
    let items = our_tables
        .iter()
        .find(|s| s.object_name == "order_items")
        .unwrap();
    assert!(
        items.sql.contains("PRIMARY KEY") && items.sql.contains("order_id")
            && items.sql.contains("product_id"),
        "Should have composite PK: {}",
        items.sql
    );

    // Cleanup
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test extraction of various index types.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_extract_indexes() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let client = pg.client().await.expect("Should connect");
    let schema = test_data::unique_schema();

    // Create schema and table
    client
        .execute(&format!("CREATE SCHEMA {}", schema), &[])
        .await
        .unwrap();
    client
        .execute(
            &format!(
                r#"CREATE TABLE {}.products (
                    id SERIAL PRIMARY KEY,
                    name TEXT,
                    category TEXT,
                    tags TEXT[],
                    price NUMERIC
                )"#,
                schema
            ),
            &[],
        )
        .await
        .unwrap();

    // Create various index types
    client
        .execute(
            &format!(
                "CREATE INDEX idx_name ON {}.products (name)",
                schema
            ),
            &[],
        )
        .await
        .unwrap();
    client
        .execute(
            &format!(
                "CREATE UNIQUE INDEX idx_name_unique ON {}.products (name) WHERE name IS NOT NULL",
                schema
            ),
            &[],
        )
        .await
        .unwrap();
    client
        .execute(
            &format!(
                "CREATE INDEX idx_category_price ON {}.products (category, price DESC)",
                schema
            ),
            &[],
        )
        .await
        .unwrap();
    // GIN index for array
    client
        .execute(
            &format!(
                "CREATE INDEX idx_tags_gin ON {}.products USING GIN (tags)",
                schema
            ),
            &[],
        )
        .await
        .unwrap();

    // Extract DDL
    let extractor = DdlExtractor::new(&client);
    let statements = extractor.extract_indexes().await.unwrap();

    // Find our indexes (excluding PK index)
    let our_indexes: Vec<_> = statements
        .iter()
        .filter(|s| s.schema == schema)
        .collect();

    assert!(our_indexes.len() >= 4, "Should extract at least 4 indexes");

    // Verify all have IF NOT EXISTS
    for stmt in &our_indexes {
        assert_eq!(stmt.object_type, DdlObjectType::Index);
        assert!(
            stmt.sql.contains("IF NOT EXISTS"),
            "Should be idempotent: {}",
            stmt.sql
        );
    }

    // Verify unique index preserved
    let unique_idx = our_indexes
        .iter()
        .find(|s| s.object_name == "idx_name_unique");
    assert!(unique_idx.is_some(), "Should have unique index");
    assert!(
        unique_idx.unwrap().sql.contains("UNIQUE"),
        "Should preserve UNIQUE"
    );

    // Verify GIN index preserved
    let gin_idx = our_indexes.iter().find(|s| s.object_name == "idx_tags_gin");
    assert!(gin_idx.is_some(), "Should have GIN index");
    assert!(
        gin_idx.unwrap().sql.contains("USING gin") || gin_idx.unwrap().sql.contains("USING GIN"),
        "Should preserve GIN: {}",
        gin_idx.unwrap().sql
    );

    // Cleanup
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test extraction of CHECK and UNIQUE constraints.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_extract_constraints() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let client = pg.client().await.expect("Should connect");
    let schema = test_data::unique_schema();

    // Create schema and table with constraints
    client
        .execute(&format!("CREATE SCHEMA {}", schema), &[])
        .await
        .unwrap();
    client
        .execute(
            &format!(
                r#"CREATE TABLE {}.products (
                    id SERIAL PRIMARY KEY,
                    sku TEXT,
                    name TEXT,
                    price NUMERIC,
                    quantity INTEGER,
                    CONSTRAINT chk_price CHECK (price >= 0),
                    CONSTRAINT chk_quantity CHECK (quantity >= 0),
                    CONSTRAINT uq_sku UNIQUE (sku)
                )"#,
                schema
            ),
            &[],
        )
        .await
        .unwrap();

    // Extract DDL
    let extractor = DdlExtractor::new(&client);
    let statements = extractor.extract_constraints().await.unwrap();

    // Find our constraints
    let our_constraints: Vec<_> = statements
        .iter()
        .filter(|s| s.schema == schema)
        .collect();

    assert_eq!(
        our_constraints.len(),
        3,
        "Should extract check and unique constraints"
    );

    // Verify all use DO block for idempotency
    for stmt in &our_constraints {
        assert_eq!(stmt.object_type, DdlObjectType::Constraint);
        assert!(
            stmt.sql.contains("DO $$ BEGIN"),
            "Should use DO block: {}",
            stmt.sql
        );
        assert!(
            stmt.sql.contains("EXCEPTION WHEN duplicate_object THEN NULL"),
            "Should handle duplicate: {}",
            stmt.sql
        );
    }

    // Verify CHECK constraints
    let check_constraints: Vec<_> = our_constraints
        .iter()
        .filter(|s| s.object_name.starts_with("chk_"))
        .collect();
    assert_eq!(check_constraints.len(), 2, "Should have 2 CHECK constraints");

    // Verify UNIQUE constraint
    let unique_constraint = our_constraints
        .iter()
        .find(|s| s.object_name == "uq_sku");
    assert!(unique_constraint.is_some(), "Should have UNIQUE constraint");

    // Cleanup
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test extraction of foreign key constraints.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_extract_foreign_keys() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let client = pg.client().await.expect("Should connect");
    let schema = test_data::unique_schema();

    // Create schema and tables with FK relationship
    client
        .execute(&format!("CREATE SCHEMA {}", schema), &[])
        .await
        .unwrap();
    client
        .execute(
            &format!(
                "CREATE TABLE {}.users (id SERIAL PRIMARY KEY, name TEXT)",
                schema
            ),
            &[],
        )
        .await
        .unwrap();
    client
        .execute(
            &format!(
                r#"CREATE TABLE {}.orders (
                    id SERIAL PRIMARY KEY,
                    user_id INTEGER NOT NULL,
                    CONSTRAINT fk_user FOREIGN KEY (user_id) REFERENCES {}.users(id) ON DELETE CASCADE
                )"#,
                schema, schema
            ),
            &[],
        )
        .await
        .unwrap();
    client
        .execute(
            &format!(
                r#"CREATE TABLE {}.order_items (
                    id SERIAL PRIMARY KEY,
                    order_id INTEGER NOT NULL,
                    CONSTRAINT fk_order FOREIGN KEY (order_id) REFERENCES {}.orders(id) ON DELETE CASCADE ON UPDATE CASCADE
                )"#,
                schema, schema
            ),
            &[],
        )
        .await
        .unwrap();

    // Extract DDL
    let extractor = DdlExtractor::new(&client);
    let statements = extractor.extract_foreign_keys().await.unwrap();

    // Find our foreign keys
    let our_fks: Vec<_> = statements
        .iter()
        .filter(|s| s.schema == schema)
        .collect();

    assert_eq!(our_fks.len(), 2, "Should extract both foreign keys");

    // Verify all use DO block for idempotency
    for stmt in &our_fks {
        assert_eq!(stmt.object_type, DdlObjectType::ForeignKey);
        assert!(
            stmt.sql.contains("DO $$ BEGIN"),
            "Should use DO block: {}",
            stmt.sql
        );
        assert!(
            stmt.sql.contains("FOREIGN KEY"),
            "Should have FOREIGN KEY: {}",
            stmt.sql
        );
        assert!(
            stmt.sql.contains("REFERENCES"),
            "Should have REFERENCES: {}",
            stmt.sql
        );
    }

    // Verify ON DELETE/UPDATE preserved
    let fk_order = our_fks.iter().find(|s| s.object_name == "fk_order").unwrap();
    assert!(
        fk_order.sql.contains("ON DELETE CASCADE"),
        "Should preserve ON DELETE: {}",
        fk_order.sql
    );

    // Cleanup
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test extraction of triggers.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_extract_triggers() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let client = pg.client().await.expect("Should connect");
    let schema = test_data::unique_schema();

    // Create schema, function, and trigger
    client
        .execute(&format!("CREATE SCHEMA {}", schema), &[])
        .await
        .unwrap();
    client
        .execute(
            &format!(
                r#"CREATE FUNCTION {}.update_timestamp()
                   RETURNS TRIGGER AS $$
                   BEGIN
                       NEW.updated_at = NOW();
                       RETURN NEW;
                   END;
                   $$ LANGUAGE plpgsql"#,
                schema
            ),
            &[],
        )
        .await
        .unwrap();
    client
        .execute(
            &format!(
                r#"CREATE TABLE {}.documents (
                    id SERIAL PRIMARY KEY,
                    title TEXT,
                    updated_at TIMESTAMPTZ
                )"#,
                schema
            ),
            &[],
        )
        .await
        .unwrap();
    client
        .execute(
            &format!(
                r#"CREATE TRIGGER trg_update_timestamp
                   BEFORE UPDATE ON {}.documents
                   FOR EACH ROW
                   EXECUTE FUNCTION {}.update_timestamp()"#,
                schema, schema
            ),
            &[],
        )
        .await
        .unwrap();

    // Extract DDL
    let extractor = DdlExtractor::new(&client);
    let statements = extractor.extract_triggers().await.unwrap();

    // Find our trigger
    let our_triggers: Vec<_> = statements
        .iter()
        .filter(|s| s.schema == schema)
        .collect();

    assert_eq!(our_triggers.len(), 1, "Should extract trigger");

    let trigger = &our_triggers[0];
    assert_eq!(trigger.object_type, DdlObjectType::Trigger);
    // Verify DROP IF EXISTS + CREATE pattern for idempotency
    assert!(
        trigger.sql.contains("DROP TRIGGER IF EXISTS"),
        "Should DROP first: {}",
        trigger.sql
    );
    assert!(
        trigger.sql.contains("CREATE TRIGGER"),
        "Should CREATE trigger: {}",
        trigger.sql
    );

    // Cleanup
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test extraction of views.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_extract_views() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let client = pg.client().await.expect("Should connect");
    let schema = test_data::unique_schema();

    // Create schema, table, and view
    client
        .execute(&format!("CREATE SCHEMA {}", schema), &[])
        .await
        .unwrap();
    client
        .execute(
            &format!(
                "CREATE TABLE {}.users (id SERIAL PRIMARY KEY, name TEXT, active BOOLEAN)",
                schema
            ),
            &[],
        )
        .await
        .unwrap();
    client
        .execute(
            &format!(
                "CREATE VIEW {}.active_users AS SELECT id, name FROM {}.users WHERE active = true",
                schema, schema
            ),
            &[],
        )
        .await
        .unwrap();

    // Extract DDL
    let extractor = DdlExtractor::new(&client);
    let statements = extractor.extract_views().await.unwrap();

    // Find our view
    let our_views: Vec<_> = statements
        .iter()
        .filter(|s| s.schema == schema)
        .collect();

    assert_eq!(our_views.len(), 1, "Should extract view");

    let view = &our_views[0];
    assert_eq!(view.object_type, DdlObjectType::View);
    // CREATE OR REPLACE is idempotent
    assert!(
        view.sql.contains("CREATE OR REPLACE VIEW"),
        "Should use CREATE OR REPLACE: {}",
        view.sql
    );

    // Cleanup
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test full extraction in correct dependency order.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_extract_all_ordering() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let client = pg.client().await.expect("Should connect");
    let schema = test_data::unique_schema();

    // Create a complete schema with all object types
    client
        .execute(&format!("CREATE SCHEMA {}", schema), &[])
        .await
        .unwrap();
    client
        .execute(
            &format!(
                "CREATE TYPE {}.status AS ENUM ('active', 'inactive')",
                schema
            ),
            &[],
        )
        .await
        .unwrap();
    client
        .execute(
            &format!("CREATE SEQUENCE {}.my_seq START 1", schema),
            &[],
        )
        .await
        .unwrap();
    client
        .execute(
            &format!(
                r#"CREATE TABLE {}.items (
                    id INTEGER PRIMARY KEY,
                    name TEXT NOT NULL,
                    status {}.status,
                    CONSTRAINT chk_name CHECK (length(name) > 0)
                )"#,
                schema, schema
            ),
            &[],
        )
        .await
        .unwrap();
    client
        .execute(
            &format!("CREATE INDEX idx_name ON {}.items (name)", schema),
            &[],
        )
        .await
        .unwrap();
    client
        .execute(
            &format!(
                "CREATE VIEW {}.active_items AS SELECT * FROM {}.items WHERE status = 'active'",
                schema, schema
            ),
            &[],
        )
        .await
        .unwrap();

    // Extract all DDL
    let extractor = DdlExtractor::new(&client);
    let statements = extractor.extract_all().await.unwrap();

    // Verify correct ordering (by finding positions)
    let find_type_pos = |obj_type: DdlObjectType| -> Option<usize> {
        statements.iter().position(|s| s.object_type == obj_type)
    };

    let schema_pos = find_type_pos(DdlObjectType::Schema);
    let type_pos = find_type_pos(DdlObjectType::Type);
    let sequence_pos = find_type_pos(DdlObjectType::Sequence);
    let table_pos = find_type_pos(DdlObjectType::Table);
    let index_pos = find_type_pos(DdlObjectType::Index);
    let constraint_pos = find_type_pos(DdlObjectType::Constraint);
    let view_pos = find_type_pos(DdlObjectType::View);

    // Verify ordering: Schema < Type < Sequence < Table < Index < Constraint < View
    if let (Some(s), Some(t)) = (schema_pos, type_pos) {
        assert!(s < t, "Schemas should come before types");
    }
    if let (Some(t), Some(sq)) = (type_pos, sequence_pos) {
        assert!(t < sq, "Types should come before sequences");
    }
    if let (Some(sq), Some(tb)) = (sequence_pos, table_pos) {
        assert!(sq < tb, "Sequences should come before tables");
    }
    if let (Some(tb), Some(i)) = (table_pos, index_pos) {
        assert!(tb < i, "Tables should come before indexes");
    }
    if let (Some(i), Some(c)) = (index_pos, constraint_pos) {
        assert!(i < c, "Indexes should come before constraints");
    }
    if let (Some(c), Some(v)) = (constraint_pos, view_pos) {
        assert!(c < v, "Constraints should come before views");
    }

    // Cleanup
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test DDL idempotency - executing extracted DDL twice should not fail.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_ddl_idempotency() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let client = pg.client().await.expect("Should connect");
    let schema = test_data::unique_schema();

    // Create a schema with various objects
    client
        .execute(&format!("CREATE SCHEMA {}", schema), &[])
        .await
        .unwrap();
    client
        .execute(
            &format!(
                "CREATE TYPE {}.priority AS ENUM ('low', 'high')",
                schema
            ),
            &[],
        )
        .await
        .unwrap();
    client
        .execute(
            &format!("CREATE SEQUENCE {}.task_seq START 1", schema),
            &[],
        )
        .await
        .unwrap();
    client
        .execute(
            &format!(
                r#"CREATE TABLE {}.tasks (
                    id INTEGER PRIMARY KEY,
                    title TEXT NOT NULL,
                    priority {}.priority
                )"#,
                schema, schema
            ),
            &[],
        )
        .await
        .unwrap();
    client
        .execute(
            &format!("CREATE INDEX idx_title ON {}.tasks (title)", schema),
            &[],
        )
        .await
        .unwrap();

    // Extract DDL
    let extractor = DdlExtractor::new(&client);
    let statements = extractor.extract_all().await.unwrap();

    // Filter to just our schema's statements
    let our_statements: Vec<_> = statements
        .iter()
        .filter(|s| s.schema == schema || s.schema == "public")
        .collect();

    // Execute all DDL statements twice - should not fail
    for stmt in &our_statements {
        // First execution
        let result1 = client.batch_execute(&stmt.sql).await;
        assert!(
            result1.is_ok(),
            "First execution should succeed for {}: {:?}",
            stmt.object_name,
            result1
        );

        // Second execution (idempotency test)
        let result2 = client.batch_execute(&stmt.sql).await;
        assert!(
            result2.is_ok(),
            "Second execution should succeed (idempotent) for {}: {:?}",
            stmt.object_name,
            result2
        );
    }

    // Cleanup
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test extraction with quoted identifiers and special characters.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_extract_quoted_identifiers() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let client = pg.client().await.expect("Should connect");

    // Create objects with special characters requiring quoting
    client
        .execute(r#"CREATE SCHEMA "My Schema""#, &[])
        .await
        .unwrap();
    client
        .execute(
            r#"CREATE TABLE "My Schema"."My Table" (
                "Column 1" INTEGER PRIMARY KEY,
                "Column With ""Quotes""" TEXT
            )"#,
            &[],
        )
        .await
        .unwrap();

    // Extract DDL
    let extractor = DdlExtractor::new(&client);

    // Extract schemas
    let schemas = extractor.extract_schemas().await.unwrap();
    let my_schema = schemas.iter().find(|s| s.object_name == "My Schema");
    assert!(my_schema.is_some(), "Should extract quoted schema");
    assert!(
        my_schema.unwrap().sql.contains("\"My Schema\""),
        "Should preserve quoted identifier"
    );

    // Extract tables
    let tables = extractor.extract_tables().await.unwrap();
    let my_table = tables
        .iter()
        .find(|s| s.schema == "My Schema" && s.object_name == "My Table");
    assert!(my_table.is_some(), "Should extract quoted table");

    // Cleanup
    client
        .execute(r#"DROP SCHEMA "My Schema" CASCADE"#, &[])
        .await
        .unwrap();
}
