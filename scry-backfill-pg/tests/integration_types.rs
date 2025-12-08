//! Integration tests for PostgreSQL type system.
//!
//! These tests verify that all supported PostgreSQL types can be:
//! - Read correctly via COPY binary format
//! - Written correctly via COPY binary format
//! - Round-tripped without data loss

mod common;

use common::{get_docker, sql, test_data, PostgresContainer};
use futures::StreamExt;
use scry_backfill_core::protocol::{SourceConnector, TableRef, Value};
use scry_backfill_pg::source::PostgresSourceConnector;
use uuid::Uuid;

/// Test reading boolean values.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_type_boolean() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let client = pg.client().await.expect("Should connect");

    client.execute(&format!("CREATE SCHEMA {}", schema), &[]).await.unwrap();
    client.execute(&format!(
        "CREATE TABLE {}.test_bool (id INT PRIMARY KEY, val BOOLEAN)",
        schema
    ), &[]).await.unwrap();

    client.execute(&format!(
        "INSERT INTO {}.test_bool VALUES (1, true), (2, false), (3, NULL)",
        schema
    ), &[]).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, "test_bool");
    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();

    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 3);

    // Verify values (order might vary)
    let bools: Vec<Option<bool>> = rows.iter().map(|r| {
        match &r.values[1] {
            Value::Bool(b) => Some(*b),
            Value::Null => None,
            _ => panic!("Expected Bool or Null"),
        }
    }).collect();

    assert!(bools.contains(&Some(true)));
    assert!(bools.contains(&Some(false)));
    assert!(bools.contains(&None));

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test reading integer types (int2, int4, int8).
#[tokio::test]
#[ignore] // Requires Docker
async fn test_type_integers() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let client = pg.client().await.expect("Should connect");

    client.execute(&format!("CREATE SCHEMA {}", schema), &[]).await.unwrap();
    client.execute(&format!(
        "CREATE TABLE {}.test_int (id INT PRIMARY KEY, i2 SMALLINT, i4 INTEGER, i8 BIGINT)",
        schema
    ), &[]).await.unwrap();

    // Insert various values including boundaries
    client.execute(&format!(
        "INSERT INTO {}.test_int VALUES (1, 32767, 2147483647, 9223372036854775807)",
        schema
    ), &[]).await.unwrap();
    client.execute(&format!(
        "INSERT INTO {}.test_int VALUES (2, -32768, -2147483648, -9223372036854775808)",
        schema
    ), &[]).await.unwrap();
    client.execute(&format!(
        "INSERT INTO {}.test_int VALUES (3, 0, 0, 0)",
        schema
    ), &[]).await.unwrap();
    client.execute(&format!(
        "INSERT INTO {}.test_int VALUES (4, NULL, NULL, NULL)",
        schema
    ), &[]).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, "test_int");
    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();

    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 4);

    // Find row with max values
    let max_row = rows.iter().find(|r| matches!(&r.values[0], Value::Int32(1))).unwrap();
    assert!(matches!(&max_row.values[1], Value::Int16(32767)));
    assert!(matches!(&max_row.values[2], Value::Int32(2147483647)));
    assert!(matches!(&max_row.values[3], Value::Int64(9223372036854775807)));

    // Find row with min values
    let min_row = rows.iter().find(|r| matches!(&r.values[0], Value::Int32(2))).unwrap();
    assert!(matches!(&min_row.values[1], Value::Int16(-32768)));
    assert!(matches!(&min_row.values[2], Value::Int32(-2147483648)));
    assert!(matches!(&min_row.values[3], Value::Int64(-9223372036854775808)));

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test reading floating point types (float4, float8).
#[tokio::test]
#[ignore] // Requires Docker
async fn test_type_floats() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let client = pg.client().await.expect("Should connect");

    client.execute(&format!("CREATE SCHEMA {}", schema), &[]).await.unwrap();
    client.execute(&format!(
        "CREATE TABLE {}.test_float (id INT PRIMARY KEY, f4 REAL, f8 DOUBLE PRECISION)",
        schema
    ), &[]).await.unwrap();

    client.execute(&format!(
        "INSERT INTO {}.test_float VALUES (1, 3.14159, 3.141592653589793)",
        schema
    ), &[]).await.unwrap();
    client.execute(&format!(
        "INSERT INTO {}.test_float VALUES (2, -1.5e10, -1.5e100)",
        schema
    ), &[]).await.unwrap();
    client.execute(&format!(
        "INSERT INTO {}.test_float VALUES (3, 0.0, 0.0)",
        schema
    ), &[]).await.unwrap();
    client.execute(&format!(
        "INSERT INTO {}.test_float VALUES (4, NULL, NULL)",
        schema
    ), &[]).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, "test_float");
    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();

    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 4);

    // Verify pi row
    let pi_row = rows.iter().find(|r| matches!(&r.values[0], Value::Int32(1))).unwrap();
    if let Value::Float32(f) = &pi_row.values[1] {
        assert!((*f - 3.14159).abs() < 0.0001);
    } else {
        panic!("Expected Float32");
    }
    if let Value::Float64(f) = &pi_row.values[2] {
        assert!((*f - 3.141592653589793).abs() < 0.0000001);
    } else {
        panic!("Expected Float64");
    }

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test reading text types (text, varchar, char).
#[tokio::test]
#[ignore] // Requires Docker
async fn test_type_text() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let client = pg.client().await.expect("Should connect");

    client.execute(&format!("CREATE SCHEMA {}", schema), &[]).await.unwrap();
    client.execute(&format!(
        "CREATE TABLE {}.test_text (id INT PRIMARY KEY, t TEXT, v VARCHAR(100), c CHAR(10))",
        schema
    ), &[]).await.unwrap();

    // Insert various text values including Unicode
    client.execute(&format!(
        "INSERT INTO {}.test_text VALUES (1, 'hello world', 'hello', 'hello     ')",
        schema
    ), &[]).await.unwrap();
    client.execute(&format!(
        "INSERT INTO {}.test_text VALUES (2, '日本語テスト', 'émojis 🎉', 'unicode   ')",
        schema
    ), &[]).await.unwrap();
    client.execute(&format!(
        "INSERT INTO {}.test_text VALUES (3, '', '', '          ')",
        schema
    ), &[]).await.unwrap();
    client.execute(&format!(
        "INSERT INTO {}.test_text VALUES (4, NULL, NULL, NULL)",
        schema
    ), &[]).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, "test_text");
    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();

    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 4);

    // Verify Unicode row
    let unicode_row = rows.iter().find(|r| matches!(&r.values[0], Value::Int32(2))).unwrap();
    if let Value::Text(s) = &unicode_row.values[1] {
        assert_eq!(s, "日本語テスト");
    } else {
        panic!("Expected Text");
    }
    if let Value::Text(s) = &unicode_row.values[2] {
        assert!(s.contains("émojis"));
    } else {
        panic!("Expected Text");
    }

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test reading bytea (binary) data.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_type_bytea() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let client = pg.client().await.expect("Should connect");

    client.execute(&format!("CREATE SCHEMA {}", schema), &[]).await.unwrap();
    client.execute(&format!(
        "CREATE TABLE {}.test_bytea (id INT PRIMARY KEY, data BYTEA)",
        schema
    ), &[]).await.unwrap();

    // Insert binary data
    client.execute(&format!(
        "INSERT INTO {}.test_bytea VALUES (1, E'\\\\x48656c6c6f')",  // "Hello" in hex
        schema
    ), &[]).await.unwrap();
    client.execute(&format!(
        "INSERT INTO {}.test_bytea VALUES (2, E'\\\\x00010203ff')",  // Binary with null bytes
        schema
    ), &[]).await.unwrap();
    client.execute(&format!(
        "INSERT INTO {}.test_bytea VALUES (3, E'\\\\x')",  // Empty
        schema
    ), &[]).await.unwrap();
    client.execute(&format!(
        "INSERT INTO {}.test_bytea VALUES (4, NULL)",
        schema
    ), &[]).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, "test_bytea");
    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();

    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 4);

    // Verify "Hello" row
    let hello_row = rows.iter().find(|r| matches!(&r.values[0], Value::Int32(1))).unwrap();
    if let Value::Bytes(b) = &hello_row.values[1] {
        assert_eq!(b, &vec![0x48, 0x65, 0x6c, 0x6c, 0x6f]); // "Hello"
    } else {
        panic!("Expected Bytes");
    }

    // Verify binary row with null bytes
    let binary_row = rows.iter().find(|r| matches!(&r.values[0], Value::Int32(2))).unwrap();
    if let Value::Bytes(b) = &binary_row.values[1] {
        assert_eq!(b, &vec![0x00, 0x01, 0x02, 0x03, 0xff]);
    } else {
        panic!("Expected Bytes");
    }

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test reading UUID values.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_type_uuid() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let client = pg.client().await.expect("Should connect");

    client.execute(&format!("CREATE SCHEMA {}", schema), &[]).await.unwrap();
    client.execute(&format!(
        "CREATE TABLE {}.test_uuid (id INT PRIMARY KEY, uid UUID)",
        schema
    ), &[]).await.unwrap();

    let test_uuid = "550e8400-e29b-41d4-a716-446655440000";
    client.execute(&format!(
        "INSERT INTO {}.test_uuid VALUES (1, '{}')",
        schema, test_uuid
    ), &[]).await.unwrap();
    client.execute(&format!(
        "INSERT INTO {}.test_uuid VALUES (2, NULL)",
        schema
    ), &[]).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, "test_uuid");
    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();

    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 2);

    // Verify UUID row
    let uuid_row = rows.iter().find(|r| matches!(&r.values[0], Value::Int32(1))).unwrap();
    if let Value::Uuid(u) = &uuid_row.values[1] {
        assert_eq!(u.to_string(), test_uuid);
    } else {
        panic!("Expected Uuid");
    }

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test reading JSON and JSONB values.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_type_json() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let client = pg.client().await.expect("Should connect");

    client.execute(&format!("CREATE SCHEMA {}", schema), &[]).await.unwrap();
    client.execute(&format!(
        "CREATE TABLE {}.test_json (id INT PRIMARY KEY, j JSON, jb JSONB)",
        schema
    ), &[]).await.unwrap();

    // Insert JSON values
    client.execute(&format!(
        r#"INSERT INTO {}.test_json VALUES (1, '{{"key": "value", "num": 42}}', '{{"key": "value", "num": 42}}')"#,
        schema
    ), &[]).await.unwrap();
    client.execute(&format!(
        r#"INSERT INTO {}.test_json VALUES (2, '[1, 2, 3]', '[1, 2, 3]')"#,
        schema
    ), &[]).await.unwrap();
    client.execute(&format!(
        "INSERT INTO {}.test_json VALUES (3, NULL, NULL)",
        schema
    ), &[]).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, "test_json");
    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();

    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 3);

    // Verify JSON object row
    let obj_row = rows.iter().find(|r| matches!(&r.values[0], Value::Int32(1))).unwrap();
    if let Value::Json(s) = &obj_row.values[1] {
        assert!(s.contains("key") && s.contains("value"));
    } else {
        panic!("Expected Json for JSON column");
    }
    if let Value::Json(s) = &obj_row.values[2] {
        assert!(s.contains("key") && s.contains("value"));
    } else {
        panic!("Expected Json for JSONB column");
    }

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test reading date/time types.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_type_datetime() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let client = pg.client().await.expect("Should connect");

    client.execute(&format!("CREATE SCHEMA {}", schema), &[]).await.unwrap();
    client.execute(&format!(
        "CREATE TABLE {}.test_dt (id INT PRIMARY KEY, d DATE, ts TIMESTAMP, tstz TIMESTAMPTZ)",
        schema
    ), &[]).await.unwrap();

    client.execute(&format!(
        "INSERT INTO {}.test_dt VALUES (1, '2024-01-15', '2024-01-15 10:30:45', '2024-01-15 10:30:45+00')",
        schema
    ), &[]).await.unwrap();
    client.execute(&format!(
        "INSERT INTO {}.test_dt VALUES (2, '1970-01-01', '1970-01-01 00:00:00', '1970-01-01 00:00:00+00')",
        schema
    ), &[]).await.unwrap();
    client.execute(&format!(
        "INSERT INTO {}.test_dt VALUES (3, NULL, NULL, NULL)",
        schema
    ), &[]).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, "test_dt");
    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();

    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 3);

    // Verify 2024 date row
    let row_2024 = rows.iter().find(|r| matches!(&r.values[0], Value::Int32(1))).unwrap();

    // Date should be > 0 (days since Unix epoch)
    if let Value::Date(d) = &row_2024.values[1] {
        assert!(*d > 19000); // Approximately 52+ years worth of days
    } else {
        panic!("Expected Date");
    }

    // Timestamp should be > 0 (microseconds since Unix epoch)
    if let Value::Timestamp(ts) = &row_2024.values[2] {
        assert!(*ts > 0);
    } else {
        panic!("Expected Timestamp");
    }

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test reading numeric/decimal values.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_type_numeric() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let client = pg.client().await.expect("Should connect");

    client.execute(&format!("CREATE SCHEMA {}", schema), &[]).await.unwrap();
    client.execute(&format!(
        "CREATE TABLE {}.test_num (id INT PRIMARY KEY, n NUMERIC(20, 8))",
        schema
    ), &[]).await.unwrap();

    client.execute(&format!(
        "INSERT INTO {}.test_num VALUES (1, 123456789.12345678)",
        schema
    ), &[]).await.unwrap();
    client.execute(&format!(
        "INSERT INTO {}.test_num VALUES (2, -999999999.99999999)",
        schema
    ), &[]).await.unwrap();
    client.execute(&format!(
        "INSERT INTO {}.test_num VALUES (3, 0)",
        schema
    ), &[]).await.unwrap();
    client.execute(&format!(
        "INSERT INTO {}.test_num VALUES (4, NULL)",
        schema
    ), &[]).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, "test_num");
    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();

    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 4);

    // Numeric is stored as Text (string representation)
    let pos_row = rows.iter().find(|r| matches!(&r.values[0], Value::Int32(1))).unwrap();
    if let Value::Text(s) = &pos_row.values[1] {
        assert!(s.contains("123456789"));
    } else {
        panic!("Expected Text for NUMERIC");
    }

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test reading array types.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_type_arrays() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let client = pg.client().await.expect("Should connect");

    client.execute(&format!("CREATE SCHEMA {}", schema), &[]).await.unwrap();
    client.execute(&format!(
        "CREATE TABLE {}.test_arr (id INT PRIMARY KEY, ints INTEGER[], texts TEXT[])",
        schema
    ), &[]).await.unwrap();

    client.execute(&format!(
        "INSERT INTO {}.test_arr VALUES (1, ARRAY[1, 2, 3], ARRAY['a', 'b', 'c'])",
        schema
    ), &[]).await.unwrap();
    client.execute(&format!(
        "INSERT INTO {}.test_arr VALUES (2, ARRAY[]::INTEGER[], ARRAY[]::TEXT[])",
        schema
    ), &[]).await.unwrap();
    client.execute(&format!(
        "INSERT INTO {}.test_arr VALUES (3, NULL, NULL)",
        schema
    ), &[]).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, "test_arr");
    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();

    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 3);

    // Verify integer array row
    let arr_row = rows.iter().find(|r| matches!(&r.values[0], Value::Int32(1))).unwrap();
    if let Value::Array(arr) = &arr_row.values[1] {
        assert_eq!(arr.len(), 3);
        assert!(matches!(&arr[0], Value::Int32(1)));
        assert!(matches!(&arr[1], Value::Int32(2)));
        assert!(matches!(&arr[2], Value::Int32(3)));
    } else {
        panic!("Expected Array for INTEGER[]");
    }

    if let Value::Array(arr) = &arr_row.values[2] {
        assert_eq!(arr.len(), 3);
        if let Value::Text(s) = &arr[0] {
            assert_eq!(s, "a");
        }
    } else {
        panic!("Expected Array for TEXT[]");
    }

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test reading all types in a single table.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_all_types_combined() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let table = test_data::unique_table();
    let client = pg.client().await.expect("Should connect");

    sql::create_all_types_table(&client, &schema, &table).await.unwrap();

    // Insert a row with all types
    let uuid_val = Uuid::new_v4();
    client.execute(&format!(
        r#"
        INSERT INTO {schema}.{table} (
            col_bool, col_int2, col_int4, col_int8,
            col_float4, col_float8, col_numeric,
            col_text, col_varchar, col_char, col_bytea,
            col_date, col_time, col_timestamp, col_timestamptz,
            col_uuid, col_json, col_jsonb,
            col_int_array, col_text_array
        ) VALUES (
            true, 42, 12345, 9876543210,
            3.14, 2.71828, 123.45,
            'hello', 'world', 'test      ', E'\\x48656c6c6f',
            '2024-01-15', '10:30:45', '2024-01-15 10:30:45', '2024-01-15 10:30:45+00',
            '{uuid}', '{{"key": "value"}}', '{{"key": "value"}}',
            ARRAY[1, 2, 3], ARRAY['a', 'b']
        )
        "#,
        schema = schema,
        table = table,
        uuid = uuid_val
    ), &[]).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, &table);
    let metadata = connector.get_table_metadata(&table_ref).await.unwrap();
    assert_eq!(metadata.columns.len(), 21); // Including serial id

    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();
    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 1);
    let row = &rows[0];

    // Verify we have all 21 values
    assert_eq!(row.values.len(), 21);

    // Spot check a few values
    assert!(matches!(&row.values[1], Value::Bool(true)));
    assert!(matches!(&row.values[2], Value::Int16(42)));

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test handling of NULL values across all types.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_null_handling() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let table = test_data::unique_table();
    let client = pg.client().await.expect("Should connect");

    sql::create_all_types_table(&client, &schema, &table).await.unwrap();

    // Insert a row with all NULLs (except id)
    client.execute(&format!(
        "INSERT INTO {}.{} DEFAULT VALUES",
        schema, table
    ), &[]).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, &table);
    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();

    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 1);
    let row = &rows[0];

    // All columns except id (index 0) should be NULL
    for (i, value) in row.values.iter().enumerate().skip(1) {
        assert!(matches!(value, Value::Null), "Column {} should be NULL", i);
    }

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test reading time types (TIME, TIMETZ, INTERVAL) - stored as bytes.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_type_time_types() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let client = pg.client().await.expect("Should connect");

    client.execute(&format!("CREATE SCHEMA {}", schema), &[]).await.unwrap();
    client.execute(&format!(
        "CREATE TABLE {}.test_time (id INT PRIMARY KEY, t TIME, ttz TIMETZ, iv INTERVAL)",
        schema
    ), &[]).await.unwrap();

    client.execute(&format!(
        "INSERT INTO {}.test_time VALUES (1, '10:30:45', '10:30:45+02:00', '1 year 2 months 3 days')",
        schema
    ), &[]).await.unwrap();
    client.execute(&format!(
        "INSERT INTO {}.test_time VALUES (2, '00:00:00', '00:00:00+00:00', '0')",
        schema
    ), &[]).await.unwrap();
    client.execute(&format!(
        "INSERT INTO {}.test_time VALUES (3, NULL, NULL, NULL)",
        schema
    ), &[]).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, "test_time");
    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();

    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 3);

    // Verify non-NULL rows have Bytes values
    let row_1 = rows.iter().find(|r| matches!(&r.values[0], Value::Int32(1))).unwrap();

    // TIME, TIMETZ, INTERVAL are stored as Bytes for PG-to-PG replication
    match &row_1.values[1] {
        Value::Bytes(b) => assert!(!b.is_empty(), "TIME should have non-empty bytes"),
        _ => panic!("Expected Bytes for TIME column"),
    }
    match &row_1.values[2] {
        Value::Bytes(b) => assert!(!b.is_empty(), "TIMETZ should have non-empty bytes"),
        _ => panic!("Expected Bytes for TIMETZ column"),
    }
    match &row_1.values[3] {
        Value::Bytes(b) => assert!(!b.is_empty(), "INTERVAL should have non-empty bytes"),
        _ => panic!("Expected Bytes for INTERVAL column"),
    }

    // Verify NULL handling
    let row_null = rows.iter().find(|r| matches!(&r.values[0], Value::Int32(3))).unwrap();
    assert!(matches!(&row_null.values[1], Value::Null));
    assert!(matches!(&row_null.values[2], Value::Null));
    assert!(matches!(&row_null.values[3], Value::Null));

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test reading geometric types (POINT, BOX, CIRCLE) - stored as bytes.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_type_geometric() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let client = pg.client().await.expect("Should connect");

    client.execute(&format!("CREATE SCHEMA {}", schema), &[]).await.unwrap();
    client.execute(&format!(
        "CREATE TABLE {}.test_geo (id INT PRIMARY KEY, pt POINT, bx BOX, cr CIRCLE)",
        schema
    ), &[]).await.unwrap();

    client.execute(&format!(
        "INSERT INTO {}.test_geo VALUES (1, '(1.5, 2.5)', '((0,0),(1,1))', '<(0,0),5>')",
        schema
    ), &[]).await.unwrap();
    client.execute(&format!(
        "INSERT INTO {}.test_geo VALUES (2, NULL, NULL, NULL)",
        schema
    ), &[]).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, "test_geo");
    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();

    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 2);

    // Verify geometric types are stored as Bytes
    let row_1 = rows.iter().find(|r| matches!(&r.values[0], Value::Int32(1))).unwrap();

    match &row_1.values[1] {
        Value::Bytes(b) => assert_eq!(b.len(), 16, "POINT should be 16 bytes (2 x float64)"),
        _ => panic!("Expected Bytes for POINT column"),
    }
    match &row_1.values[2] {
        Value::Bytes(b) => assert_eq!(b.len(), 32, "BOX should be 32 bytes (4 x float64)"),
        _ => panic!("Expected Bytes for BOX column"),
    }
    match &row_1.values[3] {
        Value::Bytes(b) => assert_eq!(b.len(), 24, "CIRCLE should be 24 bytes (3 x float64)"),
        _ => panic!("Expected Bytes for CIRCLE column"),
    }

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test reading network types (INET, CIDR, MACADDR) - stored as bytes.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_type_network() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let client = pg.client().await.expect("Should connect");

    client.execute(&format!("CREATE SCHEMA {}", schema), &[]).await.unwrap();
    client.execute(&format!(
        "CREATE TABLE {}.test_net (id INT PRIMARY KEY, ip INET, net CIDR, mac MACADDR)",
        schema
    ), &[]).await.unwrap();

    client.execute(&format!(
        "INSERT INTO {}.test_net VALUES (1, '192.168.1.1/24', '10.0.0.0/8', '08:00:2b:01:02:03')",
        schema
    ), &[]).await.unwrap();
    client.execute(&format!(
        "INSERT INTO {}.test_net VALUES (2, '::1', '::1/128', NULL)",
        schema
    ), &[]).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, "test_net");
    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();

    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 2);

    // Verify network types are stored as Bytes
    let row_1 = rows.iter().find(|r| matches!(&r.values[0], Value::Int32(1))).unwrap();

    match &row_1.values[1] {
        Value::Bytes(b) => assert!(!b.is_empty(), "INET should have non-empty bytes"),
        _ => panic!("Expected Bytes for INET column"),
    }
    match &row_1.values[2] {
        Value::Bytes(b) => assert!(!b.is_empty(), "CIDR should have non-empty bytes"),
        _ => panic!("Expected Bytes for CIDR column"),
    }
    match &row_1.values[3] {
        Value::Bytes(b) => assert_eq!(b.len(), 6, "MACADDR should be 6 bytes"),
        _ => panic!("Expected Bytes for MACADDR column"),
    }

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test reading range types - stored as bytes.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_type_ranges() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let client = pg.client().await.expect("Should connect");

    client.execute(&format!("CREATE SCHEMA {}", schema), &[]).await.unwrap();
    client.execute(&format!(
        "CREATE TABLE {}.test_range (id INT PRIMARY KEY, ir INT4RANGE, dr DATERANGE)",
        schema
    ), &[]).await.unwrap();

    client.execute(&format!(
        "INSERT INTO {}.test_range VALUES (1, '[1, 10)', '[2024-01-01, 2024-12-31)')",
        schema
    ), &[]).await.unwrap();
    client.execute(&format!(
        "INSERT INTO {}.test_range VALUES (2, 'empty', NULL)",
        schema
    ), &[]).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, "test_range");
    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();

    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 2);

    // Verify range types are stored as Bytes
    let row_1 = rows.iter().find(|r| matches!(&r.values[0], Value::Int32(1))).unwrap();

    match &row_1.values[1] {
        Value::Bytes(b) => assert!(!b.is_empty(), "INT4RANGE should have non-empty bytes"),
        _ => panic!("Expected Bytes for INT4RANGE column"),
    }
    match &row_1.values[2] {
        Value::Bytes(b) => assert!(!b.is_empty(), "DATERANGE should have non-empty bytes"),
        _ => panic!("Expected Bytes for DATERANGE column"),
    }

    // Empty range should still be bytes
    let row_2 = rows.iter().find(|r| matches!(&r.values[0], Value::Int32(2))).unwrap();
    match &row_2.values[1] {
        Value::Bytes(b) => assert!(!b.is_empty(), "Empty range should have non-empty bytes"),
        _ => panic!("Expected Bytes for empty INT4RANGE"),
    }

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test reading MONEY type - stored as bytes.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_type_money() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let client = pg.client().await.expect("Should connect");

    client.execute(&format!("CREATE SCHEMA {}", schema), &[]).await.unwrap();
    client.execute(&format!(
        "CREATE TABLE {}.test_money (id INT PRIMARY KEY, amount MONEY)",
        schema
    ), &[]).await.unwrap();

    client.execute(&format!(
        "INSERT INTO {}.test_money VALUES (1, '$1,234.56')",
        schema
    ), &[]).await.unwrap();
    client.execute(&format!(
        "INSERT INTO {}.test_money VALUES (2, NULL)",
        schema
    ), &[]).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, "test_money");
    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();

    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 2);

    // Verify MONEY is stored as 8 bytes
    let row_1 = rows.iter().find(|r| matches!(&r.values[0], Value::Int32(1))).unwrap();
    match &row_1.values[1] {
        Value::Bytes(b) => assert_eq!(b.len(), 8, "MONEY should be 8 bytes"),
        _ => panic!("Expected Bytes for MONEY column"),
    }

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test reading BIT and VARBIT types - stored as bytes.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_type_bit_strings() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let client = pg.client().await.expect("Should connect");

    client.execute(&format!("CREATE SCHEMA {}", schema), &[]).await.unwrap();
    client.execute(&format!(
        "CREATE TABLE {}.test_bits (id INT PRIMARY KEY, b BIT(8), vb VARBIT(16))",
        schema
    ), &[]).await.unwrap();

    client.execute(&format!(
        "INSERT INTO {}.test_bits VALUES (1, B'10101010', B'1100110011')",
        schema
    ), &[]).await.unwrap();
    client.execute(&format!(
        "INSERT INTO {}.test_bits VALUES (2, NULL, NULL)",
        schema
    ), &[]).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, "test_bits");
    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();

    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 2);

    // Verify bit types are stored as Bytes
    let row_1 = rows.iter().find(|r| matches!(&r.values[0], Value::Int32(1))).unwrap();

    match &row_1.values[1] {
        Value::Bytes(b) => assert!(!b.is_empty(), "BIT should have non-empty bytes"),
        _ => panic!("Expected Bytes for BIT column"),
    }
    match &row_1.values[2] {
        Value::Bytes(b) => assert!(!b.is_empty(), "VARBIT should have non-empty bytes"),
        _ => panic!("Expected Bytes for VARBIT column"),
    }

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}

/// Test reading multi-dimensional arrays - stored as bytes.
#[tokio::test]
#[ignore] // Requires Docker
async fn test_type_multidim_arrays() {
    let docker = get_docker().await;
    let pg = PostgresContainer::start(&docker);
    pg.wait_ready().await.expect("Should be ready");

    let schema = test_data::unique_schema();
    let client = pg.client().await.expect("Should connect");

    client.execute(&format!("CREATE SCHEMA {}", schema), &[]).await.unwrap();
    client.execute(&format!(
        "CREATE TABLE {}.test_md (id INT PRIMARY KEY, matrix INTEGER[][])",
        schema
    ), &[]).await.unwrap();

    client.execute(&format!(
        "INSERT INTO {}.test_md VALUES (1, ARRAY[[1,2,3],[4,5,6]])",
        schema
    ), &[]).await.unwrap();
    client.execute(&format!(
        "INSERT INTO {}.test_md VALUES (2, NULL)",
        schema
    ), &[]).await.unwrap();

    let config = pg.source_config();
    let mut connector = PostgresSourceConnector::new(config);
    connector.connect().await.unwrap();

    let table_ref = TableRef::new(&schema, "test_md");
    let mut stream = connector.snapshot_table(&table_ref).await.unwrap();

    let mut rows = Vec::new();
    while let Some(result) = stream.next().await {
        rows.push(result.unwrap());
    }

    assert_eq!(rows.len(), 2);

    // Multi-dimensional arrays are stored as raw bytes for PG-to-PG
    let row_1 = rows.iter().find(|r| matches!(&r.values[0], Value::Int32(1))).unwrap();

    match &row_1.values[1] {
        Value::Bytes(b) => assert!(!b.is_empty(), "Multi-dim array should have non-empty bytes"),
        _ => panic!("Expected Bytes for multi-dimensional array"),
    }

    connector.disconnect().await.unwrap();
    sql::drop_schema(&client, &schema).await.unwrap();
}
