//! End-to-end benchmarks with Docker containers.
//!
//! These benchmarks measure the full backfill pipeline performance including:
//! - PostgreSQL snapshot extraction
//! - CDC setup latency
//! - Receiver parsing vs backfill throughput comparison
//!
//! Run with: `cargo bench -p scry-test-receiver --bench e2e_bench`
//!
//! **Requires Docker to be running.**

use criterion::{
    black_box, criterion_group, criterion_main, BenchmarkId, Criterion, Throughput,
};
use scry_protocol::database_event::read_batch;
use scry_test_receiver::fixtures::{scales, BenchFixtures, FixtureConfig};
use std::time::Duration;
use testcontainers::clients::Cli;
use testcontainers::Container;
use testcontainers_modules::postgres::Postgres;
use tokio::runtime::Runtime;
use tokio_postgres::{Client, NoTls};

// ============================================================================
// Container Infrastructure
// ============================================================================

const TEST_DATABASE: &str = "bench_db";
const TEST_USER: &str = "bench_user";
const TEST_PASSWORD: &str = "bench_password";

/// PostgreSQL container for benchmarks.
struct BenchPostgres<'a> {
    #[allow(dead_code)]
    container: Container<'a, Postgres>,
    port: u16,
    host: String,
}

impl<'a> BenchPostgres<'a> {
    /// Start a new PostgreSQL container.
    fn start(docker: &'a Cli) -> Self {
        let image = Postgres::default()
            .with_db_name(TEST_DATABASE)
            .with_user(TEST_USER)
            .with_password(TEST_PASSWORD);

        let container = docker.run(image);
        let port = container.get_host_port_ipv4(5432);

        Self {
            container,
            port,
            host: "127.0.0.1".to_string(),
        }
    }

    /// Get a connection string.
    fn connection_string(&self) -> String {
        format!(
            "host={} port={} user={} password={} dbname={}",
            self.host, self.port, TEST_USER, TEST_PASSWORD, TEST_DATABASE
        )
    }

    /// Create a tokio-postgres client.
    async fn client(&self) -> anyhow::Result<Client> {
        let conn_str = self.connection_string();
        let (client, connection) = tokio_postgres::connect(&conn_str, NoTls).await?;

        tokio::spawn(async move {
            if let Err(e) = connection.await {
                eprintln!("Connection error: {}", e);
            }
        });

        Ok(client)
    }

    /// Wait for PostgreSQL to be ready.
    async fn wait_ready(&self) -> anyhow::Result<()> {
        for _ in 0..30 {
            if let Ok(client) = self.client().await {
                if client.simple_query("SELECT 1").await.is_ok() {
                    return Ok(());
                }
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        anyhow::bail!("PostgreSQL failed to become ready")
    }

    /// Seed test data using the fixtures module.
    async fn seed_data(&self, count: usize, config: &FixtureConfig) -> anyhow::Result<()> {
        let client = self.client().await?;

        // Create schema
        client.execute("CREATE SCHEMA IF NOT EXISTS public", &[]).await?;

        // Create table
        let ddl = BenchFixtures::generate_table_ddl("public", "bench_data", config);
        client.batch_execute(&ddl).await?;

        // Bulk insert using generate_series
        let sql = BenchFixtures::generate_seed_sql("public", "bench_data", count, config);
        client.batch_execute(&sql).await?;

        Ok(())
    }

    /// Clear the benchmark table.
    async fn clear_table(&self) -> anyhow::Result<()> {
        let client = self.client().await?;
        client.execute("TRUNCATE TABLE public.bench_data", &[]).await?;
        Ok(())
    }

    /// Count rows in the benchmark table.
    async fn count_rows(&self) -> anyhow::Result<i64> {
        let client = self.client().await?;
        let row = client
            .query_one("SELECT COUNT(*) FROM public.bench_data", &[])
            .await?;
        Ok(row.get(0))
    }

    /// Read all rows using COPY TO STDOUT (simulates snapshot).
    async fn copy_all_rows(&self) -> anyhow::Result<Vec<u8>> {
        let client = self.client().await?;
        let copy_stream = client
            .copy_out("COPY public.bench_data TO STDOUT WITH (FORMAT binary)")
            .await?;

        use futures::StreamExt;
        use tokio_postgres::CopyOutStream;

        let stream: CopyOutStream = copy_stream;
        let chunks: Vec<_> = stream.collect().await;

        let mut result = Vec::new();
        for chunk in chunks {
            result.extend(chunk?);
        }

        Ok(result)
    }
}

// ============================================================================
// Benchmarks
// ============================================================================

/// Benchmark database seeding performance.
///
/// Measures how fast we can populate a PostgreSQL database with test data.
fn database_seeding_benchmark(c: &mut Criterion) {
    let docker = Cli::default();
    let rt = Runtime::new().expect("Failed to create runtime");

    let pg = BenchPostgres::start(&docker);
    rt.block_on(pg.wait_ready()).expect("Container failed to start");

    let mut group = c.benchmark_group("e2e/seeding");
    group.sample_size(10); // Fewer samples for slow operations

    let row_counts = [
        ("10k", 10_000),
        ("50k", 50_000),
        ("100k", 100_000),
    ];

    for (name, count) in row_counts {
        let config = scales::medium();

        group.throughput(Throughput::Elements(count as u64));
        group.bench_with_input(
            BenchmarkId::new("rows", name),
            &count,
            |b, &count| {
                b.to_async(&rt).iter(|| async {
                    // Clear and re-seed
                    let _ = pg.clear_table().await;
                    pg.seed_data(count, &config).await.expect("seeding failed");
                    let row_count = pg.count_rows().await.expect("count failed");
                    black_box(row_count)
                });
            },
        );
    }

    group.finish();
}

/// Benchmark COPY protocol read performance (snapshot simulation).
///
/// Measures how fast we can read rows from PostgreSQL using COPY TO STDOUT.
fn copy_snapshot_benchmark(c: &mut Criterion) {
    let docker = Cli::default();
    let rt = Runtime::new().expect("Failed to create runtime");

    let pg = BenchPostgres::start(&docker);
    rt.block_on(async {
        pg.wait_ready().await.expect("Container failed to start");
        let config = scales::medium();
        pg.seed_data(100_000, &config).await.expect("seeding failed");
    });

    let mut group = c.benchmark_group("e2e/copy_snapshot");
    group.sample_size(10);
    group.throughput(Throughput::Elements(100_000));

    group.bench_function("100k_rows", |b| {
        b.to_async(&rt).iter(|| async {
            let bytes = pg.copy_all_rows().await.expect("copy failed");
            black_box(bytes.len())
        });
    });

    group.finish();
}

/// Benchmark receiver throughput vs simulated backfill throughput.
///
/// This benchmark proves that the receiver can parse events faster than
/// the backfill process can produce them.
fn throughput_comparison_benchmark(c: &mut Criterion) {
    let docker = Cli::default();
    let rt = Runtime::new().expect("Failed to create runtime");

    // Setup database with 100K rows
    let pg = BenchPostgres::start(&docker);
    rt.block_on(async {
        pg.wait_ready().await.expect("Container failed to start");
        let config = scales::medium();
        pg.seed_data(100_000, &config).await.expect("seeding failed");
    });

    // Pre-generate serialized batches for receiver benchmark
    let config = FixtureConfig {
        batch_size: 10_000,
        ..scales::medium()
    };
    let batches: Vec<Vec<u8>> = (0..10)
        .map(|seq| BenchFixtures::generate_serialized_batch(&config, seq))
        .collect();

    let mut group = c.benchmark_group("e2e/throughput_comparison");
    group.sample_size(10);
    group.measurement_time(Duration::from_secs(20));

    let total_events = 100_000u64;
    group.throughput(Throughput::Elements(total_events));

    // Benchmark: Database COPY read (simulates backfill source)
    group.bench_function("backfill_copy", |b| {
        b.to_async(&rt).iter(|| async {
            let bytes = pg.copy_all_rows().await.expect("copy failed");
            black_box(bytes.len())
        });
    });

    // Benchmark: Receiver parsing (100K events across 10 batches)
    group.bench_function("receiver_parsing", |b| {
        b.iter(|| {
            let mut total = 0usize;
            for batch_data in &batches {
                let batch = read_batch(black_box(batch_data)).expect("parse should succeed");
                total += batch.events.len();
            }
            black_box(total)
        });
    });

    group.finish();

    // Print comparison hint
    println!("\n=== Throughput Comparison ===");
    println!("Compare 'backfill_copy' vs 'receiver_parsing' throughput.");
    println!("Receiver should be significantly faster (ideally 10x+).");
    println!("If receiver is slower, it may become a bottleneck.\n");
}

/// Benchmark full round-trip: seed -> read -> parse simulation.
///
/// Simulates the complete flow of data from database to parsed events.
fn full_roundtrip_benchmark(c: &mut Criterion) {
    let docker = Cli::default();
    let rt = Runtime::new().expect("Failed to create runtime");

    let pg = BenchPostgres::start(&docker);
    rt.block_on(pg.wait_ready()).expect("Container failed to start");

    let mut group = c.benchmark_group("e2e/roundtrip");
    group.sample_size(10);

    let config = scales::medium();
    let row_count = 10_000;

    group.throughput(Throughput::Elements(row_count as u64));
    group.bench_function("seed_copy_10k", |b| {
        b.to_async(&rt).iter(|| async {
            // Clear existing data
            let _ = pg.clear_table().await;

            // Seed new data
            pg.seed_data(row_count, &config).await.expect("seeding failed");

            // Read via COPY
            let bytes = pg.copy_all_rows().await.expect("copy failed");

            black_box(bytes.len())
        });
    });

    group.finish();
}

// ============================================================================
// Criterion Configuration
// ============================================================================

criterion_group! {
    name = seeding_benches;
    config = Criterion::default()
        .sample_size(10)
        .measurement_time(Duration::from_secs(30));
    targets = database_seeding_benchmark
}

criterion_group! {
    name = snapshot_benches;
    config = Criterion::default()
        .sample_size(10)
        .measurement_time(Duration::from_secs(20));
    targets = copy_snapshot_benchmark
}

criterion_group! {
    name = comparison_benches;
    config = Criterion::default()
        .sample_size(10)
        .measurement_time(Duration::from_secs(30));
    targets = throughput_comparison_benchmark
}

criterion_group! {
    name = roundtrip_benches;
    config = Criterion::default()
        .sample_size(10)
        .measurement_time(Duration::from_secs(20));
    targets = full_roundtrip_benchmark
}

criterion_main!(
    seeding_benches,
    snapshot_benches,
    comparison_benches,
    roundtrip_benches,
);
