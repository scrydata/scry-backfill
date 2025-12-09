//! Static parsing benchmarks for the test receiver.
//!
//! These benchmarks measure the performance of deserializing `DatabaseEventBatch`
//! payloads without requiring any external dependencies (no Docker).
//!
//! Run with: `cargo bench -p scry-test-receiver --bench parsing_bench`

use criterion::{
    black_box, criterion_group, criterion_main, BenchmarkId, Criterion, Throughput,
};
use scry_protocol::database_event::read_batch;
use scry_test_receiver::fixtures::{scales, BenchFixtures, FixtureConfig};

/// Benchmark parsing batches of varying sizes.
///
/// Measures: events/sec and bytes/sec for batch sizes 10, 100, 1000, 10000.
fn parsing_by_batch_size(c: &mut Criterion) {
    let mut group = c.benchmark_group("parsing/batch_size");

    let batch_sizes = [
        ("10", 10),
        ("100", 100),
        ("1000", 1000),
        ("10000", 10000),
    ];

    for (name, size) in batch_sizes {
        let config = FixtureConfig {
            batch_size: size,
            ..scales::medium()
        };
        let serialized = BenchFixtures::generate_serialized_batch(&config, 0);
        let bytes_len = serialized.len();

        // Measure events throughput
        group.throughput(Throughput::Elements(size as u64));
        group.bench_with_input(
            BenchmarkId::new("events", name),
            &serialized,
            |b, data| {
                b.iter(|| {
                    let batch = read_batch(black_box(data)).expect("parse should succeed");
                    black_box(batch)
                });
            },
        );

        // Measure bytes throughput
        group.throughput(Throughput::Bytes(bytes_len as u64));
        group.bench_with_input(
            BenchmarkId::new("bytes", name),
            &serialized,
            |b, data| {
                b.iter(|| {
                    let batch = read_batch(black_box(data)).expect("parse should succeed");
                    black_box(batch)
                });
            },
        );
    }

    group.finish();
}

/// Benchmark parsing by operation type.
///
/// Compares INSERT (new_row only) vs UPDATE (old_row + new_row) vs DELETE (old_row only).
fn parsing_by_operation_type(c: &mut Criterion) {
    let mut group = c.benchmark_group("parsing/operation_type");

    let config = FixtureConfig {
        batch_size: 1000,
        ..scales::medium()
    };

    // INSERT-only batch
    let insert_batch = BenchFixtures::generate_serialized_batch(&config, 0);
    group.throughput(Throughput::Elements(1000));
    group.bench_with_input(
        BenchmarkId::new("type", "insert_1000"),
        &insert_batch,
        |b, data| {
            b.iter(|| {
                let batch = read_batch(black_box(data)).expect("parse should succeed");
                black_box(batch)
            });
        },
    );

    // Mixed batch (70% INSERT, 20% UPDATE, 10% DELETE)
    let mixed_batch = BenchFixtures::generate_serialized_mixed_batch(&config, 0);
    group.bench_with_input(
        BenchmarkId::new("type", "mixed_1000"),
        &mixed_batch,
        |b, data| {
            b.iter(|| {
                let batch = read_batch(black_box(data)).expect("parse should succeed");
                black_box(batch)
            });
        },
    );

    group.finish();
}

/// Benchmark parsing with and without JSON columns.
///
/// JSONB columns add variable-length data that can affect parsing performance.
fn parsing_by_column_complexity(c: &mut Criterion) {
    let mut group = c.benchmark_group("parsing/column_complexity");

    let batch_size = 1000;

    // Simple: no JSON
    let simple_config = FixtureConfig {
        batch_size,
        include_json: false,
        text_column_size: 50,
        ..scales::small()
    };
    let simple_batch = BenchFixtures::generate_serialized_batch(&simple_config, 0);

    group.throughput(Throughput::Elements(batch_size as u64));
    group.bench_with_input(
        BenchmarkId::new("columns", "simple_4cols"),
        &simple_batch,
        |b, data| {
            b.iter(|| {
                let batch = read_batch(black_box(data)).expect("parse should succeed");
                black_box(batch)
            });
        },
    );

    // Complex: with JSON
    let complex_config = FixtureConfig {
        batch_size,
        include_json: true,
        text_column_size: 100,
        ..scales::medium()
    };
    let complex_batch = BenchFixtures::generate_serialized_batch(&complex_config, 0);

    group.bench_with_input(
        BenchmarkId::new("columns", "complex_5cols_json"),
        &complex_batch,
        |b, data| {
            b.iter(|| {
                let batch = read_batch(black_box(data)).expect("parse should succeed");
                black_box(batch)
            });
        },
    );

    group.finish();
}

/// Benchmark sustained throughput by parsing multiple batches.
///
/// Simulates processing a stream of 100K events across multiple batches.
fn parsing_sustained_throughput(c: &mut Criterion) {
    let mut group = c.benchmark_group("parsing/sustained");

    let config = FixtureConfig {
        batch_size: 10_000,
        ..scales::medium()
    };

    // Pre-generate 10 batches of 10K events each = 100K events total
    let batches: Vec<Vec<u8>> = (0..10)
        .map(|seq| BenchFixtures::generate_serialized_batch(&config, seq))
        .collect();

    let total_events = 100_000u64;
    let total_bytes: u64 = batches.iter().map(|b| b.len() as u64).sum();

    group.throughput(Throughput::Elements(total_events));
    group.bench_function("events_100k", |b| {
        b.iter(|| {
            let mut total = 0usize;
            for batch_data in &batches {
                let batch = read_batch(black_box(batch_data)).expect("parse should succeed");
                total += batch.events.len();
            }
            black_box(total)
        });
    });

    group.throughput(Throughput::Bytes(total_bytes));
    group.bench_function("bytes_100k", |b| {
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
}

/// Benchmark text column size impact.
///
/// Tests how varying text column sizes affect parsing performance.
fn parsing_by_text_size(c: &mut Criterion) {
    let mut group = c.benchmark_group("parsing/text_size");

    let text_sizes = [
        ("10bytes", 10),
        ("50bytes", 50),
        ("200bytes", 200),
        ("1000bytes", 1000),
    ];

    for (name, text_size) in text_sizes {
        let config = FixtureConfig {
            batch_size: 1000,
            text_column_size: text_size,
            include_json: false,
            ..scales::small()
        };
        let serialized = BenchFixtures::generate_serialized_batch(&config, 0);

        group.throughput(Throughput::Elements(1000));
        group.bench_with_input(
            BenchmarkId::new("text", name),
            &serialized,
            |b, data| {
                b.iter(|| {
                    let batch = read_batch(black_box(data)).expect("parse should succeed");
                    black_box(batch)
                });
            },
        );
    }

    group.finish();
}

criterion_group!(
    benches,
    parsing_by_batch_size,
    parsing_by_operation_type,
    parsing_by_column_complexity,
    parsing_sustained_throughput,
    parsing_by_text_size,
);

criterion_main!(benches);
