# Scry Backfill Dockerfile
#
# Multi-stage build for the scry-backfill-pg binary
#
# Build:
#   docker build -t scry-backfill .

FROM rust:1.85-bookworm AS builder

# Install build dependencies
RUN apt-get update && apt-get install -y \
    pkg-config \
    libssl-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Copy workspace files
COPY Cargo.toml Cargo.lock ./
COPY scry-backfill-core ./scry-backfill-core
COPY scry-backfill-pg ./scry-backfill-pg
COPY scry-test-receiver ./scry-test-receiver

# Build release binary
RUN cargo build --release --package scry-backfill-pg

# Runtime stage
FROM debian:bookworm-slim

# Install runtime dependencies
RUN apt-get update && apt-get install -y \
    ca-certificates \
    libssl3 \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Create non-root user
RUN useradd -r -s /bin/false -u 1000 scry

# Copy binary from builder
COPY --from=builder /app/target/release/scry-backfill-pg /usr/local/bin/scry-backfill-pg

# Create data directory for DLQ
RUN mkdir -p /var/lib/scry-backfill && chown scry:scry /var/lib/scry-backfill

USER scry

# Expose metrics port
EXPOSE 9090

# Health check via metrics endpoint
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD curl -sf http://localhost:9090/metrics || exit 1

ENTRYPOINT ["scry-backfill-pg"]
CMD ["run"]
