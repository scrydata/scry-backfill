# scry-backfill Developer Documentation

This documentation provides comprehensive technical reference for developers working on the scry-backfill database replication system.

## Overview

scry-backfill is a database replication system designed to create test copies of production databases. It supports three operation modes:

| Mode | Description | Use Case |
|------|-------------|----------|
| **Snapshot** | One-time bulk copy using COPY protocol | Initial database seeding |
| **CDC** | Continuous streaming via logical replication | Real-time sync |
| **Hybrid** | Snapshot followed by CDC streaming | Full replication setup |

## Crate Structure

```
scry-backfill/
├── scry-backfill-core/     # Shared abstractions and patterns
│   ├── config/             # Configuration management
│   ├── protocol/           # Core traits and types
│   ├── orchestrator/       # Backfill state machine
│   ├── resilience/         # Retry and circuit breaker
│   ├── rate_limiter/       # Token bucket implementation
│   └── observability/      # Metrics and health checks
│
└── scry-backfill-pg/       # PostgreSQL implementation
    ├── source/             # Source connector (COPY, CDC)
    ├── target/             # Target writer (bulk writes, DML)
    └── types.rs            # PG type system
```

## Documentation Index

### Core Concepts

- **[Architecture](architecture.md)** - System design, data flow, and core abstractions
  - Design principles
  - Core traits (`BackfillProtocol`, `SourceConnector`, `TargetWriter`)
  - Data types (`Value`, `Row`, `ChangeEvent`, `Progress`)
  - Orchestrator state machine

### Implementation Details

- **[PostgreSQL Implementation](postgresql.md)** - Database-specific details
  - Type system and OID handling
  - COPY protocol (binary format)
  - pgoutput logical decoding
  - Replication slot management
  - DDL generation

- **[Configuration](configuration.md)** - Configuration system reference
  - Configuration file format
  - Environment variables
  - All settings with defaults
  - Validation rules

### Operational

- **[Resilience Patterns](resilience.md)** - Fault tolerance mechanisms
  - Retry with exponential backoff
  - Circuit breaker
  - Rate limiting

- **[Debugging Guide](debugging.md)** - Troubleshooting reference
  - CLI diagnostic commands
  - Log levels and filtering
  - Common issues and solutions
  - Performance tuning

### Development

- **[Extending the System](extending.md)** - Development guide
  - Adding new database backends
  - Adding PostgreSQL types
  - Implementing metrics
  - Testing strategies

## Quick Reference

### CLI Commands

```bash
# Run backfill (default)
scry-backfill-pg

# With custom config
scry-backfill-pg --config /path/to/config.toml

# Diagnostic commands
scry-backfill-pg validate-config    # Check configuration
scry-backfill-pg check-connections  # Test connectivity
scry-backfill-pg slot-status        # View replication slot
scry-backfill-pg checkpoint         # View progress
scry-backfill-pg cleanup            # Remove replication resources
```

### Environment Variables

```bash
# Database credentials (always use env vars for secrets)
export SCRY_BACKFILL_SOURCE__PASSWORD="source_password"
export SCRY_BACKFILL_TARGET__PASSWORD="target_password"

# Override settings
export SCRY_BACKFILL_SOURCE__HOST="prod-db.example.com"
export SCRY_BACKFILL_BACKFILL__MODE="snapshot"
export SCRY_BACKFILL_LOG="debug"
```

### Key Files

| File | Purpose |
|------|---------|
| `scry-backfill-core/src/protocol/mod.rs` | Core trait definitions |
| `scry-backfill-core/src/protocol/types.rs` | Shared data types |
| `scry-backfill-core/src/config/mod.rs` | Configuration structures |
| `scry-backfill-pg/src/main.rs` | CLI and orchestrator |
| `scry-backfill-pg/src/types.rs` | PostgreSQL type handling |
| `scry-backfill-pg/src/source/mod.rs` | Source connector |
| `scry-backfill-pg/src/target/mod.rs` | Target writer |

## Known Limitations

1. **Multi-dimensional Arrays** - Stored as bytes, not fully decoded (works via binary passthrough)
2. **Sequences** - Created but values not synchronized (use `setval()` after snapshot)
3. **Foreign Keys** - Constraints created but not deferred during load
4. **Logical Replication** - Requires PostgreSQL `wal_level=logical` configuration

See [Debugging Guide](debugging.md#known-limitations) for workarounds.

## Testing

```bash
# Unit tests (fast, no Docker)
cargo test --workspace

# Integration tests (requires Docker)
cargo test --workspace -- --include-ignored

# Coverage report
cargo llvm-cov --workspace --lcov --output-path lcov.info
```

## Related Resources

- [CLAUDE.md](../CLAUDE.md) - Quick start and project status
- [PostgreSQL Logical Replication](https://www.postgresql.org/docs/current/logical-replication.html)
- [PostgreSQL COPY Protocol](https://www.postgresql.org/docs/current/protocol-flow.html#PROTOCOL-COPY)
