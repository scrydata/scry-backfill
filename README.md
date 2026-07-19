# scry-backfill

Database replication tool for [scry-platform](https://github.com/scrydata/scry-platform).
It streams a source PostgreSQL database — an initial snapshot plus ongoing
logical-replication CDC — over HTTP/2 to a scry-platform receiver, which
rebuilds the data into an isolated **shadow** database for migration and
performance testing.

```
Source PostgreSQL → scry-backfill → (HTTP/2, FlatBuffers) → scry-platform → shadow DB
```

The binary (`scry-backfill-pg`) runs source-side, next to the database you
want to shadow.

## Run the published image

Container images are published to the GitHub Container Registry, multi-arch
(`linux/amd64` + `linux/arm64`), tagged with each release version and `latest`:

```bash
docker pull ghcr.io/scrydata/scry-backfill:latest
```

Configure it with environment variables and run (metrics are exposed on
`:9090`):

```bash
docker run --rm -p 9090:9090 \
  -e SCRY_BACKFILL_SOURCE__HOST=prod-db.example.com \
  -e SCRY_BACKFILL_SOURCE__PORT=5432 \
  -e SCRY_BACKFILL_SOURCE__DATABASE=app \
  -e SCRY_BACKFILL_SOURCE__USER=replication_user \
  -e SCRY_BACKFILL_SOURCE__PASSWORD=secret \
  -e SCRY_BACKFILL_PRODUCER__SHADOW_ID=my-shadow-db \
  -e SCRY_BACKFILL_PRODUCER__ENDPOINT=http://scry-platform:8080/events/cdc/binary \
  ghcr.io/scrydata/scry-backfill:latest
```

The image's entrypoint is `scry-backfill-pg` and its default command is `run`.
Override the command to use the other subcommands, for example:

```bash
# Validate configuration and check connectivity before a real run
docker run --rm ghcr.io/scrydata/scry-backfill:latest validate-config
docker run --rm ghcr.io/scrydata/scry-backfill:latest check-connections
```

To use a config file instead of environment variables, mount it and pass
`--config`:

```bash
docker run --rm -v "$(pwd)/scry-backfill.toml:/etc/scry/scry-backfill.toml:ro" \
  ghcr.io/scrydata/scry-backfill:latest --config /etc/scry/scry-backfill.toml run
```

### Subcommands

| Command | Purpose |
|---------|---------|
| `run` (default) | Run the backfill (snapshot and/or CDC stream) |
| `validate-config` | Validate the configuration file |
| `check-connections` | Check source and target connectivity |
| `slot-status` | Show logical-replication slot status |
| `checkpoint` | Force a checkpoint save |
| `cleanup` | Clean up replication resources (slot and publication) |

## Source database prerequisites

The source PostgreSQL must have logical replication enabled and a replication
role available:

```sql
-- postgresql.conf (requires restart)
wal_level = logical
max_replication_slots = 4
max_wal_senders = 4

-- Replication role
CREATE USER replication_user WITH REPLICATION PASSWORD 'secret';
GRANT SELECT ON ALL TABLES IN SCHEMA public TO replication_user;
```

## Build from source

```bash
cargo build --release
./target/release/scry-backfill-pg --config scry-backfill.toml
```

Full configuration reference and operational detail live in
[`docs/`](docs/) and [`CLAUDE.md`](CLAUDE.md).

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or
  <http://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or
  <http://opensource.org/licenses/MIT>)

at your option.

Unless you explicitly state otherwise, any contribution intentionally
submitted for inclusion in the work by you, as defined in the Apache-2.0
license, shall be dual licensed as above, without any additional terms or
conditions.
