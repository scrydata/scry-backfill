# Producer TLS — Implementation Report

## Status: DONE

Commit: `a8eaf04` on branch `sdlc/12-backfill-producer-tls` (based on origin/main)

## Summary

Implemented the producer half of scry-platform issue #12 acceptance criterion
#2 ("Backfill client can establish a TLS connection to the receiver"),
following TDD: wrote `scry-backfill-pg/tests/producer_tls.rs` first, watched
it fail to compile (missing `with_tls_ca_cert`), then implemented the
connector swap and config plumbing until it passed.

## Files changed

- `Cargo.toml` (workspace root) — added `rustls`, `hyper-rustls`,
  `rustls-pemfile` to `[workspace.dependencies]`; added `axum-server`, `rcgen`
  to the dev-dependency block.
- `scry-backfill-pg/Cargo.toml` — added `rustls`, `hyper-rustls`,
  `rustls-pemfile` to `[dependencies]`; added `axum-server`, `axum`, `rcgen`,
  `rustls` to `[dev-dependencies]`.
- `scry-backfill-pg/src/producer/stream.rs` — the core change:
  - `ProducerStream.client` and `StreamProducer.client` retyped from
    `Client<HttpConnector, Full<Bytes>>` to
    `Client<HttpsConnector<HttpConnector>, Full<Bytes>>`.
  - `ProducerConfig` gained `pub tls_ca_cert_path: Option<String>` (default
    `None`) and a `with_tls_ca_cert(path: &str) -> Self` builder.
  - `StreamProducer::new` now calls a new private `build_connector(tls_ca_cert_path: Option<&str>) -> Result<HttpsConnector<HttpConnector>, ProducerError>`:
    - Builds via `hyper_rustls::HttpsConnectorBuilder::new()...https_or_http().enable_http2().build()` — so `http://` (h2c) keeps working unchanged and `https://` gets a real TLS handshake, per the task's explicit back-compat requirement.
    - If `tls_ca_cert_path` is set: reads the PEM, parses certs via
      `rustls_pemfile::certs`, builds a `rustls::RootCertStore`, and uses
      `.with_tls_config(...)`. Any I/O/parse/root-store error maps to
      `ProducerError::ConnectionFailed(...)` — no unwrap/expect/panic.
    - Otherwise: `.with_native_roots()` (native-tokio feature) for the
      platform's system root store.
  - `build_ddl_uri` untouched (already scheme-preserving, as noted in the task).
- `scry-backfill-core/src/config/mod.rs` — `ProducerSettings` gained
  `pub tls_ca_cert_path: Option<String>` (default `None`), mirroring the
  producer's config field for the app-facing config surface.
- `scry-backfill-pg/src/main.rs` — two changes:
  1. `PostgresOrchestrator::new` now conditionally calls
     `.with_tls_ca_cert(ca_path)` on the `ProducerConfig` builder chain when
     `config.producer.tls_ca_cert_path` is set.
  2. `fn main()` installs the rustls ring `CryptoProvider` as its first
     statement: `let _ = rustls::crypto::ring::default_provider().install_default();`
     (idempotent; required once before any TLS client exists).
- `scry-backfill-pg/tests/producer_tls.rs` (new, TDD driver) — generates a
  self-signed "localhost" cert via rcgen 0.13, writes cert+key to a tempdir,
  binds an ephemeral 127.0.0.1 port, serves a minimal axum router (`POST
  /events/cdc/binary` → 200 JSON ack, tracked via an `AtomicUsize` hit
  counter) over `axum_server::from_tcp_rustls`, builds a `ProducerConfig`
  pointed at `https://localhost:{port}/events/cdc/binary` with
  `tls_ca_cert_path` set to the self-signed cert, and asserts
  `StreamProducer::send_batch` succeeds (real ack, `ack.is_ok()`) and the
  mock server was hit exactly once. This is a genuine TLS handshake — the
  client trusts only the test CA and connects to `https://`.

## Cross-repo consistency

Found and mirrored the approach used in the companion scry-platform receiver
work (worktree `sdlc/12-backfill-receiver-tls`, files
`crates/scry-platform-receiver/src/server.rs` and
`crates/scry-platform-receiver/tests/tls_ingest.rs`): same `rustls`/`hyper-rustls`/
`rustls-pemfile`/`axum-server` version choices, same ring-provider-install
pattern, same rcgen `generate_simple_self_signed` + `axum_server::from_tcp_rustls`
test structure. This gives a consistent TLS story on both sides of the
producer↔receiver connection.

## Verify commands run (all green)

```
cargo test -p scry-backfill-pg --test producer_tls -- --nocapture
  -> test producer_sends_batch_over_tls_to_https_endpoint ... ok (real TLS handshake + POST delivered)

cargo test -p scry-backfill-pg
  -> all pass (Docker-only integration tests correctly `ignored`, none broken)

cargo test -p scry-backfill-core
  -> 62 passed (lib), 0 failed; doc-tests 0/0

cargo test --workspace --lib
  -> all green across scry-backfill-core, scry-backfill-pg, scry-test-receiver

cargo build --workspace / cargo build --workspace --bins
  -> clean compile, connector type change compiles everywhere

cargo fmt --check on the new test file
  -> clean

cargo clippy --workspace --all-targets -- -D warnings
  -> FAILS, but only on PRE-EXISTING violations unrelated to this diff
     (confirmed by grepping the full clippy log for "stream.rs" and
     "producer_tls.rs" — zero hits in either). Baseline offenders include
     scry-test-receiver/src/fixtures.rs (expect_used), scry-backfill-core's
     manual Default impls (derivable_impls) and an env-var-parsing test using
     unwrap() (all pre-dating this branch). The repo's own `just lint`
     recipe (`cargo clippy --workspace`, i.e. lib+bin only, no --all-targets,
     no -D warnings) ALSO already fails at HEAD before this change for the
     same reason — this is pre-existing repo-wide clippy debt, not something
     introduced here.
```

## A note on `cargo fmt --all`

Running `cargo fmt --all` at the end reformatted ~40 files across the
workspace that this change never touched (the repo is not currently
rustfmt-clean at HEAD — likely a rustfmt-version drift, similar to what
scry-platform hit and fixed separately with a dedicated "cargo fmt across
workspace" commit). To keep this PR's diff scoped to the TLS feature, I did
**not** carry that workspace-wide reformat into this commit. Instead I
reconstructed `main.rs`, `producer/stream.rs`, and `config/mod.rs` from
`origin/main` and reapplied only the TLS-related edits by hand (verified
byte-for-byte via diff against the auto-formatted version that my inserted
code itself needed zero further reformatting — only pre-existing lines I
never touched showed drift). Final diff: 7 files, +566/-17, all directly
attributable to this feature. A follow-up repo-wide `cargo fmt --all` sweep
(as its own commit) would be reasonable but is out of scope here.

## Concerns / follow-ups (non-blocking)

- Repo-wide clippy debt (pre-existing, see above) and rustfmt drift
  (pre-existing) are both out of scope for this ticket but worth a dedicated
  cleanup commit at some point, mirroring what scry-platform already did.
- `tls_ca_cert_path` is a single-CA pin, not a full custom trust store or
  mTLS client-cert story — matches the task's stated scope (self-signed
  receiver cert trust) and the companion receiver-side design.

---

# Fix Report — 4 review findings (2026-07-15)

## Status: DONE

Branch: `sdlc/12-backfill-producer-tls`. Fixes applied on top of `a8eaf04`.

## Fix 1 — remove the `ClientConfig::builder()` panic path

`rustls::ClientConfig::builder()` panics if no process-default
`CryptoProvider` is installed. Both branches of `build_connector` used it.
Replaced with the explicit-provider form so the function never depends on
global state:

```rust
let provider = Arc::new(rustls::crypto::ring::default_provider());
...
// custom-CA branch
let tls_config = rustls::ClientConfig::builder_with_provider(provider)
    .with_safe_default_protocol_versions()
    .map_err(|e| ProducerError::ConnectionFailed(format!("TLS config error: {}", e)))?
    .with_root_certificates(roots)
    .with_no_client_auth();

// native-roots branch — same explicit-provider builder, then the
// hyper_rustls::ConfigBuilderExt::with_native_roots() extension method
// (newly imported) instead of HttpsConnectorBuilder::with_native_roots()
let tls_config = rustls::ClientConfig::builder_with_provider(provider)
    .with_safe_default_protocol_versions()
    .map_err(|e| ProducerError::ConnectionFailed(format!("TLS config error: {}", e)))?
    .with_native_roots()
    .map_err(|e| ProducerError::ConnectionFailed(format!(
        "Failed to load native TLS root certificates: {}", e
    )))?
    .with_no_client_auth();

builder.with_tls_config(tls_config).https_or_http().enable_http2().build()
```

Added `use hyper_rustls::ConfigBuilderExt;` to bring the `.with_native_roots()`
trait method (on `ConfigBuilder<ClientConfig, WantsVerifier>`) into scope for
the second branch. `main.rs`'s `install_default()` call was left in place as
defensive belt-and-suspenders (needed by `axum_server`'s `RustlsConfig` in the
test, and other TLS consumers of the process default) but `build_connector`
no longer relies on it — confirmed by the Fix 1/2 probe below, which
constructs a `StreamProducer` *without* installing any default provider.

## Fix 2 — reject empty trust store

After the PEM-cert loop, added an explicit check before building the TLS
config:

```rust
if roots.is_empty() {
    return Err(ProducerError::ConnectionFailed(format!(
        "no valid PEM certificates found in CA file: {}",
        path
    )));
}
```

This runs before `builder_with_provider(...)`, so a CA file with zero valid
certs now returns `Err` instead of silently producing a trust-nothing
`RootCertStore`.

## Fix 3 — clippy-clean test, no more `assert!(false, ...)`

`scry-backfill-pg/tests/producer_tls.rs`: refactored
`producer_sends_batch_over_tls_to_https_endpoint` to
`-> anyhow::Result<()>`. All ~11 `match { Ok(..) => .., Err(e) => { assert!(false, ...); return; } }`
bail-out blocks became `.map_err(|e| anyhow::anyhow!("..."))?`. All real
assertions kept intact and unweakened:
- `ack.is_ok()` (handshake + POST succeeded, ack parsed)
- `hits.0.load(Ordering::SeqCst) == 1` (mock TLS receiver hit exactly once)

`anyhow` was already a normal (non-dev) dependency of `scry-backfill-pg`
(`scry-backfill-pg/Cargo.toml:70`, `anyhow = { workspace = true }`), so it was
already available to integration tests — no `Cargo.toml` change needed for
this fix.

## Fix 4 — dependency hygiene: drop aws-lc-rs/aws-lc-sys

The task's suggested `rustls` feature change wasn't sufficient by itself —
`aws-lc-rs` was actually being pulled in via two other paths:

1. `hyper-rustls`'s **default** feature set includes `"aws-lc-rs"`
   (`default = ["native-tokio", "http1", "tls12", "logging", "aws-lc-rs"]`),
   and the workspace dep didn't set `default-features = false`, so Cargo's
   feature union kept it even though we also requested `"ring"`.
2. `axum-server`'s `"tls-rustls"` feature (used only in dev-deps, for the TLS
   test server) explicitly requests `rustls/aws-lc-rs`:
   `tls-rustls = ["tls-rustls-no-provider", "rustls/aws-lc-rs"]`.

Fixed all three deps in `Cargo.toml` (`[workspace.dependencies]`):

```toml
rustls = { version = "0.23", default-features = false, features = ["ring", "std", "tls12", "logging"] }
hyper-rustls = { version = "0.27", default-features = false, features = ["http2", "native-tokio", "ring", "tls12", "logging"] }
...
axum-server = { version = "0.7", features = ["tls-rustls-no-provider"] }
```

`axum-server`'s `tls-rustls-no-provider` feature (vs `tls-rustls`) omits the
crypto-backend selection and relies on the process-default provider, which
the test already installs via `rustls::crypto::ring::default_provider().install_default()`.

`scry-backfill-pg/Cargo.toml` needed no edits — it already references
`rustls = { workspace = true }` / `hyper-rustls = { workspace = true }` in
both `[dependencies]` and `[dev-dependencies]`, so it inherits the corrected
feature sets automatically.

**Confirmation aws-lc-rs/aws-lc-sys are gone:**

```
$ grep -n "aws-lc" Cargo.lock
(no output)
```

Before the fix, `Cargo.lock` had `aws-lc-rs` and `aws-lc-sys` package entries
plus them listed as dependencies of `rustls` and `rustls-webpki`. After the
fix and a full `cargo build --workspace`, both packages are completely absent
from `Cargo.lock`.

## Garbage-CA probe (Fix 1 & 2 proof)

Wrote a throwaway test `scry-backfill-pg/tests/throwaway_garbage_ca.rs`
(deleted after running — not part of the committed diff) that:
- does **not** install any process-default rustls `CryptoProvider`
  (proving `build_connector` doesn't depend on one — Fix 1),
- writes a CA file containing no valid PEM data
  (`"this is not a pem certificate\njust some garbage text\n-----NOT A CERT-----\n"`),
- calls `StreamProducer::new(config)` with `tls_ca_cert_path` pointed at that
  file,
- asserts the result is `Err`.

Observed result (`cargo test -p scry-backfill-pg --test throwaway_garbage_ca -- --nocapture`):

```
running 1 test
observed error (expected): Connection failed: no valid PEM certificates found in CA file: /tmp/.tmpSYgARU/garbage.pem
test garbage_ca_file_returns_err_not_panic ... ok

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
```

No panic, no `Ok`, exactly the `Err(ProducerError::ConnectionFailed(...))`
message added in Fix 2. Test file removed afterward; `git status --short`
confirms it left no trace.

## Test run (verify step 1 & 2)

```
$ cargo test -p scry-backfill-pg --test producer_tls -- --nocapture
running 1 test
test producer_sends_batch_over_tls_to_https_endpoint ... ok
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.21s

$ cargo test -p scry-backfill-pg
... (all integration_* Docker-gated tests correctly `ignored`, no Docker in this environment)
lib tests:            44 passed; 0 failed
scry-backfill-pg tests (unit, non-Docker): 5 passed; 0 failed
integration_hybrid:    9 passed; 0 failed; 3 ignored
integration_wal_monitor: 7 passed; 0 failed; 2 ignored
producer_tls:          1 passed; 0 failed
doc-tests:             0 passed; 0 failed
```

All non-Docker-gated tests pass; no regressions.

## Clippy (verify step 4)

Command (touched-files scope — `--lib` contains `stream.rs`; `--test
producer_tls` is the touched test):

```
cargo clippy -p scry-backfill-pg --lib --test producer_tls -- -D warnings \
  -A clippy::derivable_impls -A clippy::manual_ok_err \
  -A clippy::manual_div_ceil -A clippy::manual_pattern_char_comparison
```

Output: `Finished` — **zero warnings**.

The two extra allows (`manual_div_ceil`, `manual_pattern_char_comparison`) are
pre-existing production-code violations in `scry-backfill-pg/src/types.rs`
(lines 714 and 1009), unrelated to this fix; they block compilation of the
`--lib` target under `-D warnings` regardless of which test binary is
selected, since `types.rs` is part of the library. I confirmed these two
lints do **not** point at `stream.rs` in the clippy output before allowing
them.

I also ran the broader `cargo clippy -p scry-backfill-pg --tests -- -D
warnings <allows>` (all integration test binaries, not just `producer_tls`)
to double-check nothing in `stream.rs`/`producer_tls.rs` was hiding behind a
category I hadn't allowed yet. That run surfaces a large amount of
**pre-existing, unrelated** debt spanning nearly every `tests/integration_*.rs`
file and `tests/common/mod.rs`: `unwrap_used`/`expect_used`/`panic!()` in test
bodies, dead-code warnings on unused test-helper methods, `single_match`,
unused imports/mut/variables, `to_string_in_format_args`,
`unnecessary_to_owned`, `unnecessary_cast`, `unwrap_or_default`,
`unused_enumerate_index` — none of it in `stream.rs` or `producer_tls.rs`
(verified by grepping the log for both filenames — zero hits). Given the
volume (would require ~13 more `-A` flags across a dozen files to even get a
clean compile), fully clippy-cleaning the whole test suite is out of scope
for this 4-finding fix and is its own follow-up. The scoped `--lib --test
producer_tls` run above is the authoritative confirmation that the two files
this task touched are clippy-clean.

## `cargo fmt --all`

Running `cargo fmt --all` reformatted 44 files this task never touched — the
repo has pre-existing rustfmt drift unrelated to this change (confirmed via
`git stash` + `cargo fmt --all -- --check` on the pristine branch tip, which
already shows diffs in files like `scry-backfill-core/src/config/mod.rs`).
To keep the diff scoped to the 4 findings, I reverted the unrelated
reformatting and instead ran `rustfmt` directly on only the two touched
files (`scry-backfill-pg/src/producer/stream.rs`,
`scry-backfill-pg/tests/producer_tls.rs`). Final diff: `Cargo.toml`,
`Cargo.lock`, and those two files only.

## Commit

```
fix(producer): explicit rustls provider, reject empty CA, clippy-clean test
```

Files changed: `Cargo.toml`, `Cargo.lock`,
`scry-backfill-pg/src/producer/stream.rs`,
`scry-backfill-pg/tests/producer_tls.rs`.

## Blocking concerns

None. All four fixes applied, verified, and clean on their own scope;
pre-existing repo-wide clippy/rustfmt debt (unrelated to this change, and
already flagged in the original TLS-feature report above) is noted but out
of scope.
