# SCRAM-SHA-256 Authentication Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** Add SCRAM-SHA-256 authentication support to the CDC client so it can connect to PostgreSQL 14+ servers with default authentication settings.

**Architecture:** The existing `CdcClient` implements raw PostgreSQL protocol for replication streaming. We'll extend `read_startup_response()` to handle SASL authentication (type 10) using the existing `postgres_protocol::authentication::sasl::ScramSha256` type. This is a 3-round handshake: SASLInitialResponse → SASLContinue → SASLFinal.

**Tech Stack:** `postgres-protocol` (already a dependency), specifically `postgres_protocol::authentication::sasl::{ScramSha256, ChannelBinding, SCRAM_SHA_256}`

---

## Background: PostgreSQL SASL Authentication Flow

```
Client                              Server
   |                                   |
   |--- StartupMessage --------------->|
   |                                   |
   |<-- AuthenticationSASL (type=10) --|  (lists supported mechanisms)
   |                                   |
   |--- SASLInitialResponse ---------->|  (mechanism + client-first-message)
   |                                   |
   |<-- AuthenticationSASLContinue ----|  (type=11, server-first-message)
   |                                   |
   |--- SASLResponse ----------------->|  (client-final-message)
   |                                   |
   |<-- AuthenticationSASLFinal -------|  (type=12, server-signature)
   |                                   |
   |<-- AuthenticationOk (type=0) -----|
   |                                   |
```

---

### Task 1: Add SCRAM Import and State Field

**Files:**
- Modify: `scry-backfill-pg/src/source/cdc_client.rs:10-17`

**Step 1: Add import for postgres-protocol SASL types**

Add after line 17 (after `use tracing::{...}`):

```rust
use postgres_protocol::authentication::sasl::{ChannelBinding, ScramSha256, SCRAM_SHA_256};
```

**Step 2: Run build to verify import works**

Run: `cargo check -p scry-backfill-pg`
Expected: Compiles successfully (postgres-protocol is already a workspace dependency)

**Step 3: Commit**

```bash
git add scry-backfill-pg/src/source/cdc_client.rs
git commit -m "feat(cdc): add SCRAM-SHA-256 imports for SASL authentication"
```

---

### Task 2: Add SCRAM Authentication Type Handler

**Files:**
- Modify: `scry-backfill-pg/src/source/cdc_client.rs:192-211`

**Step 1: Write test for SCRAM mechanism parsing**

Add to the `#[cfg(test)]` module at the end of the file:

```rust
#[test]
fn test_parse_sasl_mechanisms() {
    // AuthenticationSASL body: auth_type (4 bytes) + null-terminated mechanism names
    let body = b"\x00\x00\x00\x0aSCRAM-SHA-256\x00\x00";
    let auth_type = i32::from_be_bytes([body[0], body[1], body[2], body[3]]);
    assert_eq!(auth_type, 10);

    // Parse mechanisms (null-terminated strings after auth_type)
    let mechanisms_data = &body[4..];
    let mut mechanisms = Vec::new();
    let mut start = 0;
    for (i, &byte) in mechanisms_data.iter().enumerate() {
        if byte == 0 {
            if i > start {
                mechanisms.push(String::from_utf8_lossy(&mechanisms_data[start..i]).to_string());
            }
            start = i + 1;
        }
    }

    assert!(mechanisms.contains(&"SCRAM-SHA-256".to_string()));
}
```

**Step 2: Run test to verify it passes**

Run: `cargo test -p scry-backfill-pg test_parse_sasl_mechanisms`
Expected: PASS

**Step 3: Commit**

```bash
git add scry-backfill-pg/src/source/cdc_client.rs
git commit -m "test(cdc): add SCRAM mechanism parsing test"
```

---

### Task 3: Implement SASL Authentication Handler Method

**Files:**
- Modify: `scry-backfill-pg/src/source/cdc_client.rs`

**Step 1: Add new method `handle_sasl_auth` after `send_md5_password` (after line 279)**

```rust
/// Handle SASL/SCRAM-SHA-256 authentication.
async fn handle_sasl_auth(&mut self, body: &[u8]) -> Result<()> {
    // Parse supported mechanisms from AuthenticationSASL message
    // Format: auth_type (4 bytes already consumed) + null-terminated mechanism names + final null
    let mechanisms_data = &body[4..];
    let mut mechanisms = Vec::new();
    let mut start = 0;
    for (i, &byte) in mechanisms_data.iter().enumerate() {
        if byte == 0 {
            if i > start {
                if let Ok(s) = std::str::from_utf8(&mechanisms_data[start..i]) {
                    mechanisms.push(s.to_string());
                }
            }
            start = i + 1;
        }
    }

    debug!(mechanisms = ?mechanisms, "Server supports SASL mechanisms");

    // Check if SCRAM-SHA-256 is supported
    if !mechanisms.iter().any(|m| m == SCRAM_SHA_256) {
        return Err(anyhow!(
            "Server does not support SCRAM-SHA-256. Supported: {:?}",
            mechanisms
        ));
    }

    // Initialize SCRAM state (no TLS = unsupported channel binding)
    let password = self.config.source.password.as_deref().unwrap_or("");
    let mut scram = ScramSha256::new(password.as_bytes(), ChannelBinding::unsupported());

    // Send SASLInitialResponse
    self.send_sasl_initial_response(SCRAM_SHA_256, scram.message()).await?;

    // Read AuthenticationSASLContinue (type 11)
    let continue_data = self.read_sasl_continue().await?;
    scram.update(&continue_data).context("SCRAM update failed")?;

    // Send SASLResponse
    self.send_sasl_response(scram.message()).await?;

    // Read AuthenticationSASLFinal (type 12)
    let final_data = self.read_sasl_final().await?;
    scram.finish(&final_data).context("SCRAM verification failed")?;

    debug!("SCRAM-SHA-256 authentication successful");
    Ok(())
}
```

**Step 2: Run build to verify syntax**

Run: `cargo check -p scry-backfill-pg`
Expected: Errors about missing methods (send_sasl_initial_response, etc.) - this is expected, we'll add them next

**Step 3: Commit**

```bash
git add scry-backfill-pg/src/source/cdc_client.rs
git commit -m "feat(cdc): add SCRAM-SHA-256 authentication handler skeleton"
```

---

### Task 4: Implement SASL Message Sending Methods

**Files:**
- Modify: `scry-backfill-pg/src/source/cdc_client.rs`

**Step 1: Add `send_sasl_initial_response` method after `handle_sasl_auth`**

```rust
/// Send SASLInitialResponse message.
async fn send_sasl_initial_response(&mut self, mechanism: &str, data: &[u8]) -> Result<()> {
    let stream = self.stream.as_mut().ok_or_else(|| anyhow!("Not connected"))?;

    // SASLInitialResponse: 'p' + length + mechanism (null-terminated) + data_length + data
    let msg_len = 4 + mechanism.len() + 1 + 4 + data.len();
    let mut msg = BytesMut::with_capacity(1 + msg_len);
    msg.put_u8(b'p');
    msg.put_i32(msg_len as i32);
    msg.put_slice(mechanism.as_bytes());
    msg.put_u8(0);
    msg.put_i32(data.len() as i32);
    msg.put_slice(data);

    stream.write_all(&msg).await?;
    stream.flush().await?;
    trace!(mechanism = %mechanism, data_len = data.len(), "Sent SASLInitialResponse");
    Ok(())
}

/// Send SASLResponse message.
async fn send_sasl_response(&mut self, data: &[u8]) -> Result<()> {
    let stream = self.stream.as_mut().ok_or_else(|| anyhow!("Not connected"))?;

    // SASLResponse: 'p' + length + data
    let msg_len = 4 + data.len();
    let mut msg = BytesMut::with_capacity(1 + msg_len);
    msg.put_u8(b'p');
    msg.put_i32(msg_len as i32);
    msg.put_slice(data);

    stream.write_all(&msg).await?;
    stream.flush().await?;
    trace!(data_len = data.len(), "Sent SASLResponse");
    Ok(())
}
```

**Step 2: Run build to verify syntax**

Run: `cargo check -p scry-backfill-pg`
Expected: Errors about missing read methods - expected, we'll add them next

**Step 3: Commit**

```bash
git add scry-backfill-pg/src/source/cdc_client.rs
git commit -m "feat(cdc): add SASL message sending methods"
```

---

### Task 5: Implement SASL Message Reading Methods

**Files:**
- Modify: `scry-backfill-pg/src/source/cdc_client.rs`

**Step 1: Add `read_sasl_continue` and `read_sasl_final` methods**

```rust
/// Read AuthenticationSASLContinue message (type 11).
async fn read_sasl_continue(&mut self) -> Result<Vec<u8>> {
    let stream = self.stream.as_mut().ok_or_else(|| anyhow!("Not connected"))?;

    let mut header = [0u8; 5];
    stream.read_exact(&mut header).await?;

    let msg_type = header[0];
    let len = i32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize - 4;

    let mut body = vec![0u8; len];
    if len > 0 {
        stream.read_exact(&mut body).await?;
    }

    if msg_type != b'R' {
        return Err(anyhow!("Expected Authentication message, got '{}'", msg_type as char));
    }

    if body.len() < 4 {
        return Err(anyhow!("AuthenticationSASLContinue message too short"));
    }

    let auth_type = i32::from_be_bytes([body[0], body[1], body[2], body[3]]);
    if auth_type != 11 {
        return Err(anyhow!("Expected AuthenticationSASLContinue (11), got {}", auth_type));
    }

    trace!(data_len = body.len() - 4, "Received AuthenticationSASLContinue");
    Ok(body[4..].to_vec())
}

/// Read AuthenticationSASLFinal message (type 12).
async fn read_sasl_final(&mut self) -> Result<Vec<u8>> {
    let stream = self.stream.as_mut().ok_or_else(|| anyhow!("Not connected"))?;

    let mut header = [0u8; 5];
    stream.read_exact(&mut header).await?;

    let msg_type = header[0];
    let len = i32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize - 4;

    let mut body = vec![0u8; len];
    if len > 0 {
        stream.read_exact(&mut body).await?;
    }

    if msg_type != b'R' {
        return Err(anyhow!("Expected Authentication message, got '{}'", msg_type as char));
    }

    if body.len() < 4 {
        return Err(anyhow!("AuthenticationSASLFinal message too short"));
    }

    let auth_type = i32::from_be_bytes([body[0], body[1], body[2], body[3]]);
    if auth_type != 12 {
        return Err(anyhow!("Expected AuthenticationSASLFinal (12), got {}", auth_type));
    }

    trace!(data_len = body.len() - 4, "Received AuthenticationSASLFinal");
    Ok(body[4..].to_vec())
}
```

**Step 2: Run build to verify all SASL methods compile**

Run: `cargo check -p scry-backfill-pg`
Expected: Compiles (handle_sasl_auth is not yet called)

**Step 3: Commit**

```bash
git add scry-backfill-pg/src/source/cdc_client.rs
git commit -m "feat(cdc): add SASL message reading methods"
```

---

### Task 6: Wire Up SCRAM Handler in read_startup_response

**Files:**
- Modify: `scry-backfill-pg/src/source/cdc_client.rs:192-211`

**Step 1: Add authentication type 10 handler**

Replace the match arm at line 210 (`_ => return Err(anyhow!("Unsupported authentication type: {}", auth_type)),`) with:

```rust
                            10 => {
                                // SASL authentication (SCRAM-SHA-256)
                                self.handle_sasl_auth(&body).await?;
                            }
                            _ => return Err(anyhow!("Unsupported authentication type: {}", auth_type)),
```

The full match block should now be:

```rust
                        match auth_type {
                            0 => debug!("Authentication OK"),
                            3 => {
                                // CleartextPassword - send password
                                self.send_password().await?;
                            }
                            5 => {
                                // MD5Password
                                if body.len() >= 8 {
                                    let salt: [u8; 4] = body[4..8].try_into()?;
                                    self.send_md5_password(&salt).await?;
                                }
                            }
                            10 => {
                                // SASL authentication (SCRAM-SHA-256)
                                self.handle_sasl_auth(&body).await?;
                            }
                            _ => return Err(anyhow!("Unsupported authentication type: {}", auth_type)),
                        }
```

**Step 2: Run build to verify integration**

Run: `cargo check -p scry-backfill-pg`
Expected: Compiles successfully

**Step 3: Run unit tests**

Run: `cargo test -p scry-backfill-pg`
Expected: All tests pass

**Step 4: Commit**

```bash
git add scry-backfill-pg/src/source/cdc_client.rs
git commit -m "feat(cdc): wire up SCRAM-SHA-256 authentication in startup handshake"
```

---

### Task 7: Add Integration Test for SCRAM Authentication

**Files:**
- Modify: `scry-backfill-pg/tests/integration_cdc.rs` (or create if needed)

**Step 1: Check for existing CDC integration tests**

Run: `ls scry-backfill-pg/tests/`
If `integration_cdc.rs` exists, add to it. Otherwise check `integration_replication.rs`.

**Step 2: Add SCRAM auth test**

Add a test that connects via CDC client to a PostgreSQL 14+ container (which uses SCRAM by default):

```rust
#[tokio::test]
#[ignore] // Requires Docker
async fn test_cdc_client_scram_authentication() {
    // Start PostgreSQL container (uses SCRAM-SHA-256 by default in PG14+)
    let container = CdcPostgresContainer::start().await
        .expect("Failed to start PostgreSQL container");

    // Create CDC client config
    let source_config = container.source_config();
    let cdc_config = CdcClientConfig::from_source_config(&source_config);

    // Connect - this should succeed with SCRAM authentication
    let mut client = CdcClient::new(cdc_config);
    let result = client.connect().await;

    assert!(result.is_ok(), "CDC client should connect with SCRAM-SHA-256: {:?}", result.err());

    // Clean up
    let _ = client.close().await;
}
```

**Step 3: Run integration test**

Run: `cargo test -p scry-backfill-pg test_cdc_client_scram_authentication -- --ignored`
Expected: PASS (requires Docker)

**Step 4: Commit**

```bash
git add scry-backfill-pg/tests/
git commit -m "test(cdc): add SCRAM-SHA-256 integration test"
```

---

### Task 8: Update Documentation

**Files:**
- Modify: `CLAUDE.md`

**Step 1: Update the limitations section**

Remove or update any mention of authentication limitations. If there's a "Known Limitations" section mentioning authentication, update it.

**Step 2: Add to implementation details**

In the "Key Implementation Details" section, add under a suitable heading:

```markdown
### Authentication
- Supports cleartext, MD5, and SCRAM-SHA-256 (PostgreSQL 14+ default)
- Uses `postgres-protocol` SASL implementation for SCRAM
- Channel binding not supported (NoTls connections only)
```

**Step 3: Commit**

```bash
git add CLAUDE.md
git commit -m "docs: document SCRAM-SHA-256 authentication support"
```

---

### Task 9: Final Verification

**Step 1: Run full test suite**

Run: `cargo test --workspace`
Expected: All unit tests pass

**Step 2: Run clippy**

Run: `cargo clippy --workspace`
Expected: No warnings

**Step 3: Run format check**

Run: `cargo fmt --check`
Expected: No formatting issues

**Step 4: Run the E2E test that originally failed**

Run the E2E test in scry-platform that triggered this issue.
Expected: PASS - CDC client connects successfully

**Step 5: Final commit if any fixes needed**

If clippy or fmt revealed issues, fix and commit:
```bash
git add -A
git commit -m "fix(cdc): address clippy/fmt issues"
```

---

## Summary

This plan adds SCRAM-SHA-256 authentication support to the CDC client by:

1. **Reusing existing infrastructure**: The `postgres-protocol` crate already provides a complete SCRAM implementation
2. **Minimal changes**: Only `cdc_client.rs` needs modification
3. **Following PostgreSQL protocol**: Proper SASL message exchange (Initial → Continue → Final)
4. **Backward compatible**: MD5 and cleartext auth still work

Total: 9 tasks with ~150 lines of new code.
