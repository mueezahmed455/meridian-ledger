# Meridian Ledger

[![CI](https://github.com/mueezahmed455/meridian-ledger/actions/workflows/ci.yml/badge.svg)](https://github.com/mueezahmed455/meridian-ledger/actions/workflows/ci.yml)

Crash-durable double-entry financial ledger and HTTP/1.1 JSON settlement server in pure Rust (`std` only — zero external dependencies).

## Guarantees
- **Exact `i64` minor units** with checked arithmetic (`checked_add` / `checked_sub` — no floats, no silent overflow).
- **Zero-sum invariant (`Σ debits == Σ credits`)** enforced before any state mutates.
- **Deadlock-free ordered locking**: participating account IDs are deduplicated and sorted lexicographically prior to acquiring per-account mutexes.
- **Idempotency-Key guard**: compares normalized canonical request payloads (`==`, zero hash collisions); identical retries return the original receipt (`replayed: true`), conflicting payloads return `LedgerError::IdempotencyConflict` (`409 Conflict`).
- **Atomic transactional outbox**: optional outbound payout event commits in the same step as the journal entry; workers lease unlocked pending/expired rows (`Pending → Leased → Sent` / `DeadLetter`), mirroring PostgreSQL `FOR UPDATE SKIP LOCKED`.
- **Crash-durable CRC32 WAL (`src/wal.rs`)**: every account creation, journal posting (with idempotency receipt and outbox intent), and outbox transition is appended as a framed binary record (`MLG1` magic + length + payload + IEEE 802.3 CRC32) and synced with `File::sync_data()` before mutating in-memory balances. On restart, `Ledger::open(path)` replays all CRC-verified frames and truncates any torn tail bytes.

## Project Layout
- `src/lib.rs` — ledger core, ordered locker, idempotency store, outbox relay state machine, WAL replay, and unit/concurrency tests.
- `src/wal.rs` — append-only CRC32 (IEEE 802.3) write-ahead log with `sync_data()` durability and torn-tail truncation.
- `src/http.rs` — multi-threaded HTTP/1.1 JSON API server on `std::net::TcpListener`.
- `src/main.rs` — concurrent settlement demo (`cargo run`) and live server mode (`cargo run -- serve [addr] [wal_path]`).
- `tests/e2e_server.rs` — crash-recovery integration test (including torn-tail corruption) and live multi-client TCP HTTP/1.1 test.
- `migrations/001_ledger.sql` & `docker-compose.yml` — companion PostgreSQL 16 schema with `FOR UPDATE SKIP LOCKED` outbox index.

## Run & Test
```bash
cargo clippy --all-targets -- -D warnings
cargo test
cargo run
```

## Live HTTP/1.1 JSON API
Start the WAL-backed server:
```bash
cargo run -- serve 127.0.0.1:8080 meridian.wal
```

Endpoints:
```bash
# Health check
curl -s http://127.0.0.1:8080/v1/health

# Create accounts
curl -s -X POST http://127.0.0.1:8080/v1/accounts \
  -d '{"id":"clearing","currency":"GBP","allow_overdraft":true}'
curl -s -X POST http://127.0.0.1:8080/v1/accounts \
  -d '{"id":"alice","currency":"GBP","allow_overdraft":false}'
curl -s -X POST http://127.0.0.1:8080/v1/accounts \
  -d '{"id":"bob","currency":"GBP","allow_overdraft":false}'

# Post balanced transfer (201 Created; 200 OK with replayed:true on retry; 409 on conflict; 422 on invalid/insufficient funds)
curl -s -X POST http://127.0.0.1:8080/v1/transfers \
  -H 'Idempotency-Key: fund-alice-1' \
  -d '{"from":"clearing","to":"alice","amount_minor":10000,"currency":"GBP"}'

curl -s -X POST http://127.0.0.1:8080/v1/transfers \
  -H 'Idempotency-Key: pay-bob-1' \
  -d '{"from":"alice","to":"bob","amount_minor":2500,"currency":"GBP","payout_destination":"acct_bob_bank"}'

# Query account balance
curl -s http://127.0.0.1:8080/v1/accounts/bob/balance

# Outbox worker relay
curl -s -X POST http://127.0.0.1:8080/v1/outbox/lease \
  -d '{"worker":"relay-1","lease_ms":30000,"limit":10}'
curl -s -X POST http://127.0.0.1:8080/v1/outbox/1/ack \
  -d '{"worker":"relay-1"}'
```

## Companion PostgreSQL Schema
Spin up PostgreSQL 16 with `migrations/001_ledger.sql` auto-loaded:
```bash
docker compose up -d
```

## Scope Note
- Persistence in the Rust binary is single-node local file WAL (`sync_data()`); log compaction/snapshotting, replication, and a live Rust-to-PostgreSQL driver are not included (the Postgres service in `docker-compose.yml` is a standalone companion schema).
- The HTTP/1.1 server uses `std::net::TcpListener` with thread-per-connection, `Connection: close`, and `Content-Length` framing (no TLS, authentication, keep-alive, or chunked transfer-encoding; place behind a TLS-terminating reverse proxy if exposed beyond localhost).
- External payment rail delivery (e.g. Stripe/SEPA webhook transport) is intentionally decoupled behind the outbox lease/ack API.
