# Meridian Ledger

Immutable double-entry financial ledger and settlement core in pure Rust (`std` only — zero external dependencies).

## Guarantees
- **Exact `i64` minor units** with checked arithmetic (`checked_add` / `checked_sub` — no floats, no silent overflow).
- **Zero-sum invariant (`Σ debits == Σ credits`)** enforced before any state mutates.
- **Deadlock-free ordered locking**: participating account IDs are deduplicated and sorted lexicographically prior to acquiring per-account mutexes.
- **Idempotency-Key guard**: compares normalized canonical request payloads (`==`, zero hash collisions); identical retries return the original receipt, conflicting payloads return `LedgerError::IdempotencyConflict`.
- **Atomic transactional outbox**: optional outbound payout event commits in the same step as the journal entry; workers lease unlocked pending/expired rows (`Pending → Leased → Sent` / `DeadLetter`), mirroring PostgreSQL `FOR UPDATE SKIP LOCKED`.

## What Is Included
- `src/lib.rs` — ledger core, ordered locker, idempotency store, outbox relay state machine, and deterministic property-style + concurrency tests.
- `src/main.rs` — runnable demo executing concurrent cross-transfers, draining the outbox, and asserting global zero-sum balance.
- `migrations/001_ledger.sql` — companion PostgreSQL schema with strict constraints and `FOR UPDATE SKIP LOCKED` relay index.

## Run & Test
```bash
cargo test
cargo run
```

## Scope Note
This crate ships the dependency-free deterministic settlement engine and companion PostgreSQL schema migration. An HTTP server (e.g. Axum) and live PostgreSQL/Stripe webhook transport are intentionally left out until wired to a deployment environment.
