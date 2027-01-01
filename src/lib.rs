pub mod http;
pub mod wal;

use std::collections::HashMap;
use std::fmt;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};

use crate::wal::{Wal, WalRecord};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Direction {
    Debit,
    Credit,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct LedgerLine {
    pub account_id: String,
    pub direction: Direction,
    pub amount_minor: i64,
}

impl LedgerLine {
    pub fn debit(account_id: impl Into<String>, amount_minor: i64) -> Self {
        Self {
            account_id: account_id.into(),
            direction: Direction::Debit,
            amount_minor,
        }
    }

    pub fn credit(account_id: impl Into<String>, amount_minor: i64) -> Self {
        Self {
            account_id: account_id.into(),
            direction: Direction::Credit,
            amount_minor,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PayoutIntent {
    pub destination: String,
    pub amount_minor: i64,
    pub currency: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostRequest {
    pub idempotency_key: String,
    pub currency: String,
    pub description: String,
    pub lines: Vec<LedgerLine>,
    pub payout: Option<PayoutIntent>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CanonicalRequest {
    currency: String,
    lines: Vec<LedgerLine>,
    payout: Option<PayoutIntent>,
}

impl CanonicalRequest {
    fn from_request(req: &PostRequest) -> Self {
        Self::from_parts(&req.currency, &req.lines, req.payout.as_ref())
    }

    fn from_parts(currency: &str, lines: &[LedgerLine], payout: Option<&PayoutIntent>) -> Self {
        let mut sorted = lines.to_vec();
        sorted.sort();
        Self {
            currency: currency.trim().to_ascii_uppercase(),
            lines: sorted,
            payout: payout.map(|p| PayoutIntent {
                destination: p.destination.clone(),
                amount_minor: p.amount_minor,
                currency: p.currency.trim().to_ascii_uppercase(),
            }),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalEntry {
    pub id: u64,
    pub idempotency_key: String,
    pub currency: String,
    pub description: String,
    pub lines: Vec<LedgerLine>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutboxStatus {
    Pending,
    Leased { owner: String, expires_at_ms: u64 },
    Sent,
    DeadLetter,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxEvent {
    pub id: u64,
    pub journal_entry_id: u64,
    pub destination: String,
    pub amount_minor: i64,
    pub currency: String,
    pub status: OutboxStatus,
    pub attempts: u32,
    pub max_attempts: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostReceipt {
    pub journal_entry_id: u64,
    pub outbox_event_id: Option<u64>,
    pub replayed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LedgerError {
    InvalidCurrency(String),
    AccountExists(String),
    AccountNotFound(String),
    EmptyIdempotencyKey,
    TooFewLines,
    NonPositiveAmount(i64),
    CurrencyMismatch {
        account_id: String,
        expected: String,
        got: String,
    },
    Unbalanced {
        debits: i64,
        credits: i64,
    },
    ArithmeticOverflow,
    InsufficientFunds {
        account_id: String,
        balance: i64,
        delta: i64,
    },
    IdempotencyConflict(String),
    OutboxEventNotFound(u64),
    OutboxNotLeasedBy(u64, String),
    InvalidPayout(String),
    Io(String),
    WalCorrupt(String),
}

impl fmt::Display for LedgerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for LedgerError {}

struct AccountState {
    currency: String,
    balance_minor: i64,
    allow_overdraft: bool,
}

struct LedgerStore {
    next_journal_id: u64,
    next_outbox_id: u64,
    journal: Vec<JournalEntry>,
    idempotency: HashMap<String, (CanonicalRequest, u64, Option<u64>)>,
    outbox: Vec<OutboxEvent>,
    wal: Option<Wal>,
}

/// Thread-safe double-entry ledger using lexicographically ordered per-account locks.
pub struct Ledger {
    accounts: Mutex<HashMap<String, Arc<Mutex<AccountState>>>>,
    store: Mutex<LedgerStore>,
}

impl Default for Ledger {
    fn default() -> Self {
        Self::new()
    }
}

impl Ledger {
    pub fn new() -> Self {
        Self {
            accounts: Mutex::new(HashMap::new()),
            store: Mutex::new(LedgerStore {
                next_journal_id: 1,
                next_outbox_id: 1,
                journal: Vec::new(),
                idempotency: HashMap::new(),
                outbox: Vec::new(),
                wal: None,
            }),
        }
    }

    /// Opens or creates a WAL-backed ledger, replaying all valid frames and truncating any torn tail.
    pub fn open(wal_path: impl AsRef<Path>) -> Result<Self, LedgerError> {
        let (wal, records) = Wal::open(wal_path)?;
        let ledger = Self::new();
        for record in records {
            ledger.replay_record(record)?;
        }
        ledger.store.lock().expect("store mutex poisoned").wal = Some(wal);
        Ok(ledger)
    }

    pub fn create_account(
        &self,
        id: impl Into<String>,
        currency: &str,
        allow_overdraft: bool,
    ) -> Result<(), LedgerError> {
        let code = normalize_currency(currency)?;
        let id = id.into();
        let mut map = self.accounts.lock().expect("accounts mutex poisoned");
        if map.contains_key(&id) {
            return Err(LedgerError::AccountExists(id));
        }
        // Lock hierarchy: accounts -> store (contains WAL).
        let mut store = self.store.lock().expect("store mutex poisoned");
        if let Some(ref mut wal) = store.wal {
            wal.append(&WalRecord::CreateAccount {
                id: id.clone(),
                currency: code.clone(),
                allow_overdraft,
            })?;
        }
        map.insert(
            id,
            Arc::new(Mutex::new(AccountState {
                currency: code,
                balance_minor: 0,
                allow_overdraft,
            })),
        );
        Ok(())
    }

    pub fn balance(&self, account_id: &str) -> Result<i64, LedgerError> {
        let handle = {
            let map = self.accounts.lock().expect("accounts mutex poisoned");
            map.get(account_id)
                .cloned()
                .ok_or_else(|| LedgerError::AccountNotFound(account_id.to_string()))?
        };
        let state = handle.lock().expect("account mutex poisoned");
        Ok(state.balance_minor)
    }

    pub fn post(&self, req: PostRequest) -> Result<PostReceipt, LedgerError> {
        if req.idempotency_key.trim().is_empty() {
            return Err(LedgerError::EmptyIdempotencyKey);
        }
        let currency = normalize_currency(&req.currency)?;
        if req.lines.len() < 2 {
            return Err(LedgerError::TooFewLines);
        }
        if let Some(ref payout) = req.payout {
            if payout.destination.trim().is_empty() || payout.amount_minor <= 0 {
                return Err(LedgerError::InvalidPayout(payout.destination.clone()));
            }
            let p_cur = normalize_currency(&payout.currency)?;
            if p_cur != currency {
                return Err(LedgerError::InvalidPayout(format!(
                    "payout currency {p_cur} != {currency}"
                )));
            }
        }

        let mut debits: i64 = 0;
        let mut credits: i64 = 0;
        let mut deltas: HashMap<String, i64> = HashMap::new();
        for line in &req.lines {
            if line.amount_minor <= 0 {
                return Err(LedgerError::NonPositiveAmount(line.amount_minor));
            }
            match line.direction {
                Direction::Debit => {
                    debits = debits
                        .checked_add(line.amount_minor)
                        .ok_or(LedgerError::ArithmeticOverflow)?;
                    // Asset/expense convention: debit adds, credit subtracts.
                    let entry = deltas.entry(line.account_id.clone()).or_insert(0);
                    *entry = entry
                        .checked_add(line.amount_minor)
                        .ok_or(LedgerError::ArithmeticOverflow)?;
                }
                Direction::Credit => {
                    credits = credits
                        .checked_add(line.amount_minor)
                        .ok_or(LedgerError::ArithmeticOverflow)?;
                    let entry = deltas.entry(line.account_id.clone()).or_insert(0);
                    *entry = entry
                        .checked_sub(line.amount_minor)
                        .ok_or(LedgerError::ArithmeticOverflow)?;
                }
            }
        }
        if debits != credits {
            return Err(LedgerError::Unbalanced { debits, credits });
        }
        if let Some(ref payout) = req.payout
            && payout.amount_minor > debits
        {
            return Err(LedgerError::InvalidPayout(format!(
                "payout amount {} exceeds transaction total {debits}",
                payout.amount_minor
            )));
        }

        let canonical = CanonicalRequest::from_request(&req);

        // Fast-path idempotency check before taking account locks.
        if let Some(receipt) = self.check_idempotency(&req.idempotency_key, &canonical)? {
            return Ok(receipt);
        }

        // Lexicographically sort unique participating account IDs to prevent AB-BA deadlocks.
        let mut ordered_ids: Vec<String> = deltas.keys().cloned().collect();
        ordered_ids.sort();

        let handles: Vec<(String, Arc<Mutex<AccountState>>)> = {
            let map = self.accounts.lock().expect("accounts mutex poisoned");
            ordered_ids
                .iter()
                .map(|id| {
                    map.get(id)
                        .cloned()
                        .map(|h| (id.clone(), h))
                        .ok_or_else(|| LedgerError::AccountNotFound(id.clone()))
                })
                .collect::<Result<Vec<_>, _>>()?
        };

        // Lock accounts strictly in sorted order; guards stay alive until commit finishes.
        let mut guards: Vec<(String, MutexGuard<'_, AccountState>)> = Vec::with_capacity(handles.len());
        for (id, handle) in &handles {
            guards.push((id.clone(), handle.lock().expect("account mutex poisoned")));
        }

        // Validate currency, overflow, and overdraft rules BEFORE mutating any state.
        let mut pending_balances: Vec<i64> = Vec::with_capacity(guards.len());
        for (id, state) in &guards {
            if state.currency != currency {
                return Err(LedgerError::CurrencyMismatch {
                    account_id: id.clone(),
                    expected: state.currency.clone(),
                    got: currency,
                });
            }
            let delta = deltas[id];
            let next_balance = state
                .balance_minor
                .checked_add(delta)
                .ok_or(LedgerError::ArithmeticOverflow)?;
            if !state.allow_overdraft && next_balance < 0 {
                return Err(LedgerError::InsufficientFunds {
                    account_id: id.clone(),
                    balance: state.balance_minor,
                    delta,
                });
            }
            pending_balances.push(next_balance);
        }

        // Re-check idempotency and commit journal + outbox atomically under store lock.
        let mut store = self.store.lock().expect("store mutex poisoned");
        if let Some((prev, jid, oid)) = store.idempotency.get(&req.idempotency_key) {
            if prev == &canonical {
                return Ok(PostReceipt {
                    journal_entry_id: *jid,
                    outbox_event_id: *oid,
                    replayed: true,
                });
            }
            return Err(LedgerError::IdempotencyConflict(req.idempotency_key));
        }

        let journal_entry_id = store.next_journal_id;
        let entry = JournalEntry {
            id: journal_entry_id,
            idempotency_key: req.idempotency_key.clone(),
            currency: currency.clone(),
            description: req.description,
            lines: req.lines,
        };
        let outbox_record = req.payout.map(|payout| {
            let oid = store.next_outbox_id;
            (
                oid,
                PayoutIntent {
                    destination: payout.destination,
                    amount_minor: payout.amount_minor,
                    currency: currency.clone(),
                },
            )
        });

        // Persist and fsync WAL frame BEFORE mutating balances or in-memory store.
        if let Some(ref mut wal) = store.wal {
            wal.append(&WalRecord::PostEntry {
                entry: entry.clone(),
                outbox: outbox_record.clone(),
            })?;
        }

        for ((_, state), next_balance) in guards.iter_mut().zip(pending_balances) {
            state.balance_minor = next_balance;
        }

        store.next_journal_id += 1;
        store.journal.push(entry);

        let outbox_event_id = outbox_record.map(|(oid, payout)| {
            store.next_outbox_id += 1;
            store.outbox.push(OutboxEvent {
                id: oid,
                journal_entry_id,
                destination: payout.destination,
                amount_minor: payout.amount_minor,
                currency: payout.currency,
                status: OutboxStatus::Pending,
                attempts: 0,
                max_attempts: 5,
            });
            oid
        });

        store
            .idempotency
            .insert(req.idempotency_key, (canonical, journal_entry_id, outbox_event_id));

        Ok(PostReceipt {
            journal_entry_id,
            outbox_event_id,
            replayed: false,
        })
    }

    /// Leases up to `limit` pending or expired outbox events (analog of FOR UPDATE SKIP LOCKED).
    pub fn lease_outbox(
        &self,
        worker: &str,
        now_ms: u64,
        lease_ms: u64,
        limit: usize,
    ) -> Vec<OutboxEvent> {
        self.try_lease_outbox(worker, now_ms, lease_ms, limit)
            .expect("WAL append failed while leasing outbox")
    }

    /// Fallible variant of `lease_outbox` that propagates WAL persistence errors.
    pub fn try_lease_outbox(
        &self,
        worker: &str,
        now_ms: u64,
        lease_ms: u64,
        limit: usize,
    ) -> Result<Vec<OutboxEvent>, LedgerError> {
        let mut store = self.store.lock().expect("store mutex poisoned");
        let mut claim_indices = Vec::new();
        let mut event_ids = Vec::new();
        for (idx, ev) in store.outbox.iter().enumerate() {
            if claim_indices.len() >= limit {
                break;
            }
            let claimable = match &ev.status {
                OutboxStatus::Pending => true,
                OutboxStatus::Leased { expires_at_ms, .. } => *expires_at_ms <= now_ms,
                OutboxStatus::Sent | OutboxStatus::DeadLetter => false,
            };
            if claimable {
                claim_indices.push(idx);
                event_ids.push(ev.id);
            }
        }
        if claim_indices.is_empty() {
            return Ok(Vec::new());
        }

        let expires_at_ms = now_ms.saturating_add(lease_ms);
        if let Some(ref mut wal) = store.wal {
            wal.append(&WalRecord::OutboxLease {
                event_ids,
                owner: worker.to_string(),
                expires_at_ms,
            })?;
        }

        let mut leased = Vec::with_capacity(claim_indices.len());
        for idx in claim_indices {
            let ev = &mut store.outbox[idx];
            ev.attempts += 1;
            ev.status = OutboxStatus::Leased {
                owner: worker.to_string(),
                expires_at_ms,
            };
            leased.push(ev.clone());
        }
        Ok(leased)
    }

    pub fn ack_outbox(&self, event_id: u64, worker: &str) -> Result<(), LedgerError> {
        let mut store = self.store.lock().expect("store mutex poisoned");
        let idx = store
            .outbox
            .iter()
            .position(|e| e.id == event_id)
            .ok_or(LedgerError::OutboxEventNotFound(event_id))?;
        match &store.outbox[idx].status {
            OutboxStatus::Leased { owner, .. } if owner == worker => {}
            _ => return Err(LedgerError::OutboxNotLeasedBy(event_id, worker.to_string())),
        }
        if let Some(ref mut wal) = store.wal {
            wal.append(&WalRecord::OutboxAck { event_id })?;
        }
        store.outbox[idx].status = OutboxStatus::Sent;
        Ok(())
    }

    pub fn fail_outbox(&self, event_id: u64, worker: &str) -> Result<OutboxStatus, LedgerError> {
        let mut store = self.store.lock().expect("store mutex poisoned");
        let idx = store
            .outbox
            .iter()
            .position(|e| e.id == event_id)
            .ok_or(LedgerError::OutboxEventNotFound(event_id))?;
        match &store.outbox[idx].status {
            OutboxStatus::Leased { owner, .. } if owner == worker => {}
            _ => return Err(LedgerError::OutboxNotLeasedBy(event_id, worker.to_string())),
        }
        let dead_letter = store.outbox[idx].attempts >= store.outbox[idx].max_attempts;
        if let Some(ref mut wal) = store.wal {
            wal.append(&WalRecord::OutboxFail {
                event_id,
                dead_letter,
            })?;
        }
        store.outbox[idx].status = if dead_letter {
            OutboxStatus::DeadLetter
        } else {
            OutboxStatus::Pending
        };
        Ok(store.outbox[idx].status.clone())
    }

    pub fn entry_count(&self) -> usize {
        self.store
            .lock()
            .expect("store mutex poisoned")
            .journal
            .len()
    }

    pub fn journal_snapshot(&self) -> Vec<JournalEntry> {
        self.store
            .lock()
            .expect("store mutex poisoned")
            .journal
            .clone()
    }

    fn replay_record(&self, record: WalRecord) -> Result<(), LedgerError> {
        match record {
            WalRecord::CreateAccount {
                id,
                currency,
                allow_overdraft,
            } => self.create_account(id, &currency, allow_overdraft),
            WalRecord::PostEntry { entry, outbox } => {
                let mut deltas: HashMap<String, i64> = HashMap::new();
                let mut debits: i64 = 0;
                let mut credits: i64 = 0;
                for line in &entry.lines {
                    if line.amount_minor <= 0 {
                        return Err(LedgerError::NonPositiveAmount(line.amount_minor));
                    }
                    match line.direction {
                        Direction::Debit => {
                            debits = debits
                                .checked_add(line.amount_minor)
                                .ok_or(LedgerError::ArithmeticOverflow)?;
                            let d = deltas.entry(line.account_id.clone()).or_insert(0);
                            *d = d
                                .checked_add(line.amount_minor)
                                .ok_or(LedgerError::ArithmeticOverflow)?;
                        }
                        Direction::Credit => {
                            credits = credits
                                .checked_add(line.amount_minor)
                                .ok_or(LedgerError::ArithmeticOverflow)?;
                            let d = deltas.entry(line.account_id.clone()).or_insert(0);
                            *d = d
                                .checked_sub(line.amount_minor)
                                .ok_or(LedgerError::ArithmeticOverflow)?;
                        }
                    }
                }
                if debits != credits {
                    return Err(LedgerError::Unbalanced { debits, credits });
                }

                let mut ordered_ids: Vec<String> = deltas.keys().cloned().collect();
                ordered_ids.sort();
                let accounts = self.accounts.lock().expect("accounts mutex poisoned");
                for id in &ordered_ids {
                    let handle = accounts
                        .get(id)
                        .ok_or_else(|| LedgerError::AccountNotFound(id.clone()))?;
                    let mut state = handle.lock().expect("account mutex poisoned");
                    if state.currency != entry.currency {
                        return Err(LedgerError::CurrencyMismatch {
                            account_id: id.clone(),
                            expected: state.currency.clone(),
                            got: entry.currency.clone(),
                        });
                    }
                    state.balance_minor = state
                        .balance_minor
                        .checked_add(deltas[id])
                        .ok_or(LedgerError::ArithmeticOverflow)?;
                }
                drop(accounts);

                let canonical = CanonicalRequest::from_parts(
                    &entry.currency,
                    &entry.lines,
                    outbox.as_ref().map(|(_, p)| p),
                );
                let mut store = self.store.lock().expect("store mutex poisoned");
                store.next_journal_id = store.next_journal_id.max(entry.id.saturating_add(1));
                let outbox_id = outbox.map(|(oid, payout)| {
                    store.next_outbox_id = store.next_outbox_id.max(oid.saturating_add(1));
                    store.outbox.push(OutboxEvent {
                        id: oid,
                        journal_entry_id: entry.id,
                        destination: payout.destination,
                        amount_minor: payout.amount_minor,
                        currency: payout.currency,
                        status: OutboxStatus::Pending,
                        attempts: 0,
                        max_attempts: 5,
                    });
                    oid
                });
                store.idempotency.insert(
                    entry.idempotency_key.clone(),
                    (canonical, entry.id, outbox_id),
                );
                store.journal.push(entry);
                Ok(())
            }
            WalRecord::OutboxLease {
                event_ids,
                owner,
                expires_at_ms,
            } => {
                let mut store = self.store.lock().expect("store mutex poisoned");
                for eid in event_ids {
                    let ev = store
                        .outbox
                        .iter_mut()
                        .find(|e| e.id == eid)
                        .ok_or(LedgerError::OutboxEventNotFound(eid))?;
                    ev.attempts += 1;
                    ev.status = OutboxStatus::Leased {
                        owner: owner.clone(),
                        expires_at_ms,
                    };
                }
                Ok(())
            }
            WalRecord::OutboxAck { event_id } => {
                let mut store = self.store.lock().expect("store mutex poisoned");
                let ev = store
                    .outbox
                    .iter_mut()
                    .find(|e| e.id == event_id)
                    .ok_or(LedgerError::OutboxEventNotFound(event_id))?;
                ev.status = OutboxStatus::Sent;
                Ok(())
            }
            WalRecord::OutboxFail {
                event_id,
                dead_letter,
            } => {
                let mut store = self.store.lock().expect("store mutex poisoned");
                let ev = store
                    .outbox
                    .iter_mut()
                    .find(|e| e.id == event_id)
                    .ok_or(LedgerError::OutboxEventNotFound(event_id))?;
                ev.status = if dead_letter {
                    OutboxStatus::DeadLetter
                } else {
                    OutboxStatus::Pending
                };
                Ok(())
            }
        }
    }

    pub fn total_balance(&self, currency: &str) -> Result<i64, LedgerError> {
        let code = normalize_currency(currency)?;
        let mut handles: Vec<(String, Arc<Mutex<AccountState>>)> = {
            let map = self.accounts.lock().expect("accounts mutex poisoned");
            map.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
        };
        handles.sort_by(|a, b| a.0.cmp(&b.0));

        let mut total: i64 = 0;
        for (_, h) in handles {
            let state = h.lock().expect("account mutex poisoned");
            if state.currency == code {
                total = total
                    .checked_add(state.balance_minor)
                    .ok_or(LedgerError::ArithmeticOverflow)?;
            }
        }
        Ok(total)
    }

    fn check_idempotency(
        &self,
        key: &str,
        canonical: &CanonicalRequest,
    ) -> Result<Option<PostReceipt>, LedgerError> {
        let store = self.store.lock().expect("store mutex poisoned");
        match store.idempotency.get(key) {
            Some((prev, jid, oid)) if prev == canonical => Ok(Some(PostReceipt {
                journal_entry_id: *jid,
                outbox_event_id: *oid,
                replayed: true,
            })),
            Some(_) => Err(LedgerError::IdempotencyConflict(key.to_string())),
            None => Ok(None),
        }
    }
}

fn normalize_currency(raw: &str) -> Result<String, LedgerError> {
    let code = raw.trim().to_ascii_uppercase();
    if code.len() != 3 || !code.bytes().all(|b| b.is_ascii_uppercase()) {
        return Err(LedgerError::InvalidCurrency(raw.to_string()));
    }
    Ok(code)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    fn seeded_ledger() -> Ledger {
        let l = Ledger::new();
        l.create_account("clearing", "GBP", true).unwrap();
        l.create_account("alice", "GBP", false).unwrap();
        l.create_account("bob", "GBP", false).unwrap();
        l.create_account("fees", "GBP", true).unwrap();
        l.post(PostRequest {
            idempotency_key: "seed-alice".into(),
            currency: "GBP".into(),
            description: "Opening deposit".into(),
            lines: vec![
                LedgerLine::debit("alice", 100_000),
                LedgerLine::credit("clearing", 100_000),
            ],
            payout: None,
        })
        .unwrap();
        l.post(PostRequest {
            idempotency_key: "seed-bob".into(),
            currency: "GBP".into(),
            description: "Opening deposit".into(),
            lines: vec![
                LedgerLine::debit("bob", 100_000),
                LedgerLine::credit("clearing", 100_000),
            ],
            payout: None,
        })
        .unwrap();
        l
    }

    #[test]
    fn rejects_unbalanced_and_non_positive_entries() {
        let l = seeded_ledger();
        let err = l
            .post(PostRequest {
                idempotency_key: "bad-balance".into(),
                currency: "GBP".into(),
                description: "unbalanced".into(),
                lines: vec![
                    LedgerLine::debit("alice", 500),
                    LedgerLine::credit("bob", 499),
                ],
                payout: None,
            })
            .unwrap_err();
        assert_eq!(
            err,
            LedgerError::Unbalanced {
                debits: 500,
                credits: 499
            }
        );

        let err = l
            .post(PostRequest {
                idempotency_key: "bad-amt".into(),
                currency: "GBP".into(),
                description: "zero".into(),
                lines: vec![LedgerLine::debit("alice", 0), LedgerLine::credit("bob", 0)],
                payout: None,
            })
            .unwrap_err();
        assert_eq!(err, LedgerError::NonPositiveAmount(0));
        assert_eq!(l.total_balance("GBP").unwrap(), 0);
    }

    #[test]
    fn rejects_payout_exceeding_transaction_amount() {
        let l = seeded_ledger();
        let err = l
            .post(PostRequest {
                idempotency_key: "bad-payout".into(),
                currency: "GBP".into(),
                description: "oversized payout".into(),
                lines: vec![LedgerLine::debit("bob", 1), LedgerLine::credit("alice", 1)],
                payout: Some(PayoutIntent {
                    destination: "acct_dest".into(),
                    amount_minor: 100,
                    currency: "GBP".into(),
                }),
            })
            .unwrap_err();
        assert!(matches!(err, LedgerError::InvalidPayout(_)));
        assert_eq!(l.balance("alice").unwrap(), 100_000);
        assert_eq!(l.balance("bob").unwrap(), 100_000);
        assert!(l.lease_outbox("w1", 0, 50, 10).is_empty());
    }

    #[test]
    fn enforces_idempotency_replay_and_conflict() {
        let l = seeded_ledger();
        let req = PostRequest {
            idempotency_key: "tx-1".into(),
            currency: "GBP".into(),
            description: "Transfer".into(),
            lines: vec![
                LedgerLine::debit("bob", 2_500),
                LedgerLine::credit("alice", 2_500),
            ],
            payout: Some(PayoutIntent {
                destination: "acct_stripe_bob".into(),
                amount_minor: 2_500,
                currency: "GBP".into(),
            }),
        };
        let first = l.post(req.clone()).unwrap();
        let second = l.post(req.clone()).unwrap();
        assert!(!first.replayed);
        assert!(second.replayed);
        assert_eq!(first.journal_entry_id, second.journal_entry_id);
        assert_eq!(first.outbox_event_id, second.outbox_event_id);
        assert_eq!(l.balance("alice").unwrap(), 97_500);
        assert_eq!(l.balance("bob").unwrap(), 102_500);

        let mut tampered = req;
        tampered.lines = vec![
            LedgerLine::debit("bob", 3_000),
            LedgerLine::credit("alice", 3_000),
        ];
        assert_eq!(
            l.post(tampered).unwrap_err(),
            LedgerError::IdempotencyConflict("tx-1".into())
        );
    }

    #[test]
    fn outbox_lease_skip_expiry_and_dead_letter() {
        let l = seeded_ledger();
        let r = l
            .post(PostRequest {
                idempotency_key: "tx-outbox".into(),
                currency: "GBP".into(),
                description: "Payout".into(),
                lines: vec![
                    LedgerLine::debit("clearing", 1_000),
                    LedgerLine::credit("alice", 1_000),
                ],
                payout: Some(PayoutIntent {
                    destination: "acct_dest".into(),
                    amount_minor: 1_000,
                    currency: "GBP".into(),
                }),
            })
            .unwrap();
        let oid = r.outbox_event_id.unwrap();

        let w1 = l.lease_outbox("w1", 100, 50, 10);
        assert_eq!(w1.len(), 1);
        assert!(l.lease_outbox("w2", 120, 50, 10).is_empty());

        // Lease expires at 150 -> w2 reclaims.
        let w2 = l.lease_outbox("w2", 150, 50, 10);
        assert_eq!(w2.len(), 1);
        assert_eq!(w2[0].attempts, 2);
        assert!(l.ack_outbox(oid, "w1").is_err());

        // Exhaust remaining attempts -> DeadLetter.
        assert_eq!(l.fail_outbox(oid, "w2").unwrap(), OutboxStatus::Pending);
        for _ in 0..2 {
            l.lease_outbox("w2", 200, 50, 10);
            assert_eq!(l.fail_outbox(oid, "w2").unwrap(), OutboxStatus::Pending);
        }
        l.lease_outbox("w2", 300, 50, 10);
        assert_eq!(l.fail_outbox(oid, "w2").unwrap(), OutboxStatus::DeadLetter);
        assert!(l.lease_outbox("w3", 999, 50, 10).is_empty());
    }

    #[test]
    fn concurrent_opposite_transfers_do_not_deadlock_and_conserve_value() {
        let l = Arc::new(seeded_ledger());
        let mut handles = Vec::new();
        for t in 0..8 {
            let ledger = Arc::clone(&l);
            handles.push(thread::spawn(move || {
                for i in 0..100 {
                    let (src, dst) = if (t + i) % 2 == 0 {
                        ("alice", "bob")
                    } else {
                        ("bob", "alice")
                    };
                    ledger
                        .post(PostRequest {
                            idempotency_key: format!("t{t}-i{i}"),
                            currency: "GBP".into(),
                            description: "concurrent".into(),
                            lines: vec![LedgerLine::debit(dst, 10), LedgerLine::credit(src, 10)],
                            payout: None,
                        })
                        .unwrap();
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(l.total_balance("GBP").unwrap(), 0);
        assert_eq!(
            l.balance("alice").unwrap() + l.balance("bob").unwrap(),
            200_000
        );
    }

    #[test]
    fn deterministic_property_replay_matches_live_balances() {
        let l = seeded_ledger();
        let accts = ["alice", "bob", "clearing", "fees"];
        let mut seed: u64 = 0x5EED_CAFE_1234_5678;
        let mut next = || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            seed
        };

        for step in 0..400 {
            let src = accts[(next() as usize) % accts.len()];
            let mut dst = accts[(next() as usize) % accts.len()];
            if dst == src {
                dst = accts[((next() as usize) % (accts.len() - 1) + 1) % accts.len()];
            }
            let amount = ((next() % 500) + 1) as i64;
            let _ = l.post(PostRequest {
                idempotency_key: format!("prop-{step}"),
                currency: "GBP".into(),
                description: "prop".into(),
                lines: vec![
                    LedgerLine::debit(dst, amount),
                    LedgerLine::credit(src, amount),
                ],
                payout: None,
            });
            assert_eq!(l.total_balance("GBP").unwrap(), 0);
        }

        // Replay immutable journal from scratch and verify exact equality.
        let mut replayed: HashMap<String, i64> = accts.iter().map(|a| (a.to_string(), 0)).collect();
        for entry in l.journal_snapshot() {
            let (mut d, mut c) = (0i64, 0i64);
            for line in entry.lines {
                match line.direction {
                    Direction::Debit => {
                        d += line.amount_minor;
                        *replayed.get_mut(&line.account_id).unwrap() += line.amount_minor;
                    }
                    Direction::Credit => {
                        c += line.amount_minor;
                        *replayed.get_mut(&line.account_id).unwrap() -= line.amount_minor;
                    }
                }
            }
            assert_eq!(d, c);
        }
        for acct in accts {
            assert_eq!(l.balance(acct).unwrap(), replayed[acct]);
        }
    }
}
