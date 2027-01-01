use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

use meridian_ledger::http::HttpServer;
use meridian_ledger::{Ledger, LedgerError, LedgerLine, OutboxStatus, PayoutIntent, PostRequest};

struct TempWal {
    path: PathBuf,
}

impl TempWal {
    fn new(name: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(1);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let seq = SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "meridian_ledger_{name}_{}_{}_{seq}.wal",
            std::process::id(),
            nanos
        ));
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempWal {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

fn http_call(
    addr: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).expect("connect to test HTTP server");
    let mut req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    for (k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    req.push_str(body);
    stream.write_all(req.as_bytes()).expect("write HTTP request");

    let mut raw = String::new();
    stream
        .read_to_string(&mut raw)
        .expect("read HTTP response");
    let (head, resp_body) = raw
        .split_once("\r\n\r\n")
        .expect("valid HTTP response framing");
    let status: u16 = head
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    (status, resp_body.to_string())
}

fn extract_i64_field(json: &str, key: &str) -> i64 {
    let needle = format!("\"{key}\":");
    let start = json.find(&needle).expect("json field present") + needle.len();
    let tail = &json[start..];
    let end = tail
        .find(|c: char| !c.is_ascii_digit() && c != '-')
        .unwrap_or(tail.len());
    tail[..end].parse::<i64>().expect("valid i64 field")
}

#[test]
fn wal_crash_recovery_truncates_torn_tail_and_restores_full_state() {
    let tmp = TempWal::new("crash_recovery");

    let payout_req = PostRequest {
        idempotency_key: "tx-payout-1".into(),
        currency: "GBP".into(),
        description: "merchant payout".into(),
        lines: vec![
            LedgerLine::debit("bob", 2_500),
            LedgerLine::credit("alice", 2_500),
        ],
        payout: Some(PayoutIntent {
            destination: "acct_bob_bank".into(),
            amount_minor: 2_500,
            currency: "GBP".into(),
        }),
    };

    let (first_jid, first_oid, valid_len) = {
        let l = Ledger::open(tmp.path()).unwrap();
        l.create_account("clearing", "GBP", true).unwrap();
        l.create_account("alice", "GBP", false).unwrap();
        l.create_account("bob", "GBP", false).unwrap();

        l.post(PostRequest {
            idempotency_key: "seed-alice".into(),
            currency: "GBP".into(),
            description: "deposit".into(),
            lines: vec![
                LedgerLine::debit("alice", 10_000),
                LedgerLine::credit("clearing", 10_000),
            ],
            payout: None,
        })
        .unwrap();

        let r1 = l.post(payout_req.clone()).unwrap();
        let r2 = l
            .post(PostRequest {
                idempotency_key: "tx-payout-2".into(),
                currency: "GBP".into(),
                description: "second payout".into(),
                lines: vec![
                    LedgerLine::debit("bob", 1_000),
                    LedgerLine::credit("alice", 1_000),
                ],
                payout: Some(PayoutIntent {
                    destination: "acct_bob_bank".into(),
                    amount_minor: 1_000,
                    currency: "GBP".into(),
                }),
            })
            .unwrap();

        // Lease and ack the first outbox event; lease and fail the second (returns to Pending).
        let leased = l.lease_outbox("relay-a", 1_000, 500, 1);
        assert_eq!(leased.len(), 1);
        assert_eq!(leased[0].id, r1.outbox_event_id.unwrap());
        l.ack_outbox(leased[0].id, "relay-a").unwrap();

        let leased2 = l.lease_outbox("relay-a", 1_100, 500, 1);
        assert_eq!(leased2.len(), 1);
        assert_eq!(leased2[0].id, r2.outbox_event_id.unwrap());
        assert_eq!(
            l.fail_outbox(leased2[0].id, "relay-a").unwrap(),
            OutboxStatus::Pending
        );

        let len = fs::metadata(tmp.path()).unwrap().len();
        (r1.journal_entry_id, r1.outbox_event_id, len)
    };

    // Simulate power loss mid-write by appending torn garbage tail bytes to the WAL.
    {
        let mut f = OpenOptions::new().append(true).open(tmp.path()).unwrap();
        f.write_all(b"MLG1\x99\x00\x00\x00torn_partial_payload_bytes")
            .unwrap();
        f.sync_data().unwrap();
    }
    assert!(fs::metadata(tmp.path()).unwrap().len() > valid_len);

    // Reopen and verify truncation + full state recovery.
    let recovered = Ledger::open(tmp.path()).unwrap();
    assert_eq!(fs::metadata(tmp.path()).unwrap().len(), valid_len);
    assert_eq!(recovered.balance("clearing").unwrap(), -10_000);
    assert_eq!(recovered.balance("alice").unwrap(), 6_500);
    assert_eq!(recovered.balance("bob").unwrap(), 3_500);
    assert_eq!(recovered.total_balance("GBP").unwrap(), 0);
    assert_eq!(recovered.entry_count(), 3);

    // Idempotency cache survived crash: identical retry replays, tampered payload conflicts.
    let replay = recovered.post(payout_req.clone()).unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.journal_entry_id, first_jid);
    assert_eq!(replay.outbox_event_id, first_oid);

    let mut tampered = payout_req;
    tampered.lines = vec![
        LedgerLine::debit("bob", 2_501),
        LedgerLine::credit("alice", 2_501),
    ];
    assert_eq!(
        recovered.post(tampered).unwrap_err(),
        LedgerError::IdempotencyConflict("tx-payout-1".into())
    );

    // Outbox state survived crash: event 1 is Sent (not leased), event 2 is Pending with attempts=1.
    let leased_after = recovered.lease_outbox("relay-b", 2_000, 500, 10);
    assert_eq!(leased_after.len(), 1);
    assert_eq!(leased_after[0].id, 2);
    assert_eq!(leased_after[0].attempts, 2);
    recovered.ack_outbox(2, "relay-b").unwrap();

    // New writes after tail truncation persist cleanly across a second restart.
    recovered
        .post(PostRequest {
            idempotency_key: "post-recovery-tx".into(),
            currency: "GBP".into(),
            description: "after crash".into(),
            lines: vec![
                LedgerLine::debit("alice", 500),
                LedgerLine::credit("bob", 500),
            ],
            payout: None,
        })
        .unwrap();
    drop(recovered);

    let reopened = Ledger::open(tmp.path()).unwrap();
    assert_eq!(reopened.balance("alice").unwrap(), 7_000);
    assert_eq!(reopened.balance("bob").unwrap(), 3_000);
    assert_eq!(reopened.total_balance("GBP").unwrap(), 0);
    assert!(reopened.lease_outbox("relay-c", 9_999, 500, 10).is_empty());
}

#[test]
fn http_api_concurrent_transfers_idempotency_and_outbox() {
    let tmp = TempWal::new("http_e2e");
    let ledger = Arc::new(Ledger::open(tmp.path()).unwrap());
    let mut server = HttpServer::bind("127.0.0.1:0", Arc::clone(&ledger)).unwrap();
    let addr = server.addr();

    let (status, body) = http_call(addr, "GET", "/v1/health", &[], "");
    assert_eq!(status, 200);
    assert_eq!(body, "{\"status\":\"ok\",\"entries\":0}");

    // Account creation + duplicate conflict + 404 balance check.
    let (s, _) = http_call(
        addr,
        "POST",
        "/v1/accounts",
        &[],
        r#"{"id":"clearing","currency":"GBP","allow_overdraft":true}"#,
    );
    assert_eq!(s, 201);
    let (s, _) = http_call(
        addr,
        "POST",
        "/v1/accounts",
        &[],
        r#"{"id":"alice","currency":"GBP","allow_overdraft":false}"#,
    );
    assert_eq!(s, 201);
    let (s, _) = http_call(
        addr,
        "POST",
        "/v1/accounts",
        &[],
        r#"{"id":"bob","currency":"GBP","allow_overdraft":false}"#,
    );
    assert_eq!(s, 201);
    let (s, _) = http_call(
        addr,
        "POST",
        "/v1/accounts",
        &[],
        r#"{"id":"alice","currency":"GBP","allow_overdraft":false}"#,
    );
    assert_eq!(s, 409);

    let (s, _) = http_call(addr, "GET", "/v1/accounts/ghost/balance", &[], "");
    assert_eq!(s, 404);

    // Fund alice and bob from clearing.
    for (acct, key) in [("alice", "seed-a"), ("bob", "seed-b")] {
        let (s, b) = http_call(
            addr,
            "POST",
            "/v1/transfers",
            &[("Idempotency-Key", key)],
            &format!(
                r#"{{"from":"clearing","to":"{acct}","amount_minor":50000,"currency":"GBP"}}"#
            ),
        );
        assert_eq!(s, 201, "body={b}");
    }

    // Validation & failure status codes.
    let (s, _) = http_call(
        addr,
        "POST",
        "/v1/transfers",
        &[],
        r#"{"from":"alice","to":"bob","amount_minor":100,"currency":"GBP"}"#,
    );
    assert_eq!(s, 400);

    let (s, _) = http_call(
        addr,
        "POST",
        "/v1/transfers",
        &[("Idempotency-Key", "bad-amt")],
        r#"{"from":"alice","to":"bob","amount_minor":0,"currency":"GBP"}"#,
    );
    assert_eq!(s, 422);

    let (s, _) = http_call(
        addr,
        "POST",
        "/v1/transfers",
        &[("Idempotency-Key", "overdraft-attempt")],
        r#"{"from":"alice","to":"bob","amount_minor":999999,"currency":"GBP"}"#,
    );
    assert_eq!(s, 422);

    // Idempotent retry + conflict check with payout outbox event.
    let payout_body = r#"{"from":"alice","to":"bob","amount_minor":1500,"currency":"GBP","payout_destination":"acct_bob_payout"}"#;
    let (s1, b1) = http_call(
        addr,
        "POST",
        "/v1/transfers",
        &[("Idempotency-Key", "idem-payout")],
        payout_body,
    );
    assert_eq!(s1, 201);
    assert!(b1.contains("\"replayed\":false"));

    let (s2, b2) = http_call(
        addr,
        "POST",
        "/v1/transfers",
        &[("Idempotency-Key", "idem-payout")],
        payout_body,
    );
    assert_eq!(s2, 200);
    assert!(b2.contains("\"replayed\":true"));
    assert_eq!(
        extract_i64_field(&b1, "journal_entry_id"),
        extract_i64_field(&b2, "journal_entry_id")
    );
    let outbox_id = extract_i64_field(&b1, "outbox_event_id");
    assert_eq!(outbox_id, extract_i64_field(&b2, "outbox_event_id"));

    let (s3, _) = http_call(
        addr,
        "POST",
        "/v1/transfers",
        &[("Idempotency-Key", "idem-payout")],
        r#"{"from":"alice","to":"bob","amount_minor":1501,"currency":"GBP","payout_destination":"acct_bob_payout"}"#,
    );
    assert_eq!(s3, 409);

    // Concurrent clients: 6 threads posting transfers + intentional duplicate Idempotency-Key races.
    let mut workers = Vec::new();
    for t in 0..6 {
        workers.push(thread::spawn(move || {
            for i in 0..10 {
                // Even steps share a key across threads to stress concurrent idempotent retries.
                let (key, from, to, amt) = if i % 2 == 0 {
                    (format!("shared-race-{i}"), "alice", "bob", 50)
                } else if t % 2 == 0 {
                    (format!("unique-{t}-{i}"), "alice", "bob", 25)
                } else {
                    (format!("unique-{t}-{i}"), "bob", "alice", 25)
                };
                let body = format!(
                    r#"{{"from":"{from}","to":"{to}","amount_minor":{amt},"currency":"GBP"}}"#
                );
                let (status, resp) =
                    http_call(addr, "POST", "/v1/transfers", &[("Idempotency-Key", &key)], &body);
                assert!(
                    status == 201 || status == 200,
                    "unexpected status {status}: {resp}"
                );
            }
        }));
    }
    for w in workers {
        w.join().unwrap();
    }

    // Outbox lease & ack over HTTP.
    let (s, leased_body) = http_call(
        addr,
        "POST",
        "/v1/outbox/lease",
        &[],
        r#"{"worker":"http-relay-1","lease_ms":60000,"limit":10}"#,
    );
    assert_eq!(s, 200);
    assert!(leased_body.contains("acct_bob_payout"));

    // Second worker sees no claimable events while leased.
    let (s, empty_body) = http_call(
        addr,
        "POST",
        "/v1/outbox/lease",
        &[],
        r#"{"worker":"http-relay-2","lease_ms":60000,"limit":10}"#,
    );
    assert_eq!(s, 200);
    assert_eq!(empty_body, r#"{"events":[]}"#);

    // Wrong worker ack -> 409 Conflict; owning worker ack -> 200 OK.
    let ack_path = format!("/v1/outbox/{outbox_id}/ack");
    let (s, _) = http_call(addr, "POST", &ack_path, &[], r#"{"worker":"http-relay-2"}"#);
    assert_eq!(s, 409);

    let (s, ack_body) = http_call(addr, "POST", &ack_path, &[], r#"{"worker":"http-relay-1"}"#);
    assert_eq!(s, 200);
    assert!(ack_body.contains("\"status\":\"sent\""));

    // Zero-sum balance proof via HTTP API.
    let mut sum = 0i64;
    let mut balances = Vec::new();
    for acct in ["clearing", "alice", "bob"] {
        let (s, b) = http_call(addr, "GET", &format!("/v1/accounts/{acct}/balance"), &[], "");
        assert_eq!(s, 200);
        let bal = extract_i64_field(&b, "balance_minor");
        sum += bal;
        balances.push((acct, bal));
    }
    assert_eq!(sum, 0, "global balance sum must equal zero: {balances:?}");

    // 2 seeds + 1 payout + 5 shared race keys + (6 threads * 5 unique keys) = 38 entries.
    let (s, health) = http_call(addr, "GET", "/v1/health", &[], "");
    assert_eq!(s, 200);
    assert_eq!(extract_i64_field(&health, "entries"), 38);

    // Shut down server + ledger and confirm WAL recovery matches exact HTTP balances.
    server.shutdown();
    drop(ledger);

    let reopened = Ledger::open(tmp.path()).unwrap();
    for (acct, expected) in balances {
        assert_eq!(reopened.balance(acct).unwrap(), expected);
    }
    assert_eq!(reopened.total_balance("GBP").unwrap(), 0);
}
