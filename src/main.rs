use meridian_ledger::{Ledger, LedgerLine, PostRequest, PayoutIntent};
use std::sync::Arc;
use std::thread;

fn main() {
    let ledger = Arc::new(Ledger::new());
    ledger.create_account("clearing", "GBP", true).unwrap();
    ledger.create_account("merchant", "GBP", false).unwrap();
    ledger.create_account("customer", "GBP", false).unwrap();

    ledger
        .post(PostRequest {
            idempotency_key: "fund-customer".into(),
            currency: "GBP".into(),
            description: "Opening funding".into(),
            lines: vec![
                LedgerLine::debit("customer", 50_000),
                LedgerLine::credit("clearing", 50_000),
            ],
            payout: None,
        })
        .unwrap();
    ledger
        .post(PostRequest {
            idempotency_key: "fund-merchant".into(),
            currency: "GBP".into(),
            description: "Opening funding".into(),
            lines: vec![
                LedgerLine::debit("merchant", 50_000),
                LedgerLine::credit("clearing", 50_000),
            ],
            payout: None,
        })
        .unwrap();

    // Concurrent bidirectional transfers between customer and merchant.
    let handles: Vec<_> = (0..4)
        .map(|t| {
            let l = Arc::clone(&ledger);
            thread::spawn(move || {
                for i in 0..25 {
                    let (src, dst) = if (t + i) % 2 == 0 {
                        ("customer", "merchant")
                    } else {
                        ("merchant", "customer")
                    };
                    l.post(PostRequest {
                        idempotency_key: format!("demo-{t}-{i}"),
                        currency: "GBP".into(),
                        description: "settlement".into(),
                        lines: vec![LedgerLine::debit(dst, 100), LedgerLine::credit(src, 100)],
                        payout: if t == 0 && i == 0 {
                            Some(PayoutIntent {
                                destination: "acct_merchant_stripe".into(),
                                amount_minor: 100,
                                currency: "GBP".into(),
                            })
                        } else {
                            None
                        },
                    })
                    .unwrap();
                }
            })
        })
        .collect();

    for h in handles {
        h.join().unwrap();
    }

    let leased = ledger.lease_outbox("relay-1", 0, 10_000, 10);
    for ev in &leased {
        ledger.ack_outbox(ev.id, "relay-1").unwrap();
    }

    let total = ledger.total_balance("GBP").unwrap();
    assert_eq!(total, 0);
    println!(
        "entries={} customer={} merchant={} clearing={} outbox_sent={} sum={}",
        ledger.journal_snapshot().len(),
        ledger.balance("customer").unwrap(),
        ledger.balance("merchant").unwrap(),
        ledger.balance("clearing").unwrap(),
        leased.len(),
        total
    );
}
