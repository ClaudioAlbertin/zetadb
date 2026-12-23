//! A tour of the client library, used by docs/client.md. Run it against a
//! server on the default port:
//!
//! ```text
//! cargo run --release -p zeta-server -- --data /tmp/zeta-tour
//! cargo run -p zeta-client --example tour
//! ```

use std::ops::Bound;
use std::time::Duration;

use zeta_client::{Client, Event, ReadMode, SubscribeFrom};
use zeta_core::{
    Condition, Error, IndexDef, IndexKey, ScanRequest, Target, Txn, TxnCondition, TxnOutcome,
    WriteOp, WriteOutcome, tuple,
};

#[tokio::main]
async fn main() -> Result<(), Error> {
    // --- Connecting -------------------------------------------------------
    // Any nodes of the cluster; the client finds each range's leader.
    let seeds = vec!["127.0.0.1:7400".to_string()];
    let db = Client::connect_cluster(&seeds).await?;
    // Every call has a deadline (5 s unless set).
    let db = db.with_timeout(Duration::from_secs(2));

    // --- Schema -----------------------------------------------------------
    // A keyspace and its indexes. Creating one that exists with the same
    // definition succeeds, so startup code can simply create what it needs.
    db.create_keyspace("users", &[IndexDef::new("by_email", true)])
        .await?;
    db.create_keyspace("orders", &[IndexDef::new("by_user", false)])
        .await?;
    db.create_keyspace("stock", &[]).await?;

    // --- Writing a record with secondary keys ---------------------------
    // The value is opaque bytes; the application keeps the index keys in
    // step with it, in the same atomic write.
    let alice = tuple![1u64];
    let out = db
        .write(&WriteOp::Put {
            keyspace: "users".into(),
            pk: alice.clone(),
            value: br#"{"name":"Alice"}"#.to_vec(),
            keys: Some(vec![IndexKey::new("by_email", tuple!["alice@example.com"])]),
            // Only if new: a second run finds it there.
            cond: Some(Condition::NotExists),
            ttl_ms: None,
        })
        .await;
    match out {
        Ok(WriteOutcome::Written { version }) => println!("alice created, version {version}"),
        Err(Error::ConditionFailed { .. }) => println!("alice was already there"),
        other => println!("unexpected: {other:?}"),
    }

    // --- Reading ----------------------------------------------------------
    let by_pk = db.get("users", &alice).await?;
    let by_email = db
        .get_by("users", "by_email", &tuple!["alice@example.com"])
        .await?;
    assert_eq!(by_pk, by_email);

    // --- Compare-and-set ----------------------------------------------------
    // Read, change, write back only if nobody wrote in between.
    loop {
        let Some(user) = db.get("users", &alice).await? else {
            break;
        };
        let renamed = br#"{"name":"Alice B."}"#.to_vec();
        let r = db
            .write(&WriteOp::Put {
                keyspace: "users".into(),
                pk: alice.clone(),
                value: renamed,
                keys: None, // leave the index keys as they are
                cond: Some(Condition::VersionIs(user.version)),
                ttl_ms: None,
            })
            .await;
        match r {
            Ok(_) => break,
            Err(Error::ConditionFailed { .. }) => continue, // lost the race: again
            Err(e) => return Err(e),
        }
    }

    // --- Atomic add ---------------------------------------------------------
    // A value that is a 64-bit integer can be added to atomically, with no
    // read first; a missing record counts as zero. Here the stock is kept
    // from going below zero.
    db.add("stock", tuple!["widget"], 10, None, None).await?;
    let (_, left) = db.add("stock", tuple!["widget"], -3, Some(0), None).await?;
    println!("widgets left: {left}");

    // --- A transaction --------------------------------------------------------
    // All or nothing, across keyspaces and ranges: place an order if the
    // user exists and stock lasts.
    let order = Txn {
        conditions: vec![TxnCondition {
            keyspace: "users".into(),
            target: Target::Pk(alice.clone()),
            cond: Condition::Exists,
        }],
        ops: vec![
            WriteOp::Add {
                keyspace: "stock".into(),
                pk: tuple!["widget"],
                delta: -1,
                min: Some(0),
                max: None,
                cond: None,
                ttl_ms: None,
            },
            WriteOp::Put {
                keyspace: "orders".into(),
                pk: tuple![1u64, 1001u64],
                value: br#"{"item":"widget"}"#.to_vec(),
                keys: Some(vec![IndexKey::new("by_user", tuple![1u64])]),
                cond: Some(Condition::NotExists),
                ttl_ms: None,
            },
        ],
    };
    match db.txn(&order).await? {
        TxnOutcome::Committed(_) => println!("order placed"),
        TxnOutcome::Aborted(why) => println!("order refused: {why:?}"),
    }

    // --- Scanning, a page at a time -------------------------------------------
    // Alice's orders, through the non-unique index; prefix bounds.
    let mut req = ScanRequest::prefix("orders", Some("by_user"), tuple![1u64], 100);
    loop {
        let page = db.scan(&req).await?;
        for item in &page.items {
            println!("order {:?}", item.record.pk);
        }
        match page.cursor {
            Some(c) => req.cursor = Some(c),
            None => break,
        }
    }

    // --- Read modes -------------------------------------------------------------
    // Strong by default. Other modes may be served by any replica.
    let session = db.with_read_mode(ReadMode::Session); // sees this client's writes
    let _ = session.get("users", &alice).await?;
    let stale_ok = db.with_read_mode(ReadMode::Bounded(Duration::from_secs(5)));
    let _ = stale_ok.get("stock", &tuple!["widget"]).await?;

    // --- Change data capture ------------------------------------------------------
    // Every live record, then every change; a watermark says the consumer
    // now holds the keyspaces exactly as they were at that timestamp.
    let mut sub = db
        .subscribe(
            &["orders", "stock"],
            Bound::Unbounded,
            Bound::Unbounded,
            SubscribeFrom::Beginning,
        )
        .await?;
    loop {
        match sub.next().await {
            Ok(Event::Change {
                keyspace,
                pk,
                record,
                ..
            }) => println!("{keyspace} {pk:?} -> {}", record.is_some()),
            Ok(Event::Watermark { ts, cursor }) => {
                // Save `cursor` with what was built from the events, to
                // resume with SubscribeFrom::Cursor(cursor) after a restart.
                println!("consistent as of {ts} ({} byte cursor)", cursor.len());
                break;
            }
            // Older than the deletions kept (a day): start again from the
            // beginning.
            Err(Error::CursorExpired) => break,
            // Anything else: calling next() again picks up where it was.
            Err(e) => return Err(e),
        }
    }
    Ok(())
}
