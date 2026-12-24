//! A tour of the client library, used by docs/client-rust.md. Run it against a
//! server on the default port:
//!
//! ```text
//! cargo run --release -p zeta-server -- --data /tmp/zeta-tour
//! cargo run -p zeta-client --example tour
//! ```

use std::time::Duration;

use zeta_client::{Client, Condition, Error, Event, Op, ReadMode, SubscribeFrom, index_key, key};

#[tokio::main]
async fn main() -> Result<(), Error> {
    // --- Connecting -------------------------------------------------------
    // Any nodes of the cluster; the client finds the others.
    let db = Client::connect(["127.0.0.1:7400"]).await?;
    // Every call has a deadline (5 s unless set).
    let db = db.with_timeout(Duration::from_secs(2));

    // --- Keyspaces and indexes --------------------------------------------
    // Creating one that exists with the same definition succeeds, so startup
    // code can simply create what it needs.
    db.create_keyspace("users").unique_index("email").await?;
    db.create_keyspace("orders").index("user").await?;
    db.create_keyspace("stock").await?;

    // --- Writing a record with index keys ----------------------------------
    // The value is opaque bytes; the application says which index keys it
    // has, in the same atomic write.
    let alice = key![1];
    let created = db
        .insert("users", alice.clone(), r#"{"name":"Alice"}"#)
        .index_key("email", key!["alice@example.com"])
        .await;
    match created {
        Ok(version) => println!("alice created, version {version}"),
        Err(Error::AlreadyExists(_)) => println!("alice was already there"),
        Err(e) => return Err(e),
    }

    // --- Reading ------------------------------------------------------------
    let by_pk = db.get("users", &alice).await?;
    let by_email = db
        .get("users", index_key("email", key!["alice@example.com"]))
        .await?;
    assert_eq!(by_pk, by_email);

    // --- Compare-and-set ------------------------------------------------------
    // Read, change, write back only if nobody wrote in between.
    while let Some(user) = db.get("users", &alice).await? {
        let renamed = r#"{"name":"Alice B."}"#;
        let r = db
            .update("users", alice.clone(), renamed)
            .if_version(user.version)
            .await;
        match r {
            Ok(_) => break,
            Err(Error::ConditionFailed { .. }) => continue, // lost the race: again
            Err(e) => return Err(e),
        }
    }

    // --- Incrementing -----------------------------------------------------------
    // With no read first; a missing record counts as zero. Here the stock is
    // kept from going below zero.
    db.increment("stock", key!["widget"], 10).await?;
    let left = db.increment("stock", key!["widget"], -3).min(0).await?;
    println!("widgets left: {left}");

    // --- A transaction ------------------------------------------------------------
    // All or nothing, across keyspaces and ranges: place an order if the user
    // exists and stock lasts.
    let order = db
        .txn()
        .require("users", &alice, Condition::Exists)
        .op(Op::increment("stock", key!["widget"], -1).min(0))
        .op(Op::insert("orders", key![1, 1001], r#"{"item":"widget"}"#).index_key("user", key![1]))
        .await;
    match order {
        Ok(_) => println!("order placed"),
        Err(e @ Error::Aborted(_)) => println!("order refused: {e}"),
        Err(e) => return Err(e),
    }

    // --- Scanning -------------------------------------------------------------------
    // Alice's orders, through the index.
    let mut orders = db.scan("orders").index_prefix("user", key![1]);
    while let Some(item) = orders.next().await? {
        println!("order {}", item.record.pk);
    }

    // --- Read modes -------------------------------------------------------------------
    // Strong by default. Other modes may be served by any replica.
    let session = db.with_read_mode(ReadMode::Session); // sees this client's writes
    session.get("users", &alice).await?;
    let stale_ok = db.with_read_mode(ReadMode::Bounded(Duration::from_secs(5)));
    stale_ok.get("stock", key!["widget"]).await?;

    // --- Change feeds -------------------------------------------------------------------
    // Every live record, then every change; a watermark says the consumer now
    // holds the keyspaces exactly as they were at that timestamp.
    let mut sub = db
        .subscribe(["orders", "stock"], SubscribeFrom::Beginning)
        .await?;
    loop {
        match sub.next().await? {
            Event::Change(c) => println!("{} {} -> {}", c.keyspace, c.pk, c.record.is_some()),
            Event::Watermark(w) => {
                // Save `w.cursor.as_bytes()` with what was built from the
                // events, to resume with SubscribeFrom::Cursor after a
                // restart.
                println!("consistent as of {}", w.ts);
                break;
            }
        }
    }
    Ok(())
}
