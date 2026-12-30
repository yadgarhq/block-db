//! Two `SyncBlocks` at once serialise on `block_sync_lock` (seeds SD-B2,
//! criterion 12).
//!
//! The interleaving is forced: a third connection holds the sentinel row while
//! both syncs start, so both wait on it before either can read. The store is
//! fresh, so `block_sync_lock` has NO row: the third connection takes the lock
//! the way the sync does, with `INSERT ... ON DUPLICATE KEY UPDATE`, which
//! locks row 1 whether it exists or not. On a first sync no seeded row exists,
//! so nothing but the sentinel can order the two.

mod support;

use std::time::Duration;

use sqlx::Connection as _;
use support::*;

#[tokio::test]
async fn two_concurrent_first_syncs_both_succeed_one_inserting() {
    let name = "block_db_sync_concurrency";
    let w = World::fresh(name).await;
    let blocks: Vec<_> = ["a", "b", "c"]
        .iter()
        .map(|n| bc(&format!("governed/org/{n}")))
        .collect();
    let rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM block_sync_lock")
        .fetch_one(&w.pool)
        .await
        .expect("count");
    assert_eq!(rows, 0, "a fresh store has no sentinel row");

    let mut other = connect_to(name).await;
    let mut tx = other.begin().await.expect("begin");
    sqlx::query("INSERT INTO block_sync_lock (id) VALUES (1) ON DUPLICATE KEY UPDATE id = id")
        .execute(&mut *tx)
        .await
        .expect("hold the sentinel");

    let first = w.sync(sync_req(GOVERNED, blocks.clone(), false));
    let second = w.sync(sync_req(GOVERNED, blocks.clone(), false));
    let release = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        tx.commit().await.expect("release the sentinel");
    };
    let (a, b, ()) = tokio::join!(first, second, release);
    let mut answers = vec![
        counts(&a.expect("first succeeds")),
        counts(&b.expect("second succeeds")),
    ];
    answers.sort();
    assert_eq!(answers, vec![(0, 0, 0, 0, 3, 3), (3, 0, 0, 0, 0, 3)]);
    assert_eq!(w.stored().await.len(), 3);
    let _ = other.close().await;
}

/// The same, with no third connection: two first syncs on an empty sentinel
/// table, where only the sync's own `INSERT ... ON DUPLICATE KEY UPDATE`
/// orders them.
#[tokio::test]
async fn two_first_syncs_on_an_empty_sentinel_table_serialise() {
    let w = World::fresh("block_db_sync_concurrency_bare").await;
    let blocks: Vec<_> = ["a", "b"]
        .iter()
        .map(|n| bc(&format!("governed/org/{n}")))
        .collect();
    let (a, b) = tokio::join!(
        w.sync(sync_req(GOVERNED, blocks.clone(), false)),
        w.sync(sync_req(GOVERNED, blocks.clone(), false)),
    );
    let mut answers = vec![
        counts(&a.expect("first succeeds")),
        counts(&b.expect("second succeeds")),
    ];
    answers.sort();
    assert_eq!(answers, vec![(0, 0, 0, 0, 2, 2), (2, 0, 0, 0, 0, 2)]);
}
