//! A live USER `CreateBlock` is not stalled by an open `SyncBlocks` (seeds
//! SD-B2, `crate::txn::Held::begin_read_committed`; yaadgaar 1417, mutant M2
//! of the review of block-db#22).
//!
//! The sync reads its origin's `seed_key` range `FOR UPDATE`. At REPEATABLE
//! READ that takes next-key locks, and the first one also covers the gap after
//! the last NULL `seed_key`, where every USER insert goes. So a sync that held
//! its transaction open after the read would stall every live create behind
//! it, until error 1205. At READ COMMITTED the range takes record locks only.
//!
//! The interleaving is forced by the engine, as `tests/sync_1213.rs` does: a
//! trigger on the sync's own GOVERNED `block` insert, which runs after the
//! range read, waits for a named user lock (`GET_LOCK`) that the test holds on
//! a second connection. The sync is therefore open, holding what its read
//! locked, for exactly as long as the test wants. A USER row passes the
//! trigger by its `origin`.
//!
//! Mutant M2, `begin_read_committed` -> `begin`, fails the first test here: the
//! create waits on the sync's gap lock and the bound below expires.

mod support;

use std::time::Duration;

use sqlx::Connection as _;
use support::*;

const NAME: &str = "block_db_sync_liveness";

/// How long a live create may take while a sync is open. A lock wait is not
/// bounded by it: the engine's own bound is 50 s.
const CREATE_BOUND: Duration = Duration::from_secs(5);

/// Block every GOVERNED `block` insert on the user lock `hold`, after the
/// insert's own transaction has already read and locked its range.
async fn rig(w: &World) {
    sqlx::raw_sql(
        "CREATE TRIGGER hold_a_governed_insert BEFORE INSERT ON block FOR EACH ROW \
         BEGIN IF NEW.origin = 3 THEN DO GET_LOCK('hold', 60); END IF; END",
    )
    .execute(&w.pool)
    .await
    .expect("trigger");
}

/// Wait until the trigger's `GET_LOCK` waits: the sync's insert is running
/// and its transaction is open.
async fn wait_for_the_sync_to_wait(w: &World) {
    let give_up = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let waiting: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM information_schema.PROCESSLIST \
             WHERE DB = ? AND STATE LIKE 'User lock%' AND INFO LIKE '%GET_LOCK(%hold%'",
        )
        .bind(NAME)
        .fetch_one(&w.pool)
        .await
        .expect("processlist");
        if waiting >= 1 {
            return;
        }
        if tokio::time::Instant::now() >= give_up {
            let all: Vec<(Option<String>, Option<String>, Option<String>)> =
                sqlx::query_as("SELECT DB, STATE, INFO FROM information_schema.PROCESSLIST")
                    .fetch_all(&w.pool)
                    .await
                    .expect("processlist");
            panic!("the sync never reached its insert: {all:?}");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn a_live_create_completes_while_a_governed_sync_is_open_after_its_read() {
    let w = World::fresh(NAME).await;
    // Rows in the range, so the read locks real index records.
    w.sync(sync_req(
        GOVERNED,
        vec![bc("governed/org/a"), bc("governed/org/b")],
        false,
    ))
    .await
    .expect("first sync");
    rig(&w).await;

    let mut other = connect_to(NAME).await;
    let got: i64 = sqlx::query_scalar("SELECT GET_LOCK('hold', 0)")
        .fetch_one(&mut other)
        .await
        .expect("hold");
    assert_eq!(got, 1, "the test holds the user lock");

    let sync = w.sync(sync_req(
        GOVERNED,
        vec![
            bc("governed/org/a"),
            bc("governed/org/b"),
            bc("governed/org/c"),
        ],
        false,
    ));
    let live = async {
        wait_for_the_sync_to_wait(&w).await;
        let created = tokio::time::timeout(
            CREATE_BOUND,
            w.try_create(create_req(u1(), "mine", 2048, "m")),
        )
        .await;
        let during = w.stored().await.len();
        // Release in every case, so a failed bound does not hang the sync.
        sqlx::query_scalar::<_, Option<i64>>("SELECT RELEASE_LOCK('hold')")
            .fetch_one(&mut other)
            .await
            .expect("release");
        (created, during)
    };
    let (synced, (created, during)) = tokio::join!(sync, live);

    let created = created
        .expect("the create stalled behind the open sync: the sync is not at READ COMMITTED");
    created.expect("the create succeeds");
    assert_eq!(
        during, 3,
        "while the sync was open: 2 seeded rows and the USER row, not the sync's third"
    );
    assert_eq!(counts(&synced.expect("sync")), (1, 0, 0, 0, 2, 3));
    assert_eq!(w.stored().await.len(), 4);
    let _ = other.close().await;
}
