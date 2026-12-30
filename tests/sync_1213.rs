//! ADR-1616 on the sync path (seeds SD-B2, criterion 16): a 1213 rolls the
//! whole transaction back, so the store runs it again from the sentinel lock,
//! at most 3 times, then answers `UNAVAILABLE`; a 1205 answers `UNAVAILABLE`
//! with no retry.
//!
//! The engine raises the error itself, from a test trigger on a `block` row
//! insert (`SIGNAL ... MYSQL_ERRNO`), so the real error number travels the
//! driver, `txn::Fail` and `txn::Retry`. A MyISAM counter, which no rollback
//! undoes, counts the attempts AT THE SENTINEL: a trigger on
//! `block_sync_lock` fires on the sync's opening
//! `INSERT ... ON DUPLICATE KEY UPDATE`, once per attempt.

mod support;

use support::*;
use tonic::Code;

/// Count attempts at the sentinel, and raise `errno` on the `block` row
/// inserts for which `fails(attempt, insert)` holds.
async fn rig(w: &World, errno: u32, condition: &str) {
    let state = if errno == 1213 { "40001" } else { "HY000" };
    for ddl in [
        "CREATE TABLE attempts (n INT NOT NULL, inserts INT NOT NULL) ENGINE=MyISAM".to_string(),
        "INSERT INTO attempts (n, inserts) VALUES (0, 0)".to_string(),
        "CREATE TRIGGER count_attempts BEFORE INSERT ON block_sync_lock FOR EACH ROW \
         UPDATE attempts SET n = n + 1"
            .to_string(),
        format!(
            "CREATE TRIGGER forced_error BEFORE INSERT ON block FOR EACH ROW \
             BEGIN UPDATE attempts SET inserts = inserts + 1; \
             IF (SELECT {condition} FROM attempts) THEN \
             SIGNAL SQLSTATE '{state}' SET MYSQL_ERRNO = {errno}, MESSAGE_TEXT = 'forced'; \
             END IF; END"
        ),
    ] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(ddl))
            .execute(&w.pool)
            .await
            .expect("fixture");
    }
}

/// `(attempts at the sentinel, block row inserts tried)`.
async fn seen(w: &World) -> (i32, i32) {
    sqlx::query_as("SELECT n, inserts FROM attempts")
        .fetch_one(&w.pool)
        .await
        .expect("attempts")
}

async fn sentinel_rows(w: &World) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM block_sync_lock")
        .fetch_one(&w.pool)
        .await
        .expect("sentinel")
}

fn one() -> Vec<yadgar_block_db::pb::yadgar::block::v1::DeclaredBlock> {
    vec![bc("governed/org/rules")]
}

#[tokio::test]
async fn a_1213_on_every_attempt_is_unavailable_after_3_restarts() {
    let w = World::fresh("block_db_sync_1213_every").await;
    rig(&w, 1213, "TRUE").await;
    let err = w
        .sync(sync_req(GOVERNED, one(), false))
        .await
        .expect_err("every attempt deadlocks");
    assert_eq!(err.code(), Code::Unavailable, "{err:?}");
    assert_eq!(
        seen(&w).await.0,
        4,
        "the first attempt and 3 restarts, each at the sentinel"
    );
    assert!(w.stored().await.is_empty(), "nothing is written");
    assert!(w.owner_rows().await.is_empty());
    assert_eq!(sentinel_rows(&w).await, 0, "not even the sentinel row");
}

/// MariaDB 1020 (a snapshot conflict, SQLSTATE `HY000`) takes the 1213 budget.
#[tokio::test]
async fn a_1020_on_every_attempt_is_unavailable_after_3_restarts() {
    let w = World::fresh("block_db_sync_1020_every").await;
    rig(&w, 1020, "TRUE").await;
    let err = w
        .sync(sync_req(GOVERNED, one(), false))
        .await
        .expect_err("every attempt is refused");
    assert_eq!(err.code(), Code::Unavailable, "{err:?}");
    assert_eq!(seen(&w).await.0, 4, "the first attempt and 3 restarts");
    assert!(w.stored().await.is_empty(), "nothing is written");
}

#[tokio::test]
async fn a_1213_on_the_first_attempt_only_converges() {
    let w = World::fresh("block_db_sync_1213_first").await;
    rig(&w, 1213, "n = 1").await;
    let r = w
        .sync(sync_req(GOVERNED, one(), false))
        .await
        .expect("the restart converges");
    assert_eq!(counts(&r), (1, 0, 0, 0, 0, 1));
    assert_eq!(seen(&w).await.0, 2);
    assert_eq!(w.stored().await.len(), 1);
    assert_eq!(
        w.owner_rows().await,
        vec![(2, 3, String::new(), String::new(), 1, 64)]
    );
}

#[tokio::test]
async fn a_1205_is_unavailable_with_no_retry() {
    let w = World::fresh("block_db_sync_1205").await;
    rig(&w, 1205, "TRUE").await;
    let err = w
        .sync(sync_req(GOVERNED, one(), false))
        .await
        .expect_err("lock wait timeout");
    assert_eq!(err.code(), Code::Unavailable, "{err:?}");
    assert_eq!(seen(&w).await.0, 1, "no retry");
    assert!(w.stored().await.is_empty());
}

/// A 1213 on the SECOND row of an attempt, after the first row was written,
/// rolls the first row back too: the restart writes both rows once.
#[tokio::test]
async fn a_1213_on_the_second_row_rolls_back_the_first() {
    let w = World::fresh("block_db_sync_1213_partial").await;
    rig(&w, 1213, "inserts = 2").await;
    let both = vec![bc("governed/org/one"), bc("governed/org/two")];
    let r = w
        .sync(sync_req(GOVERNED, both, false))
        .await
        .expect("the restart converges");
    assert_eq!(counts(&r), (2, 0, 0, 0, 0, 2));
    assert_eq!(seen(&w).await, (2, 4), "row 1, row 2 (fails), row 1, row 2");
    let rows = w.stored().await;
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|r| r.version == 1), "{rows:?}");
    assert_eq!(
        w.owner_rows().await,
        vec![(2, 3, String::new(), String::new(), 2, 128)],
        "the owner row counts each block once"
    );
}
