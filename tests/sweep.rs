//! The tombstone and claim sweeps, end to end against a real MariaDB (stage
//! B8, ADR-1719, ADR-1721, ADR-1841).
//!
//! The loop and its policy are `yadgar-sweep`'s and are tested there. These
//! tests prove block-db's WIRING: the two indexes, the two statements, the
//! two windows, and what a caller sees on each side of them.
//!
//! An age is relative to the engine's `NOW()`. The window is 30 days
//! throughout, as the plan's criteria state it.

mod support;

use std::sync::Arc;
use std::time::{Duration, Instant};

use sqlx::Row as _;
use support::*;
use tonic::Code;
use yadgar_block_db::sweep::{
    self, ClaimBatch, Retention, TombstoneBatch, BATCH_CAP, BATCH_SIZE, CLAIM, INTERVAL, MODULE,
    TOMBSTONE,
};
use yadgar_sweep::{run_pass, Hooks, Inject, Outcome};

const WINDOW: u32 = 30;
const DAY: i64 = 86_400;
const HOUR: i64 = 3_600;

fn tombstones() -> yadgar_sweep::SweepSpec {
    sweep::tombstone_spec(WINDOW).expect("spec")
}

fn claims() -> yadgar_sweep::SweepSpec {
    sweep::claim_spec(WINDOW).expect("spec")
}

/// The contract constants: 1,000 rows a batch, 100 batches a pass, a pass an
/// hour (background B1's, ADR-0569-EXCEPTION(CB)), and the metrics named
/// `blockdb` / `tombstone` and `blockdb` / `claim`.
#[test]
fn the_specs_carry_the_plans_constants() {
    assert_eq!(BATCH_SIZE, 1000);
    assert_eq!(BATCH_CAP, 100);
    assert_eq!(INTERVAL, Duration::from_secs(3600));
    assert_eq!(
        (MODULE, TOMBSTONE, CLAIM),
        ("blockdb", "tombstone", "claim")
    );
    for (spec, kind) in [(tombstones(), "tombstone"), (claims(), "claim")] {
        assert_eq!(spec.module(), "blockdb");
        assert_eq!(spec.kind(), kind);
        assert_eq!(spec.retention_days(), WINDOW);
        assert_eq!((spec.batch_size(), spec.batch_cap()), (1000, 100));
        assert_eq!(spec.interval(), Duration::from_secs(3600));
    }
}

/// Criterion 4: with `tombstoneDays` 30, a USER block soft-deleted 31 days
/// ago is gone after one pass, one soft-deleted 29 days ago remains, and
/// `block_owner` is unchanged: the delete already subtracted both rows.
#[tokio::test]
async fn a_pass_erases_31_days_keeps_29_and_leaves_the_owner_alone() {
    let w = World::fresh("block_db_sweep_window").await;
    let old = w.create(s1(), "old", 2048, "o").await;
    let young = w.create(s1(), "young", 1024, "y").await;
    let kept = w.create(s1(), "kept", 512, "k").await;
    w.try_delete(delete_req(s1(), &old, 1))
        .await
        .expect("delete");
    w.try_delete(delete_req(s1(), &young, 1))
        .await
        .expect("delete");
    age_tombstone(&w.pool, &old, 31 * DAY).await;
    age_tombstone(&w.pool, &young, 29 * DAY).await;
    let owners = owner_rows(&w.pool).await;
    assert_eq!(owners, [(4, U1.into(), P_A.into(), 1, 512)], "the fixture");

    let report = run_pass(&w.pool, &tombstones(), &TombstoneBatch).await;
    assert_eq!((report.outcome, report.deleted), (Outcome::Ok, 1));

    assert!(
        !exists(&w.pool, &old).await,
        "the 31-day tombstone survived"
    );
    assert!(
        exists(&w.pool, &young).await,
        "the 29-day tombstone is gone"
    );
    assert!(exists(&w.pool, &kept).await, "a live block is gone");
    assert_eq!(owner_rows(&w.pool).await, owners, "block_owner moved");
}

/// The cut-off to the hour: 30 days and an hour goes, 30 days less an hour
/// stays. This is the off-by-one-day guard: a window of 29 or 31 days fails
/// one side of it.
#[tokio::test]
async fn the_cutoff_is_30_days_to_the_hour() {
    let w = World::fresh("block_db_sweep_hour").await;
    seed_tombstones(&w.pool, "past-", 3, 30 * DAY + HOUR).await;
    seed_tombstones(&w.pool, "inside-", 4, 30 * DAY - HOUR).await;

    let report = run_pass(&w.pool, &tombstones(), &TombstoneBatch).await;
    assert_eq!((report.outcome, report.deleted), (Outcome::Ok, 3));
    assert_eq!(count_tombstones(&w.pool).await, 4);
}

/// The cut-off is strict: a tombstone deleted exactly 30 days before `NOW()`
/// stays, and one deleted a second earlier goes. Both connections read a
/// frozen `NOW()`, so the row sits on the cutoff itself.
#[tokio::test]
async fn a_tombstone_exactly_on_the_cutoff_stays() {
    let w = World::fresh("block_db_sweep_exact").await;
    let at: i64 = 1_767_225_600; // 2026-01-01T00:00:00Z
    let frozen = w.frozen_pool(at).await;
    seed_tombstones(&frozen, "on-", 2, 30 * DAY).await;
    seed_tombstones(&frozen, "before-", 5, 30 * DAY + 1).await;

    let report = run_pass(&frozen, &tombstones(), &TombstoneBatch).await;
    assert_eq!((report.outcome, report.deleted), (Outcome::Ok, 5));
    let left: Vec<String> = sqlx::query_scalar("SELECT id FROM block ORDER BY id")
        .fetch_all(&w.pool)
        .await
        .expect("ids");
    assert_eq!(left, ["yadgar:block:on-1", "yadgar:block:on-2"]);
}

/// Criterion 5: a live block last written 400 days ago remains, and a seeded
/// ORG block soft-deleted 31 days ago is gone (seeds OR11 (a): the sweep
/// erases seeded tombstones too). The seeded row is a SQL insert owned by the
/// seeded owner; `seed_key` does not exist before the seeds plan's SD-B2, and
/// the statement reads no seed column, so the answer is the same after it.
#[tokio::test]
async fn a_live_block_stays_however_old_and_a_seeded_tombstone_goes() {
    let w = World::fresh("block_db_sweep_seeded").await;
    let live = w.create(s1(), "ancient", 2048, "a").await;
    sqlx::query(
        "UPDATE block SET created_at = NOW() - INTERVAL 400 DAY,
                          updated_at = NOW() - INTERVAL 400 DAY WHERE id = ?",
    )
    .bind(&live)
    .execute(&w.pool)
    .await
    .expect("age the live block");
    let seeded = w.seed(ORG, "", "rules", "org rules").await;
    sqlx::query("UPDATE block SET deleted_at = NOW() - INTERVAL 31 DAY WHERE id = ?")
        .bind(&seeded)
        .execute(&w.pool)
        .await
        .expect("soft-delete the seeded row");

    let report = run_pass(&w.pool, &tombstones(), &TombstoneBatch).await;
    assert_eq!((report.outcome, report.deleted), (Outcome::Ok, 1));
    assert!(exists(&w.pool, &live).await, "a live block was erased");
    assert!(
        !exists(&w.pool, &seeded).await,
        "the seeded tombstone survived"
    );
}

/// The EXPLAIN of `statement` with a 30-day cutoff: `(key, type)`.
async fn explain(w: &World, statement: &str) -> (Option<String>, String) {
    let mut conn = w.pool.acquire().await.expect("acquire");
    let cutoff: String =
        sqlx::query_scalar("SELECT DATE_FORMAT(NOW() - INTERVAL 30 DAY, '%Y-%m-%d %H:%i:%s')")
            .fetch_one(&mut *conn)
            .await
            .expect("cutoff");
    let row = sqlx::query(sqlx::AssertSqlSafe(format!("EXPLAIN {statement}")))
        .bind(&cutoff)
        .bind(BATCH_SIZE)
        .fetch_one(&mut *conn)
        .await
        .expect("explain");
    (
        row.try_get("key").expect("key column"),
        row.try_get("type").expect("type column"),
    )
}

/// 2,500 old tombstones and 3 younger ones: 3 batches of at most 1,000, the 3
/// younger rows remain, and the statement is a `range` scan on
/// `ix_block_deleted`.
#[tokio::test]
async fn three_batches_erase_2500_tombstones_on_a_range_scan() {
    let w = World::fresh("block_db_sweep_tbatches").await;
    seed_tombstones(&w.pool, "old-", 2500, 31 * DAY).await;
    seed_tombstones(&w.pool, "new-", 3, DAY).await;
    sqlx::query("ANALYZE TABLE block")
        .execute(&w.pool)
        .await
        .expect("analyze");
    let (key, access) = explain(&w, sweep::TOMBSTONE_STATEMENT).await;
    assert_eq!(key.as_deref(), Some("ix_block_deleted"));
    assert_eq!(access, "range");

    let report = run_pass(&w.pool, &tombstones(), &TombstoneBatch).await;
    assert_eq!(report.outcome, Outcome::Ok);
    assert_eq!((report.deleted, report.batches), (2500, 3));
    assert_eq!(count_tombstones(&w.pool).await, 3);
}

/// The same for the claim table: 2,500 old claims in 3 batches, a `range`
/// scan on `ix_block_write_created`.
#[tokio::test]
async fn three_batches_delete_2500_claims_on_a_range_scan() {
    let w = World::fresh("block_db_sweep_cbatches").await;
    seed_claims(&w.pool, "old-", 2500, 31).await;
    seed_claims(&w.pool, "new-", 3, 1).await;
    sqlx::query("ANALYZE TABLE block_write")
        .execute(&w.pool)
        .await
        .expect("analyze");
    let (key, access) = explain(&w, sweep::CLAIM_STATEMENT).await;
    assert_eq!(key.as_deref(), Some("ix_block_write_created"));
    assert_eq!(access, "range");

    let report = run_pass(&w.pool, &claims(), &ClaimBatch).await;
    assert_eq!(report.outcome, Outcome::Ok);
    assert_eq!((report.deleted, report.batches), (2500, 3));
    assert_eq!(count_claims(&w.pool, "old-").await, 0);
    assert_eq!(count_claims(&w.pool, "new-").await, 3);
}

/// Criterion 6: 200 claims older than `claimDays` and 200 younger. After a
/// pass the 200 old claims are gone and the 200 young remain. A repeat of a
/// young key returns its recorded `meta`, and the same key with another
/// request is still refused (D9). A repeat of an erased key is a new write: a
/// create of the live name is `ALREADY_EXISTS`, and the key now binds nothing,
/// so another request under it is admitted.
#[tokio::test]
async fn a_pass_deletes_200_old_claims_keeps_200_young_and_the_window_shows() {
    let w = World::fresh("block_db_sweep_claims").await;
    let mut young_req = create_req(s1(), "young", 2048, "y");
    young_req.idempotency = key("young-0");
    let young = w.try_create(young_req.clone()).await.expect("create");
    let mut old_req = create_req(s1(), "old", 2048, "o");
    old_req.idempotency = key("old-0");
    w.try_create(old_req.clone()).await.expect("create");
    age_claim(&w.pool, "young-0", 29).await;
    age_claim(&w.pool, "old-0", 31).await;
    seed_claims(&w.pool, "young-", 199, 29).await;
    seed_claims(&w.pool, "old-", 199, 31).await;
    assert_eq!(count_claims(&w.pool, "old-").await, 200);
    assert_eq!(count_claims(&w.pool, "young-").await, 200);

    let report = run_pass(&w.pool, &claims(), &ClaimBatch).await;
    assert_eq!((report.outcome, report.deleted), (Outcome::Ok, 200));
    assert_eq!(count_claims(&w.pool, "old-").await, 0);
    assert_eq!(count_claims(&w.pool, "young-").await, 200);

    let again = w.try_create(young_req.clone()).await.expect("replay");
    assert_eq!(again.meta, young.meta, "a young key replays its meta");
    assert_eq!(claim_age_days(&w.pool, "young-0").await, Some(29));
    let mut other = young_req;
    other.content = "different".into();
    let err = w.try_create(other).await.expect_err("D9 still binds");
    assert_eq!(err.code(), Code::InvalidArgument, "{err:?}");

    let err = w.try_create(old_req).await.expect_err("a new write");
    assert_eq!(err.code(), Code::AlreadyExists, "not a replay: {err:?}");
    let mut new_name = create_req(s1(), "fresh", 2048, "f");
    new_name.idempotency = key("old-0");
    w.try_create(new_name)
        .await
        .expect("after the window the key binds nothing");
    assert_eq!(claim_age_days(&w.pool, "old-0").await, Some(0));
}

/// A batch that answers 1213 three times stops the pass with `deadlock`; the
/// tombstones remain and the next pass erases them.
#[tokio::test]
async fn three_deadlocks_stop_the_pass_and_the_next_pass_erases() {
    let w = World::fresh("block_db_sweep_deadlock").await;
    seed_tombstones(&w.pool, "d-", 7, 31 * DAY).await;
    let hooks = Hooks::new().inject([Inject::Deadlock; 3]);
    let report = run_pass(&w.pool, &tombstones().with_hooks(hooks), &TombstoneBatch).await;
    assert_eq!((report.outcome, report.attempts), (Outcome::Deadlock, 3));
    assert_eq!(count_tombstones(&w.pool).await, 7);
    let next = run_pass(&w.pool, &tombstones(), &TombstoneBatch).await;
    assert_eq!((next.outcome, next.deleted), (Outcome::Ok, 7));
}

/// The loops the binary runs: `sweep::start` makes both boot passes at once,
/// and the shutdown signal ends both tasks.
#[tokio::test(flavor = "multi_thread")]
async fn start_runs_both_passes_on_boot_and_stops_on_the_signal() {
    let w = World::fresh("block_db_sweep_start").await;
    seed_tombstones(&w.pool, "s-", 3, 31 * DAY).await;
    seed_claims(&w.pool, "s-", 3, 31).await;
    let stop = Arc::new(tokio::sync::Notify::new());
    let s = stop.clone();
    let windows = Retention {
        tombstone_days: WINDOW,
        claim_days: WINDOW,
    };
    let handles =
        sweep::start(w.pool.clone(), windows, async move { s.notified().await }).expect("start");

    let deadline = Instant::now() + Duration::from_secs(10);
    while count_tombstones(&w.pool).await > 0 || count_claims(&w.pool, "s-").await > 0 {
        assert!(Instant::now() < deadline, "no boot passes within 10 s");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    stop.notify_one();
    for handle in handles {
        tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("a loop ended on the signal")
            .expect("a loop did not panic");
    }
}

/// `sweep::start` refuses a window of 0 on either sweep, which only a broken
/// boot check could hand it.
#[tokio::test]
async fn start_refuses_a_zero_window() {
    let w = World::fresh("block_db_sweep_zero").await;
    for windows in [
        Retention {
            tombstone_days: 0,
            claim_days: WINDOW,
        },
        Retention {
            tombstone_days: WINDOW,
            claim_days: 0,
        },
    ] {
        let refused = sweep::start(w.pool.clone(), windows, std::future::pending::<()>());
        assert!(refused.is_err(), "{windows:?}");
    }
}

/// Criterion 9: `src/sweep.rs` configures the crate's two sweeps and holds no
/// loop, sleep or retry of its own (ADR-1721 BGQ8). Each statement names its
/// index and is one `DELETE`: the batch's first statement is its locking
/// statement, so no plain read comes before a lock (ADR-1852).
#[test]
fn the_sweep_file_holds_two_statements_and_two_specs_only() {
    let src = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/src/sweep.rs"))
        .expect("src/sweep.rs");
    let code: String = src
        .lines()
        .filter(|l| !l.trim_start().starts_with("//"))
        .collect::<Vec<_>>()
        .join("\n");
    for banned in ["loop", "while ", "sleep", "interval(", "retry", "SELECT"] {
        assert!(
            !code.contains(banned),
            "src/sweep.rs has `{banned}`: the loop and the retry are the crate's"
        );
    }
    assert_eq!(code.matches("yadgar_sweep::spawn(").count(), 2);
    assert!(
        sweep::TOMBSTONE_STATEMENT.starts_with("DELETE FROM block FORCE INDEX (ix_block_deleted)")
    );
    assert!(sweep::TOMBSTONE_STATEMENT.ends_with("ORDER BY deleted_at LIMIT ?"));
    assert!(sweep::CLAIM_STATEMENT
        .starts_with("DELETE FROM block_write FORCE INDEX (ix_block_write_created)"));
    assert!(sweep::CLAIM_STATEMENT.ends_with("ORDER BY created_at LIMIT ?"));
}

/// The binary: given both windows, it boots, and the startup line states them
/// (JSON, so `"retention.tombstoneDays":30`).
#[tokio::test]
async fn the_binary_boots_and_states_both_windows() {
    const DB: &str = "block_db_sweep_boot";
    fresh_boot_database(DB).await;
    let root = std::env::temp_dir().join(format!(
        "yadgar-block-db-sweep-fixture-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&root).expect("the fixture directory");
    let env = boot_cleartext_env(DB, &root.join("db-password"));

    let mut block_db = Booted::start(&env);
    block_db.wait_until_listening();
    let seen = block_db.seen().join("\n");
    block_db.terminate();
    block_db.wait_for_exit("after SIGTERM", Duration::from_secs(30));
    let line = seen
        .lines()
        .find(|l| l.contains("\"block-db listening\""))
        .expect("the listening line");
    assert!(
        line.contains("\"retention.tombstoneDays\":30")
            && line.contains("\"retention.claimDays\":30"),
        "the startup line does not state both windows: {line}"
    );
}
