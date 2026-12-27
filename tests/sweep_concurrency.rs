//! The tombstone sweep under concurrency (stage B8, ADR-1722 BGQ10,
//! ADR-1852, ADR-1616).
//!
//! **EVERY REPLICA SWEEPS, WITH NO LEASE** (ADR-1722 BGQ10). The batch is a
//! range `DELETE` with `FORCE INDEX`, run by the crate at READ COMMITTED. On
//! MariaDB it waits on a row a peer holds instead of skipping it, and finds
//! that row gone once the peer commits. No `SKIP LOCKED`: ADR-1849 is the
//! PostgreSQL arm's rule.
//!
//! **LOCK FIRST (ADR-1852).** The batch's first and only statement is the
//! `DELETE`, a locking statement, so no plain read opens a snapshot before a
//! lock. The erase never touches `block_owner`, so it shares no lock with a
//! create's owner lock.

mod support;

use std::sync::Arc;
use std::time::Duration;

use support::*;
use tokio::sync::Barrier;
use tonic::Code;
use yadgar_block_db::sweep::{self, TombstoneBatch};
use yadgar_sweep::{run_pass, Hooks, Outcome};

const ROUNDS: usize = 6;
const DAY: i64 = 86_400;

/// Criterion 7: four sweepers in four connections behind a barrier over the
/// same 1,000 old tombstones, for 6 rounds. Every round ends with no old
/// tombstone, every sweeper answers `ok`, and the erased counts sum to 1,000.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn four_sweepers_erase_the_same_tombstones_and_all_end_ok() {
    let w = World::with_pool_size("block_db_sweep_race4", 8).await;
    for round in 0..ROUNDS {
        seed_tombstones(&w.pool, &format!("r{round}-"), 1000, 31 * DAY).await;
        let barrier = Arc::new(Barrier::new(4));
        let mut racers = Vec::new();
        for _ in 0..4 {
            let (pool, barrier) = (w.pool.clone(), barrier.clone());
            racers.push(tokio::spawn(async move {
                barrier.wait().await;
                run_pass(
                    &pool,
                    &sweep::tombstone_spec(30).expect("spec"),
                    &TombstoneBatch,
                )
                .await
            }));
        }
        let mut erased = 0;
        for racer in racers {
            let report = racer.await.expect("racer");
            assert_eq!(report.outcome, Outcome::Ok, "round {round}: {report:?}");
            erased += report.deleted;
        }
        assert_eq!(erased, 1000, "round {round}");
        assert_eq!(count_tombstones(&w.pool).await, 0, "round {round}");
    }
}

/// A soft-deleted USER `rules` of `u1` in `acme/a`, aged past the window.
async fn expired_rules(w: &World) -> String {
    let id = w.create(s1(), "rules", 2048, "old rules").await;
    w.try_delete(delete_req(s1(), &id, 1))
        .await
        .expect("delete");
    age_tombstone(&w.pool, &id, 31 * DAY).await;
    id
}

/// `block_owner.block_count` of `u1` in `acme/a` against its live rows.
async fn assert_budget_matches(w: &World, why: &str) {
    let live = w.live_count(USER, U1, P_A).await;
    let (count, _) = w.owner_row(USER, U1, P_A).await.expect("owner row");
    assert_eq!(
        i64::from(count),
        live,
        "{why}: block_count against live rows"
    );
}

/// Criterion 8, FORCED: the erase holds its batch open after its `DELETE`
/// while a create of a new `rules` for the same owner and project runs on
/// another connection. The create succeeds without waiting on the held batch,
/// neither returns `UNAVAILABLE`, and `block_owner.block_count` equals the
/// live row count.
#[tokio::test(flavor = "multi_thread")]
async fn an_erase_held_open_does_not_block_a_create_of_the_same_name() {
    let w = World::fresh("block_db_sweep_erase_held").await;
    let old = expired_rules(&w).await;

    let held = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let (h, r) = (held.clone(), release.clone());
    let hooks = Hooks::new().after_statement(Arc::new(move || {
        let (h, r) = (h.clone(), r.clone());
        Box::pin(async move {
            h.notify_one();
            r.notified().await;
        })
    }));
    let pool = w.pool.clone();
    let spec = sweep::tombstone_spec(30).expect("spec").with_hooks(hooks);
    let sweeping = tokio::spawn(async move { run_pass(&pool, &spec, &TombstoneBatch).await });
    tokio::time::timeout(Duration::from_secs(30), held.notified())
        .await
        .expect("the sweep batch never reached its statement");

    let created = tokio::time::timeout(
        Duration::from_secs(1),
        w.try_create(create_req(s1(), "rules", 2048, "new rules")),
    )
    .await;
    release.notify_one();
    let report = sweeping.await.expect("pass");

    let created = created
        .expect("the create waited on the held erase for over 1 s")
        .expect("the create of a new rules");
    assert!(created.meta.is_some());
    assert_eq!((report.outcome, report.deleted), (Outcome::Ok, 1));
    assert!(!exists(&w.pool, &old).await, "the tombstone survived");
    assert_budget_matches(&w, "held").await;
}

/// Criterion 8, RACED: the erase and the create start behind one barrier, for
/// 6 rounds. Every create succeeds, no answer is `UNAVAILABLE`, every pass is
/// `ok`, and the budget equals the live row count after each round.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_erase_and_a_create_of_the_same_name_race_cleanly() {
    let w = Arc::new(World::with_pool_size("block_db_sweep_erase_race", 8).await);
    for round in 0..ROUNDS {
        let old = expired_rules(&w).await;
        let barrier = Arc::new(Barrier::new(2));
        let (pool, b) = (w.pool.clone(), barrier.clone());
        let sweeping = tokio::spawn(async move {
            b.wait().await;
            run_pass(
                &pool,
                &sweep::tombstone_spec(30).expect("spec"),
                &TombstoneBatch,
            )
            .await
        });
        let (ww, b) = (w.clone(), barrier.clone());
        let creating = tokio::spawn(async move {
            b.wait().await;
            ww.try_create(create_req(s1(), "rules", 2048, "new rules"))
                .await
        });
        let report = sweeping.await.expect("sweep");
        let created = creating.await.expect("create");
        match &created {
            Ok(_) => {}
            Err(s) => assert_ne!(s.code(), Code::Unavailable, "round {round}: {s:?}"),
        }
        let new_id = created
            .unwrap_or_else(|s| panic!("round {round}: {s:?}"))
            .meta
            .expect("meta")
            .id;
        assert_eq!(report.outcome, Outcome::Ok, "round {round}: {report:?}");
        assert!(!exists(&w.pool, &old).await, "round {round}");
        assert_budget_matches(&w, &format!("round {round}")).await;
        // Free the name for the next round, as a caller would.
        w.try_delete(delete_req(s1(), &new_id, 1))
            .await
            .unwrap_or_else(|s| panic!("round {round}: {s:?}"));
    }
}
