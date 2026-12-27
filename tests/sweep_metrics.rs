//! The two sweeps' metrics, named `blockdb` / `tombstone` and `blockdb` /
//! `claim` (stage B8, criterion 10). Its own test binary, so a global
//! debugging recorder sees the counters whatever thread a pass runs on. One
//! test, so no two passes share a snapshot.
//!
//! The recorder sits on the `metrics` 0.25 facade: the one `yadgar-sweep`
//! v0.1.3 records through and `yadgar-telemetry` v0.3.0 exports from
//! (yaadgaar #1221, #1226).

mod support;

use metrics::{SharedString, Unit};
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use metrics_util::{CompositeKey, MetricKind};
use support::{seed_claims, seed_tombstones, World};
use yadgar_block_db::sweep::{self, ClaimBatch, TombstoneBatch};
use yadgar_sweep::{run_pass, Outcome};

type Rows = Vec<(CompositeKey, Option<Unit>, Option<SharedString>, DebugValue)>;

fn counter(rows: &Rows, name: &str, outcome: Option<&str>) -> u64 {
    rows.iter()
        .find(|(key, _, _, _)| {
            key.kind() == MetricKind::Counter
                && key.key().name() == name
                && outcome.is_none_or(|o| {
                    key.key()
                        .labels()
                        .any(|l| l.key() == "outcome" && l.value() == o)
                })
        })
        .map_or(0, |(_, _, _, v)| match v {
            DebugValue::Counter(n) => *n,
            _ => 0,
        })
}

fn has_gauge(rows: &Rows, name: &str) -> bool {
    rows.iter()
        .any(|(key, _, _, _)| key.kind() == MetricKind::Gauge && key.key().name() == name)
}

/// Given a pass of each sweep, then `yadgar_blockdb_tombstone_sweep_total`
/// and `yadgar_blockdb_claim_sweep_total`, each with `outcome` `ok`, rise by
/// one, and each deleted counter rises by the rows that pass deleted.
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_of_each_sweep_moves_its_blockdb_metrics_by_one() {
    let recorder = DebuggingRecorder::new();
    let snap = recorder.snapshotter();
    recorder
        .install()
        .expect("the only recorder in this binary");
    let w = World::fresh("block_db_sweep_metrics").await;
    seed_tombstones(&w.pool, "m-", 3, 31 * 86_400).await;
    seed_claims(&w.pool, "m-", 4, 31).await;
    let _ = snap.snapshot();

    let t = run_pass(
        &w.pool,
        &sweep::tombstone_spec(30).expect("spec"),
        &TombstoneBatch,
    )
    .await;
    let c = run_pass(&w.pool, &sweep::claim_spec(30).expect("spec"), &ClaimBatch).await;
    assert_eq!((t.outcome, t.deleted), (Outcome::Ok, 3));
    assert_eq!((c.outcome, c.deleted), (Outcome::Ok, 4));

    let rows = snap.snapshot().into_vec();
    assert_eq!(
        counter(&rows, "yadgar_blockdb_tombstone_sweep_total", Some("ok")),
        1
    );
    assert_eq!(
        counter(&rows, "yadgar_blockdb_claim_sweep_total", Some("ok")),
        1
    );
    assert_eq!(
        counter(&rows, "yadgar_blockdb_tombstones_deleted_total", None),
        3
    );
    assert_eq!(
        counter(&rows, "yadgar_blockdb_claims_deleted_total", None),
        4
    );
    assert!(has_gauge(
        &rows,
        "yadgar_blockdb_tombstone_sweep_last_success_timestamp_seconds"
    ));
    assert!(has_gauge(
        &rows,
        "yadgar_blockdb_claim_sweep_last_success_timestamp_seconds"
    ));
}
