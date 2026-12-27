//! The tombstone and claim sweeps: the statements and the specs, and nothing
//! else (stage B8, ADR-1719, ADR-1721, ADR-1841).
//!
//! The loop, the isolation, the 1213/1205 policy, the metrics and the shutdown
//! are the shared `yadgar-sweep` crate's (ADR-1721 BGQ8). This file supplies
//! what the crate cannot know: the tables, the indexes and the windows. It
//! holds no loop, no wait and no error policy of its own.
//!
//! **THE TOMBSTONE SWEEP.** A `block` row soft-deleted longer ago than
//! `retention.tombstoneDays` is erased (ADR-1719 BGQ5). The erase does not
//! touch `block_owner`: the delete already subtracted the row's count and cap.
//! Seeded tombstones are erased too (seeds OR11 (a), plan "Decisions taken"
//! 3): the statement reads no seed column. A live row's `deleted_at` is NULL,
//! and `NULL < cutoff` is never true, so no live row is erased however old.
//!
//! **THE CLAIM SWEEP.** A `block_write` claim older than `retention.claimDays`
//! is deleted, so a retry of that key after the window is a new write
//! (ADR-1841; `block.proto`, "THE REPLAY WINDOW"). A claim inside the window
//! still replays. A claim holds the stored answer only, never block content.
//!
//! **LOCK FIRST (ADR-1852).** Each batch runs one statement, a range `DELETE`.
//! That statement is the batch's locking statement and its first, so no plain
//! read opens a snapshot before a lock. The crate also runs every batch at
//! READ COMMITTED. Both statements fill their batch: a `DELETE … LIMIT n`
//! deletes `n` rows while `n` old rows exist, so a short batch means none is
//! left (the crate's `Batch` contract).
//!
//! **EVERY REPLICA SWEEPS**, with no lease: the deletes are idempotent
//! (ADR-1722 BGQ10).

use std::future::Future;
use std::time::Duration;

use sqlx::{MySqlConnection, MySqlPool};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use yadgar_sweep::{Batch, BatchFuture, Cutoff, SpecError, SweepSpec};

/// The `module` and the two `kind`s that name the metrics:
/// `yadgar_blockdb_tombstones_deleted_total`,
/// `yadgar_blockdb_tombstone_sweep_total{outcome}`,
/// `yadgar_blockdb_tombstone_sweep_last_success_timestamp_seconds`, and the
/// same three for `claim`.
pub const MODULE: &str = "blockdb";
pub const TOMBSTONE: &str = "tombstone";
pub const CLAIM: &str = "claim";

/// Rows one batch deletes at most.
pub const BATCH_SIZE: u32 = 1000; // ADR-0569-EXCEPTION(CB): background B1's contract constant, as B2's.
/// Batches one pass runs at most; the next pass resumes.
pub const BATCH_CAP: u32 = 100; // ADR-0569-EXCEPTION(CB): background B1's contract constant, as B2's.
/// The wait between the end of one pass and the start of the next.
pub const INTERVAL: Duration = Duration::from_secs(3600); // ADR-0569-EXCEPTION(CB): background B1's contract constant, as B2's.

/// The tombstone batch. `FORCE INDEX`, as project-db's claim sweep, so the
/// optimizer cannot fall back to a table scan that locks every old row;
/// `tests/sweep.rs` pins `EXPLAIN` to a `range` scan on this index.
pub const TOMBSTONE_STATEMENT: &str = "DELETE FROM block FORCE INDEX (ix_block_deleted) \
     WHERE deleted_at < ? ORDER BY deleted_at LIMIT ?";

/// The claim batch, on migration 5's index.
pub const CLAIM_STATEMENT: &str = "DELETE FROM block_write FORCE INDEX (ix_block_write_created) \
     WHERE created_at < ? ORDER BY created_at LIMIT ?";

/// The two windows, in days, as `boot::retention` read them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Retention {
    /// `retention.tombstoneDays` (ADR-1721).
    pub tombstone_days: u32,
    /// `retention.claimDays` (ADR-1841).
    pub claim_days: u32,
}

/// The tombstone sweep's spec, with the window from `retention.tombstoneDays`.
pub fn tombstone_spec(retention_days: u32) -> Result<SweepSpec, SpecError> {
    SweepSpec::new(
        MODULE,
        TOMBSTONE,
        retention_days,
        BATCH_SIZE,
        BATCH_CAP,
        INTERVAL,
    )
}

/// The claim sweep's spec, with the window from `retention.claimDays`.
pub fn claim_spec(retention_days: u32) -> Result<SweepSpec, SpecError> {
    SweepSpec::new(
        MODULE,
        CLAIM,
        retention_days,
        BATCH_SIZE,
        BATCH_CAP,
        INTERVAL,
    )
}

/// Run `statement` with the pass's cutoff and the batch limit; the rows it
/// deleted.
fn delete<'a>(
    statement: &'static str,
    conn: &'a mut MySqlConnection,
    cutoff: &'a Cutoff,
    limit: u32,
) -> BatchFuture<'a> {
    Box::pin(async move {
        let done = sqlx::query(statement)
            .bind(cutoff)
            .bind(limit)
            .execute(conn)
            .await?;
        Ok(done.rows_affected())
    })
}

/// One tombstone batch: erase up to `limit` rows soft-deleted before the cutoff.
pub struct TombstoneBatch;

impl Batch for TombstoneBatch {
    fn run<'a>(
        &'a self,
        conn: &'a mut MySqlConnection,
        cutoff: &'a Cutoff,
        limit: u32,
    ) -> BatchFuture<'a> {
        delete(TOMBSTONE_STATEMENT, conn, cutoff, limit)
    }
}

/// One claim batch: delete up to `limit` claims created before the cutoff.
pub struct ClaimBatch;

impl Batch for ClaimBatch {
    fn run<'a>(
        &'a self,
        conn: &'a mut MySqlConnection,
        cutoff: &'a Cutoff,
        limit: u32,
    ) -> BatchFuture<'a> {
        delete(CLAIM_STATEMENT, conn, cutoff, limit)
    }
}

/// Hand both specs and batches to the crate's loop. Call it after the
/// migrations and the metrics exporter: both first passes start at once.
///
/// One `shutdown` ends both loops: it is watched once and its end is told to
/// each loop. A zero window is refused before either loop starts.
pub fn start<S>(
    pool: MySqlPool,
    retention: Retention,
    shutdown: S,
) -> Result<[JoinHandle<()>; 2], SpecError>
where
    S: Future<Output = ()> + Send + 'static,
{
    let tombstones = tombstone_spec(retention.tombstone_days)?;
    let claims = claim_spec(retention.claim_days)?;
    let (tell, stopped) = watch::channel(false);
    tokio::spawn(async move {
        shutdown.await;
        let _ = tell.send(true);
    });
    let stop = |mut rx: watch::Receiver<bool>| async move {
        let _ = rx.wait_for(|stopped| *stopped).await;
    };
    Ok([
        yadgar_sweep::spawn(
            pool.clone(),
            tombstones,
            TombstoneBatch,
            stop(stopped.clone()),
        ),
        yadgar_sweep::spawn(pool, claims, ClaimBatch, stop(stopped)),
    ])
}
