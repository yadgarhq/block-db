//! The pool acquire, the `BEGIN` after it, the deadlock retry and the engine
//! error map, shared by every RPC. Copied from tag-db's `src/txn.rs`,
//! `src/retry.rs` and `src/status.rs`, with ADR-1616's codes.
//!
//! **THE ACQUIRE TAKES THE CALLER'S DEADLINE (ADR-1019).**
//! `database.acquireTimeoutSeconds` is a CEILING: [`acquire`] waits
//! `min(ceiling, remaining - DEADLINE_MARGIN)`. A caller with 300 ms left gets
//! `DEADLINE_EXCEEDED` from this module, recorded on its own telemetry,
//! instead of being dropped by tonic with nothing said.
//!
//! **A `BEGIN` DROPPED ON THE WIRE CLOSES ITS CONNECTION.** sqlx 0.9 counts a
//! transaction only after `BEGIN`'s answer is read, so a handler future
//! dropped while `BEGIN` is pending would return a connection the engine holds
//! inside a transaction. [`Held`] closes such a connection instead of
//! returning it (tag-db `tests/deadline.rs` measured the leak on MariaDB 11.8).
//!
//! **ADR-1616 (yaadgaar #776, ruled (a)).** Error 1213 (deadlock) runs the
//! whole transaction again, at most [`DEADLOCK_RETRIES`] times, then answers
//! `UNAVAILABLE`. Error 1205 (lock wait timeout) answers `UNAVAILABLE` at once.
//! A pool timeout is `UNAVAILABLE` too. Every other engine error is an opaque
//! `INTERNAL`: an engine message carries table and column names.

use std::time::Duration;

use sqlx::pool::PoolConnection;
use sqlx::{MySql, MySqlConnection, MySqlPool, Transaction};
use tonic::Status;
use yadgar_dial::{Deadline, DEADLINE_MARGIN};
use yadgar_store::idem::IdemError;
use yadgar_store::sqlstate::{classify, Contention};

/// How many times a deadlocked transaction runs again before the call answers
/// `UNAVAILABLE` (ADR-1616).
pub const DEADLOCK_RETRIES: u32 = 3; // ADR-0569-EXCEPTION(CB): a ruled contract bound, not a deployment knob.

/// One connection out of `pool`, waited for no longer than the caller can
/// still use it.
///
/// When the caller's deadline does not bind (none was sent, or more remains
/// than the ceiling), the acquire is sqlx's own, and a pool that stays full
/// answers `UNAVAILABLE`.
pub async fn acquire(pool: &MySqlPool, deadline: Deadline) -> Result<Held, Status> {
    let ceiling = pool.options().get_acquire_timeout();
    let bound = deadline.bound(ceiling);
    let conn = if bound >= ceiling {
        pool.acquire().await.map_err(internal)?
    } else if bound.is_zero() {
        return Err(spent(bound));
    } else {
        match tokio::time::timeout(bound, pool.acquire()).await {
            Ok(conn) => conn.map_err(internal)?,
            Err(_) => return Err(spent(bound)),
        }
    };
    Ok(Held { conn, armed: false })
}

fn spent(waited: Duration) -> Status {
    tracing::warn!(
        waited_ms = waited.as_millis() as u64,
        "block-db pool acquire outlived the caller's deadline"
    );
    Status::deadline_exceeded("the caller's deadline passed before a connection was free")
}

/// A pooled connection that is closed, not returned, if a `BEGIN` it started
/// never answered.
pub struct Held {
    conn: PoolConnection<MySql>,
    armed: bool,
}

impl Held {
    /// `BEGIN` at the engine's REPEATABLE READ (the plan's "Transactions and
    /// lock order"). Armed for exactly the span in which a drop would leave
    /// the engine inside a transaction sqlx does not know about; left armed on
    /// an error, because a failed `BEGIN` says nothing certain about the
    /// session.
    pub async fn begin(&mut self) -> Result<Transaction<'_, MySql>, sqlx::Error> {
        self.armed = true;
        let tx = sqlx::Acquire::begin(&mut self.conn).await?;
        self.armed = false;
        Ok(tx)
    }

    /// `BEGIN` at READ COMMITTED, for `SyncBlocks` (`crate::sync`): the seeds
    /// plan's step 2 reads at READ COMMITTED so that a `FOR UPDATE` over the
    /// origin's `seed_key` range takes no gap lock. At REPEATABLE READ that
    /// range lock would also cover the gap after the last NULL key, where
    /// every live create inserts its USER row, and stall live creates behind
    /// a sync. The `SET TRANSACTION` binds the next transaction only.
    ///
    /// Armed from BEFORE the `SET` (yaadgaar 1417): a future dropped while the
    /// `SET` is on the wire leaves the engine holding a one-shot READ COMMITTED
    /// that sqlx knows nothing of, so [`Held`] closes the connection instead of
    /// returning it, exactly as for a `BEGIN` dropped on the wire.
    pub async fn begin_read_committed(&mut self) -> Result<Transaction<'_, MySql>, sqlx::Error> {
        self.armed = true;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .execute(&mut *self.conn)
            .await?;
        let tx = sqlx::Acquire::begin(&mut self.conn).await?;
        self.armed = false;
        Ok(tx)
    }

    /// The connection, for a single statement outside any transaction.
    pub fn conn(&mut self) -> &mut MySqlConnection {
        &mut self.conn
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        if self.armed {
            tracing::warn!("block-db closed a connection whose BEGIN never answered");
            self.conn.close_on_drop();
        }
    }
}

/// Why one attempt at a write transaction failed.
pub enum Fail {
    /// Error 1213 or 1020: the engine rolled the transaction back; it may run again.
    Deadlock(sqlx::Error),
    /// The call's answer.
    Answer(Status),
}

impl From<sqlx::Error> for Fail {
    fn from(e: sqlx::Error) -> Self {
        if deadlocked(&e) {
            Fail::Deadlock(e)
        } else {
            Fail::Answer(internal(e))
        }
    }
}

impl From<Status> for Fail {
    fn from(s: Status) -> Self {
        Fail::Answer(s)
    }
}

impl From<IdemError> for Fail {
    fn from(e: IdemError) -> Self {
        match e {
            IdemError::Database(e) => e.into(),
            IdemError::InvalidTable(t) => {
                tracing::error!(table = %t, "block-db claim table name refused");
                Fail::Answer(Status::internal("storage error"))
            }
        }
    }
}

/// The retry budget of one call.
#[derive(Debug)]
pub struct Retry {
    deadline: Deadline,
    retries: u32,
}

impl Retry {
    pub fn new(deadline: Deadline) -> Self {
        Self {
            deadline,
            retries: 0,
        }
    }

    /// The retries taken so far.
    pub fn taken(&self) -> u32 {
        self.retries
    }

    /// The attempt just failed with the deadlock `e`. `Ok` means run the
    /// transaction again; `Err` is the call's answer, `UNAVAILABLE`. No retry
    /// once the caller's remaining time is at or below [`DEADLINE_MARGIN`]: it
    /// could not finish, and it would hold locks others wait for.
    pub fn again(&mut self, e: &sqlx::Error) -> Result<(), Status> {
        let short = self
            .deadline
            .remaining()
            .is_some_and(|left| left <= DEADLINE_MARGIN);
        if self.retries >= DEADLOCK_RETRIES || short {
            tracing::warn!(error = %e, retries = self.retries, short, "block-db write deadlocked; giving up");
            return Err(Status::unavailable(
                "the write could not be serialised under contention — retry",
            ));
        }
        self.retries += 1;
        tracing::info!(
            retries = self.retries,
            "block-db write deadlocked; running it again"
        );
        Ok(())
    }
}

/// An engine error is never returned verbatim. Logged here, generic on the
/// wire. A pool timeout, a deadlock that is not retried and a lock wait
/// timeout are `UNAVAILABLE` (ADR-1616): the caller may retry.
pub fn internal(e: sqlx::Error) -> Status {
    if matches!(e, sqlx::Error::PoolTimedOut) {
        tracing::warn!(error = %e, "block-db pool exhausted; the caller may retry");
        return Status::unavailable("no connection was free in time — retry");
    }
    if classify(&e).is_some() {
        tracing::warn!(error = %e, "block-db lock contention; the caller may retry");
        return Status::unavailable("the store is contended — retry");
    }
    tracing::error!(error = %e, "block-db engine error");
    Status::internal("storage error")
}

/// Whether `e` is a deadlock the engine broke by rolling this transaction
/// back (MariaDB 1213, or 1020, a snapshot conflict). The mapping is
/// `yadgar_store::sqlstate::classify` (ADR-1616).
pub fn deadlocked(e: &sqlx::Error) -> bool {
    classify(e) == Some(Contention::Deadlock)
}

/// Whether `e` is a duplicate key (MariaDB 1062).
pub fn duplicate(e: &sqlx::Error) -> bool {
    e.as_database_error()
        .is_some_and(|d| d.is_unique_violation())
}

/// Whether `e` is a `CHECK` constraint refusal (MariaDB 4025). Mapped by the
/// one statement whose `CHECK` is a caller error (the block CAS: content over
/// its cap), never here in [`internal`]: a 4025 from `block_owner`'s `CHECK`
/// would be a broken invariant, not the caller's.
pub fn check_violated(e: &sqlx::Error) -> bool {
    number(e) == Some(4025)
}

/// The MariaDB error number of `e`, if it is an engine error.
fn number(e: &sqlx::Error) -> Option<u16> {
    e.as_database_error()
        .and_then(|db| db.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
        .map(|e| e.number())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn deadlock() -> sqlx::Error {
        sqlx::Error::Protocol("a stand-in for error 1213".into())
    }

    #[test]
    fn three_retries_then_unavailable() {
        let mut retry = Retry::new(Deadline::none());
        for n in 1..=DEADLOCK_RETRIES {
            retry.again(&deadlock()).expect("a retry is left");
            assert_eq!(retry.taken(), n);
        }
        let err = retry.again(&deadlock()).expect_err("the budget is spent");
        assert_eq!(err.code(), tonic::Code::Unavailable);
        assert_eq!(retry.taken(), DEADLOCK_RETRIES);
    }

    #[test]
    fn under_the_margin_it_gives_up_at_once() {
        let mut retry = Retry::new(Deadline::after(DEADLINE_MARGIN / 2));
        let err = retry.again(&deadlock()).expect_err("no time left");
        assert_eq!(err.code(), tonic::Code::Unavailable);
        assert_eq!(retry.taken(), 0);
    }

    #[test]
    fn a_caller_with_time_to_spare_is_retried() {
        let mut retry = Retry::new(Deadline::after(Duration::from_secs(10)));
        retry.again(&deadlock()).expect("ten seconds left");
    }

    #[test]
    fn a_pool_timeout_is_unavailable() {
        assert_eq!(
            internal(sqlx::Error::PoolTimedOut).code(),
            tonic::Code::Unavailable
        );
    }

    #[test]
    fn any_other_error_is_an_opaque_internal() {
        let e = sqlx::Error::RowNotFound;
        assert!(!deadlocked(&e));
        assert!(!duplicate(&e));
        let status = internal(e);
        assert_eq!(status.code(), tonic::Code::Internal);
        assert_eq!(status.message(), "storage error");
    }
}
