//! A `begin_read_committed` future dropped while its `SET TRANSACTION` is on
//! the wire closes its connection (yaadgaar 1417). Whether the engine then
//! LEAKS the one-shot was measured and did not reproduce on MariaDB 11.8 with
//! sqlx 0.9 (the level assertion below holds with and without the arming), so
//! the connection's identity is what pins the arming.
//!
//! `SET TRANSACTION ISOLATION LEVEL READ COMMITTED` binds the NEXT transaction
//! of the session, once. A future dropped while that statement is in flight
//! can leave the engine holding the one-shot while sqlx returns the
//! connection to the pool, and the next user of the connection would begin at
//! READ COMMITTED without asking. `Held` must therefore be armed BEFORE the
//! `SET`, as it is before the `BEGIN`: a drop then closes the connection.
//!
//! The test polls the future once, which writes the `SET`, and then
//! drops it. The pool holds one connection, so the next acquire reuses the
//! leaked connection or, when it was closed, opens a fresh one.

mod support;

use std::future::Future as _;

use support::*;
use yadgar_block_db::txn;
use yadgar_dial::Deadline;

#[tokio::test]
async fn a_begin_dropped_during_its_set_does_not_leak_read_committed_to_the_next_user() {
    let w = World::with_pool_size("block_db_begin_dropped", 1).await;

    let mut held = txn::acquire(&w.pool, Deadline::none())
        .await
        .expect("acquire");
    let before: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
        .fetch_one(held.conn())
        .await
        .expect("connection id");
    let mut begin = Box::pin(held.begin_read_committed());
    let polled_once =
        std::future::poll_fn(|cx| std::task::Poll::Ready(begin.as_mut().poll(cx).is_pending()))
            .await;
    // The statement reaches the engine and runs; nobody reads its answer.
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    drop(begin);
    assert!(polled_once, "the future was still pending when dropped");
    drop(held);

    let mut next = txn::acquire(&w.pool, Deadline::none())
        .await
        .expect("acquire again");
    let mut tx = next.begin().await.expect("begin");
    sqlx::query("SELECT COUNT(*) FROM block")
        .execute(&mut *tx)
        .await
        .expect("start the engine transaction");
    let level: String = sqlx::query_scalar(
        "SELECT trx_isolation_level FROM information_schema.INNODB_TRX \
         WHERE trx_mysql_thread_id = CONNECTION_ID()",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("the transaction's level");
    assert_eq!(
        level, "REPEATABLE READ",
        "the next user began at the engine's default"
    );
    let after: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
        .fetch_one(&mut *tx)
        .await
        .expect("connection id");
    assert_ne!(
        before, after,
        "the connection whose SET was dropped was returned to the pool"
    );
}
