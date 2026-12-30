//! B4's races and forced interleavings (ADR-1852, ADR-1616).
//!
//! **LOCK FIRST.** Every write here takes its claim and then a row lock (the
//! owner row, a `FOR UPDATE` read, or the CAS) before any plain read. The
//! forced interleavings below hold a conflicting change open on a second
//! connection, then commit it while the call waits. A plain read put before
//! the lock opens a REPEATABLE READ view, and the locking statement behind the
//! commit then fails under `innodb_snapshot_isolation` (MariaDB 11.8): the
//! call answers `INTERNAL`, not the answer these tests expect.
//!
//! **THE ATTEMPT SEAM** (`World::count_attempts`) logs each claim `INSERT`
//! into a MyISAM table that a rollback does not undo, so a test reads how
//! many attempts each keyed call made.

mod support;

use std::sync::Arc;
use std::time::Duration;

use sqlx::Connection as _;
use support::*;
use tonic::Code;

/// A trigger that makes the engine raise error 1213 on every UPDATE of a
/// block row, so the real error number travels the driver, `Fail::Deadlock`
/// and `Retry`. It is not a lock cycle: a cycle cannot repeat on every attempt.
async fn force_deadlocks(w: &World) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(
        "CREATE TRIGGER forced_deadlock BEFORE UPDATE ON block FOR EACH ROW \
         SIGNAL SQLSTATE '40001' SET MYSQL_ERRNO = 1213, MESSAGE_TEXT = 'forced deadlock'",
    ))
    .execute(&w.pool)
    .await
    .expect("forced deadlock trigger");
}

/// The same trigger with MariaDB 1020 (`ER_CHECKREAD`, a snapshot conflict;
/// SQLSTATE `HY000`, so only its number names it). `classify` gives it the
/// 1213 arm (ADR-1616).
async fn force_snapshot_conflicts(w: &World) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(
        "CREATE TRIGGER forced_snapshot_conflict BEFORE UPDATE ON block FOR EACH ROW \
         SIGNAL SQLSTATE 'HY000' SET MYSQL_ERRNO = 1020, MESSAGE_TEXT = 'forced snapshot conflict'",
    ))
    .execute(&w.pool)
    .await
    .expect("forced snapshot conflict trigger");
}

/// A 1020 on every attempt takes the 1213 budget: 4 attempts, then
/// `UNAVAILABLE`, nothing written.
#[tokio::test]
async fn a_1020_on_every_attempt_is_unavailable_after_4_attempts() {
    let w = World::fresh("block_db_concurrency_1020").await;
    let id = w.create(s1(), "doomed", 2048, "g1").await;
    w.count_attempts().await;
    force_snapshot_conflicts(&w).await;

    let mut update = update_req(&id, 1, "g2");
    update.idempotency = key("ku");
    let err = w.try_update(update).await.expect_err("every attempt");
    assert_eq!(err.code(), Code::Unavailable, "{err:?}");

    assert_eq!(w.attempts().await, vec![("ku".into(), 4)]);
    assert_eq!(w.block_row(&id).await, (1, 2048, "g1".into(), false));
}

/// Criterion 9: a deadlock on every attempt answers `UNAVAILABLE` after 4
/// attempts (#776, ruled (a)): one attempt and 3 retries. Update and delete,
/// and the delete's budget release rolls back each time.
#[tokio::test]
async fn a_deadlock_on_every_attempt_is_unavailable_after_4_attempts() {
    let w = World::fresh("block_db_concurrency_every").await;
    let id = w.create(s1(), "doomed", 2048, "g1").await;
    w.count_attempts().await;
    force_deadlocks(&w).await;

    let mut update = update_req(&id, 1, "g2");
    update.idempotency = key("ku");
    let err = w.try_update(update).await.expect_err("every attempt");
    assert_eq!(err.code(), Code::Unavailable, "{err:?}");

    let mut cap = cap_req(&id, 1, 4096);
    cap.idempotency = key("kc");
    let err = w.try_update(cap).await.expect_err("every attempt");
    assert_eq!(err.code(), Code::Unavailable, "{err:?}");

    let mut delete = delete_req(s1(), &id, 1);
    delete.idempotency = key("kd");
    let err = w.try_delete(delete).await.expect_err("every attempt");
    assert_eq!(err.code(), Code::Unavailable, "{err:?}");

    assert_eq!(
        w.attempts().await,
        vec![("kc".into(), 4), ("kd".into(), 4), ("ku".into(), 4)]
    );
    assert_eq!(w.block_row(&id).await, (1, 2048, "g1".into(), false));
    assert_eq!(w.owner_row(USER, U1, P_A).await, Some((1, 2048)));
}

/// The forced interleaving of ADR-1852: a second connection holds an
/// uncommitted version bump of the row while the write runs, then commits.
/// The write's row lock waits, then reads the committed version and refuses,
/// in one attempt. Content update, cap change and delete.
#[tokio::test]
async fn a_write_behind_an_uncommitted_bump_is_refused_once_committed() {
    let name = "block_db_concurrency_bump";
    let w = World::fresh(name).await;
    let id = w.create(s1(), "held", 2048, "g1").await;
    w.count_attempts().await;
    for (round, write) in ["content", "cap", "delete"].into_iter().enumerate() {
        let version = 1 + round as u64;
        let mut other = connect_to(name).await;
        let mut tx = other.begin().await.expect("begin");
        sqlx::query("UPDATE block SET version = version + 1 WHERE id = ?")
            .bind(&id)
            .execute(&mut *tx)
            .await
            .expect("uncommitted bump");
        let k = format!("k-{write}");
        let call = async {
            match write {
                "content" => {
                    let mut req = update_req(&id, version, "mine");
                    req.idempotency = key(&k);
                    w.try_update(req).await.map(|_| ())
                }
                "cap" => {
                    let mut req = cap_req(&id, version, 4096);
                    req.idempotency = key(&k);
                    w.try_update(req).await.map(|_| ())
                }
                _ => {
                    let mut req = delete_req(s1(), &id, version);
                    req.idempotency = key(&k);
                    w.try_delete(req).await
                }
            }
        };
        // A content update has no owner lock: its CAS `UPDATE` is its first
        // row lock. A cap change and a delete lock the owner row first (the
        // test does not hold it), then wait in the block row's `FOR UPDATE`.
        let first_lock = if write == "content" {
            "UPDATE block SET"
        } else {
            "SELECT byte_cap, content_bytes FROM block"
        };
        let commit = async {
            wait_for_a_statement(&w, name, first_lock).await;
            tx.commit().await.expect("commit");
        };
        let (answer, ()) = tokio::join!(call, commit);
        let err = answer.expect_err("the committed bump moved the version");
        assert_eq!(err.code(), Code::FailedPrecondition, "{write}: {err:?}");
        assert_eq!(
            w.block_row(&id).await,
            (version + 1, 2048, "g1".into(), false),
            "{write}"
        );
        assert_eq!(w.owner_row(USER, U1, P_A).await, Some((1, 2048)), "{write}");
    }
    let attempts = w.attempts().await;
    assert_eq!(attempts.len(), 3, "{attempts:?}");
    assert!(attempts.iter().all(|(_, n)| *n == 1), "{attempts:?}");
}

/// The hazard of #1230 item 4, forced: a second connection holds an
/// uncommitted change of the OWNER row (a create of another block) while a
/// delete runs, then commits. The delete waits on the owner row, then
/// succeeds in one attempt, and the budget counts both writes.
#[tokio::test]
async fn a_delete_behind_an_uncommitted_owner_change_succeeds_once_committed() {
    let name = "block_db_concurrency_owner";
    let w = World::fresh(name).await;
    let id = w.create(s1(), "rules", 2048, "r").await;
    w.count_attempts().await;
    let mut other = connect_to(name).await;
    let mut tx = other.begin().await.expect("begin");
    sqlx::query(
        "INSERT INTO block (id, project_id, owner_user_id, team_id, visibility, created_by, \
         updated_by, level, owner_key, project_key, name, byte_cap, content, content_bytes, \
         content_sha256) VALUES ('yadgar:block:00000000-0000-7000-8000-00000000f00d', \
         'acme/a', 'u1', '', 1, 'u1', 'u1', 4, 'u1', 'acme/a', 'side', 1, '', 0, \
         UNHEX(SHA2('', 256)))",
    )
    .execute(&mut *tx)
    .await
    .expect("uncommitted block");
    sqlx::query(
        "UPDATE block_owner SET block_count = block_count + 1, cap_bytes = cap_bytes + 1 \
         WHERE level = 4 AND owner_key = 'u1' AND project_key = 'acme/a'",
    )
    .execute(&mut *tx)
    .await
    .expect("uncommitted owner change");

    let mut req = delete_req(s1(), &id, 1);
    req.idempotency = key("kd");
    let delete = w.try_delete(req);
    let commit = async {
        wait_for_a_statement(&w, name, "INSERT INTO block_owner").await;
        tx.commit().await.expect("commit");
    };
    let (answer, ()) = tokio::join!(delete, commit);
    answer.expect("the delete succeeds behind the committed change");
    assert_eq!(w.owner_row(USER, U1, P_A).await, Some((1, 1)));
    assert_eq!(w.live_count(USER, U1, P_A).await, 1);
    assert_eq!(w.attempts().await, vec![("kd".into(), 1)]);
}

/// Wait until a call in the database `name` runs a statement that starts with
/// `prefix`, and panic after 10 s. Each forced interleaving passes the prefix
/// of the call's first locking statement (the owner row's `INSERT INTO
/// block_owner`, the block row's `FOR UPDATE` read or CAS `UPDATE`) and
/// commits its held change only after this, not after a sleep. The held change
/// keeps that statement from finishing, so a statement seen running is running
/// and likely waiting on the held lock, though not certainly: it may have just
/// started. A call that never reached the statement
/// fails the poll instead of passing on committed state. `PROCESSLIST` and not
/// `INNODB_TRX`: on MariaDB 11.8 the waiting transaction was measured absent
/// from `INNODB_TRX` while its statement showed here.
async fn wait_for_a_statement(w: &World, name: &str, prefix: &str) {
    wait_for_statements(w, name, prefix, 1).await;
}

/// [`wait_for_a_statement`] for `n` calls: wait until at least `n` statements
/// in the database `name` start with `prefix`, and panic after 10 s. A test
/// that starts two calls one at a time waits for 1, then for 2, so it knows
/// both calls are queued on the held lock, in that order, before it commits.
async fn wait_for_statements(w: &World, name: &str, prefix: &str, n: i64) {
    let give_up = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let running: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM information_schema.PROCESSLIST \
             WHERE DB = ? AND INFO LIKE CONCAT(?, '%')",
        )
        .bind(name)
        .bind(prefix)
        .fetch_one(&w.pool)
        .await
        .expect("processlist");
        if running >= n {
            return;
        }
        assert!(
            tokio::time::Instant::now() < give_up,
            "fewer than {n} calls in {name} ran {prefix:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The same hazard on the CAP path (#1242): a second connection holds an
/// uncommitted change of the OWNER row (a create of another block) while a
/// cap raise runs, and commits once the raise waits on the owner row. The
/// raise succeeds in one attempt, and the budget counts both writes and the
/// raise. Any plain read before `budget::lock_owner` in the cap branch
/// answers `INTERNAL` here (1020 on `block_owner`). The bump test above
/// holds the BLOCK row, so it misses such a read when the block row is
/// locked first: only this test pins the owner-row arm.
#[tokio::test]
async fn a_cap_change_behind_an_uncommitted_owner_change_succeeds_once_committed() {
    let name = "block_db_concurrency_owner_cap";
    let w = World::fresh(name).await;
    let id = w.create(s1(), "rules", 2048, "r").await;
    w.count_attempts().await;
    let mut other = connect_to(name).await;
    let mut tx = other.begin().await.expect("begin");
    sqlx::query(
        "INSERT INTO block (id, project_id, owner_user_id, team_id, visibility, created_by, \
         updated_by, level, owner_key, project_key, name, byte_cap, content, content_bytes, \
         content_sha256) VALUES ('yadgar:block:00000000-0000-7000-8000-00000000f00d', \
         'acme/a', 'u1', '', 1, 'u1', 'u1', 4, 'u1', 'acme/a', 'side', 1, '', 0, \
         UNHEX(SHA2('', 256)))",
    )
    .execute(&mut *tx)
    .await
    .expect("uncommitted block");
    sqlx::query(
        "UPDATE block_owner SET block_count = block_count + 1, cap_bytes = cap_bytes + 1 \
         WHERE level = 4 AND owner_key = 'u1' AND project_key = 'acme/a'",
    )
    .execute(&mut *tx)
    .await
    .expect("uncommitted owner change");

    let mut req = cap_req(&id, 1, 4096);
    req.idempotency = key("kc");
    let cap = w.try_update(req);
    let commit = async {
        wait_for_a_statement(&w, name, "INSERT INTO block_owner").await;
        tx.commit().await.expect("commit");
    };
    let (answer, ()) = tokio::join!(cap, commit);
    let meta = answer.expect("the cap raise succeeds behind the committed change");
    assert_eq!(meta.version, 2);
    assert_eq!(w.block_row(&id).await, (2, 4096, "r".into(), false));
    assert_eq!(w.owner_row(USER, U1, P_A).await, Some((2, 2048 + 1 + 2048)));
    assert_eq!(w.live_count(USER, U1, P_A).await, 2);
    assert_eq!(w.attempts().await, vec![("kc".into(), 1)]);
}

/// ADR-1852's order between two budget-changing writes of ONE block. A second
/// connection holds the owner row. The test starts one call (the cap raise
/// when `cap_first`, else the delete), waits
/// until it waits on the owner row, starts the other, waits until both wait
/// there, and commits. The owner row is granted in that order (FIFO).
///
/// Both calls lock the owner row, then the block row, so they run one after
/// the other: the first succeeds, the second reads the bumped version and
/// answers `FAILED_PRECONDITION`, each in one attempt. A call that locks the
/// block row BEFORE the owner row takes the block row while it queues (its
/// `FOR UPDATE` waits on nothing). The first call then holds the owner row and
/// waits on the block row: a deadlock (1213), which `Retry` hides as a second
/// attempt. The attempt counts catch it.
async fn cap_and_delete_behind_a_held_owner(
    name: &str,
    cap_first: bool,
) -> (Result<u64, tonic::Status>, Result<(), tonic::Status>) {
    let w = World::fresh(name).await;
    let id = w.create(s1(), "rules", 2048, "r").await;
    w.count_attempts().await;
    let mut other = connect_to(name).await;
    let mut tx = other.begin().await.expect("begin");
    sqlx::query(
        "SELECT block_count FROM block_owner \
         WHERE level = 4 AND owner_key = 'u1' AND project_key = 'acme/a' FOR UPDATE",
    )
    .fetch_one(&mut *tx)
    .await
    .expect("held owner row");

    let mut cap = cap_req(&id, 1, 4096);
    cap.idempotency = key("kc");
    let mut delete = delete_req(s1(), &id, 1);
    delete.idempotency = key("kd");
    let owner = "INSERT INTO block_owner";
    // The second call starts only once the first waits on the owner row.
    let cap = async {
        if !cap_first {
            wait_for_statements(&w, name, owner, 1).await;
        }
        w.try_update(cap).await.map(|meta| meta.version)
    };
    let delete = async {
        if cap_first {
            wait_for_statements(&w, name, owner, 1).await;
        }
        w.try_delete(delete).await.map(|_| ())
    };
    let commit = async {
        wait_for_statements(&w, name, owner, 2).await;
        tx.commit().await.expect("commit");
    };
    let (cap, delete, ()) = tokio::join!(cap, delete, commit);

    assert_eq!(
        w.attempts().await,
        vec![("kc".into(), 1), ("kd".into(), 1)],
        "each call makes one attempt: a second is a deadlock (1213) the retry hid"
    );
    if cap_first {
        assert_eq!(w.block_row(&id).await, (2, 4096, "r".into(), false));
        assert_eq!(w.owner_row(USER, U1, P_A).await, Some((1, 4096)));
    } else {
        assert_eq!(w.block_row(&id).await, (2, 2048, "r".into(), true));
        assert_eq!(w.owner_row(USER, U1, P_A).await, Some((0, 0)));
    }
    (cap, delete)
}

/// ADR-1852, the delete's arm: a cap raise queued first on the held owner row,
/// then a delete of the same block. The raise succeeds; the delete answers
/// `FAILED_PRECONDITION`. Fails if `delete_once` locks the block row before
/// the owner row (kc makes 2 attempts).
#[tokio::test]
async fn a_delete_queued_behind_a_cap_change_on_the_owner_row_takes_one_attempt() {
    let (cap, delete) =
        cap_and_delete_behind_a_held_owner("block_db_concurrency_order_delete", true).await;
    let version = cap.expect("the cap raise is granted the owner row first");
    assert_eq!(version, 2);
    let err = delete.expect_err("the raise moved the version");
    assert_eq!(err.code(), Code::FailedPrecondition, "{err:?}");
}

/// ADR-1852, the cap change's arm: a delete queued first on the held owner
/// row, then a cap raise of the same block. The delete succeeds; the raise
/// answers `FAILED_PRECONDITION`. Fails if the cap branch of `update_once`
/// locks the block row before the owner row.
#[tokio::test]
async fn a_cap_change_queued_behind_a_delete_on_the_owner_row_takes_one_attempt() {
    let (cap, delete) =
        cap_and_delete_behind_a_held_owner("block_db_concurrency_order_cap", false).await;
    delete.expect("the delete is granted the owner row first");
    let err = cap.expect_err("the delete moved the version");
    assert_eq!(err.code(), Code::FailedPrecondition, "{err:?}");
}

/// Criterion 10: the delete of `rules` and a create of a second `rules` for
/// the same owner and project, in two connections at once. The delete
/// succeeds; the create succeeds or answers `ALREADY_EXISTS`; neither answers
/// `UNAVAILABLE`; each makes exactly one attempt; and `block_count` equals
/// the live rows. A fresh project per round, so every round races a live row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_and_a_create_of_one_name_each_take_one_attempt() {
    const ROUNDS: usize = 12;
    let w = Arc::new(World::with_pool_size("block_db_concurrency_delete_create", 2).await);
    w.count_attempts().await;
    let (mut created, mut refused) = (0, 0);
    for round in 0..ROUNDS {
        let project = format!("acme/r{round}");
        let scope = s1_in(&project);
        let id = w.create(scope.clone(), "rules", 2048, "first").await;
        let gate = Arc::new(tokio::sync::Barrier::new(2));
        let delete = {
            let (w, gate, scope, id) = (Arc::clone(&w), Arc::clone(&gate), scope.clone(), id);
            tokio::spawn(async move {
                gate.wait().await;
                w.try_delete(delete_req(scope, &id, 1)).await
            })
        };
        let create = {
            let (w, gate, scope) = (Arc::clone(&w), Arc::clone(&gate), scope.clone());
            tokio::spawn(async move {
                gate.wait().await;
                w.try_create(create_req(scope, "rules", 2048, "second"))
                    .await
            })
        };
        delete
            .await
            .expect("join")
            .unwrap_or_else(|e| panic!("round {round}: the delete answered {e:?}"));
        match create.await.expect("join") {
            Ok(_) => created += 1,
            Err(e) if e.code() == Code::AlreadyExists => refused += 1,
            Err(e) => panic!("round {round}: the create answered {e:?}"),
        }
        let live = w.live_count(USER, U1, &project).await;
        let (count, _) = w.owner_row(USER, U1, &project).await.expect("owner");
        assert_eq!(i64::from(count), live, "round {round}");
    }
    assert_eq!(created + refused, ROUNDS);
    // Each round: one setup create, one delete and one racing create.
    let attempts = w.attempts().await;
    assert_eq!(attempts.len(), 3 * ROUNDS, "{attempts:?}");
    assert!(attempts.iter().all(|(_, n)| *n == 1), "{attempts:?}");
}

/// Two updates at one `expect_version`, a content edit and a cap change:
/// exactly one succeeds and the other answers `FAILED_PRECONDITION`.
#[tokio::test]
async fn two_racing_updates_one_succeeds_one_failed_precondition() {
    let w = World::fresh("block_db_concurrency_updates").await;
    for round in 0..10 {
        // Ten blocks of cap 1 fill the block count, not the bytes.
        let id = w.create(s1(), &format!("upd-{round}"), 1, "").await;
        let (a, b) = tokio::join!(
            w.try_update(update_req(&id, 1, "a")),
            w.try_update(cap_req(&id, 1, 2)),
        );
        let lost = match (a, b) {
            (Ok(m), Err(e)) | (Err(e), Ok(m)) => {
                assert_eq!(m.version, 2);
                e
            }
            other => panic!("round {round}: exactly one update succeeds: {other:?}"),
        };
        assert_eq!(
            lost.code(),
            Code::FailedPrecondition,
            "round {round}: {lost:?}"
        );
    }
}
