//! `DeleteBlock` (B4): soft, owner only, USER only, with `expect_version`. It
//! subtracts the block's count and cap from `block_owner`.

mod support;

use support::*;
use tonic::Code;

/// Criterion 6: the owner's delete at the current version. The block reads
/// `NOT_FOUND`, and the owner row falls by one block and by its cap.
#[tokio::test]
async fn the_owners_delete_releases_its_budget() {
    let w = World::fresh("block_db_delete_owner").await;
    let keep = w.create(s1(), "keep", 1024, "k").await;
    let id = w.create(s1(), "gotchas", 4096, "g1").await;
    assert_eq!(w.owner_row(USER, U1, P_A).await, Some((2, 5120)));

    w.try_delete(delete_req(s1(), &id, 1))
        .await
        .expect("delete");
    let err = w.get(s1(), &id).await.expect_err("deleted");
    assert_eq!(err.code(), Code::NotFound, "{err:?}");
    assert_eq!(w.owner_row(USER, U1, P_A).await, Some((1, 1024)));
    let (_, _, _, gone) = w.block_row(&id).await;
    assert!(gone, "a soft delete keeps the row");
    assert_eq!(w.get(s1(), &keep).await.expect("kept").content, "k");

    // The tombstone frees the name.
    w.create(s1(), "gotchas", 0, "again").await;
    assert_eq!(w.owner_row(USER, U1, P_A).await, Some((2, 1024 + 2048)));
}

/// Criterion 6, second half: `u2` cannot delete `u1`'s block, and the owner
/// row its lock created rolls back with it.
#[tokio::test]
async fn another_users_delete_is_failed_precondition() {
    let w = World::fresh("block_db_delete_other").await;
    let id = w.create(s1(), "gotchas", 2048, "g1").await;
    let err = w
        .try_delete(delete_req(scope_of(U2, P_A, &["t1", "t2"]), &id, 1))
        .await
        .expect_err("u2");
    assert_eq!(err.code(), Code::FailedPrecondition, "{err:?}");
    assert!(!err.message().contains(&id), "{}", err.message());
    assert_eq!(w.owner_row(USER, U2, P_A).await, None);
    assert_eq!(w.owner_row(USER, U1, P_A).await, Some((1, 2048)));
    assert_eq!(w.block_row(&id).await, (1, 2048, "g1".into(), false));
}

/// A stale version, a second delete, a seeded row and the caller's row from
/// another project share the update's refusal text.
#[tokio::test]
async fn every_delete_miss_has_the_update_text() {
    let w = World::fresh("block_db_delete_refused").await;
    let id = w.create(s1(), "gotchas", 2048, "g1").await;
    w.try_update(update_req(&id, 1, "g2")).await.expect("v2");
    let text = w
        .try_update(update_req(&id, 1, "x"))
        .await
        .expect_err("stale update")
        .message()
        .to_string();

    let stale = w
        .try_delete(delete_req(s1(), &id, 1))
        .await
        .expect_err("stale");
    assert_eq!(stale.code(), Code::FailedPrecondition);
    assert_eq!(stale.message(), text);

    let other_project = w
        .try_delete(delete_req(s1_in(P_B), &id, 2))
        .await
        .expect_err("from acme/b");
    assert_eq!(other_project.message(), text);
    assert_eq!(w.owner_row(USER, U1, P_B).await, None);

    let org = w.seed(ORG, "", "house", "org").await;
    let seeded = w
        .try_delete(delete_req(s1(), &org, 1))
        .await
        .expect_err("seeded");
    assert_eq!(seeded.message(), text);

    w.try_delete(delete_req(s1(), &id, 2))
        .await
        .expect("delete");
    let twice = w
        .try_delete(delete_req(s1(), &id, 2))
        .await
        .expect_err("already deleted");
    assert_eq!(twice.message(), text);
    let twice_next = w
        .try_delete(delete_req(s1(), &id, 3))
        .await
        .expect_err("already deleted, next version");
    assert_eq!(twice_next.message(), text);
    assert_eq!(w.owner_row(USER, U1, P_A).await, Some((0, 0)));
}
