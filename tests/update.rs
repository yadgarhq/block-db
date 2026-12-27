//! `UpdateBlock` (B4): the `expect_version` CAS on a USER row the caller owns
//! in the caller's project, with a mask over `content` and `byte_cap`
//! (ADR-1690). A cap change moves `block_owner.cap_bytes` in the same
//! transaction.

mod support;

use support::*;
use tonic::Code;

const UNKNOWN: &str = "yadgar:block:00000000-0000-7000-8000-000000000000";

/// Criterion 1: a content-only update bumps the version and replaces the text.
#[tokio::test]
async fn a_content_update_bumps_the_version() {
    let w = World::fresh("block_db_update_content").await;
    let id = w.create(s1(), "gotchas", 2048, "g1").await;
    let meta = w
        .try_update(update_req(&id, 1, "g2"))
        .await
        .expect("update");
    assert_eq!(meta.id, id);
    assert_eq!(meta.version, 2);
    let got = w.get(s1(), &id).await.expect("get");
    assert_eq!(got.content, "g2");
    assert_eq!(got.meta.expect("meta").version, 2);
    // A content edit within its cap does not touch the budget.
    assert_eq!(w.owner_row(USER, U1, P_A).await, Some((1, 2048)));
}

/// Criterion 2: a stale version, an unknown id, a seeded ORG row, another
/// user's row and the caller's row in another project are refused with ONE
/// text, which names no id.
#[tokio::test]
async fn every_cas_miss_has_one_text() {
    let w = World::fresh("block_db_update_refused").await;
    let id = w.create(s1(), "gotchas", 2048, "g1").await;
    w.try_update(update_req(&id, 1, "g2")).await.expect("first");

    let stale = w
        .try_update(update_req(&id, 1, "g3"))
        .await
        .expect_err("version 1 is stale");
    assert_eq!(stale.code(), Code::FailedPrecondition, "{stale:?}");
    assert!(!stale.message().contains(&id), "{}", stale.message());

    let unknown = w
        .try_update(update_req(UNKNOWN, 1, "g3"))
        .await
        .expect_err("no such row");
    assert_eq!(unknown.code(), Code::FailedPrecondition);
    assert_eq!(unknown.message(), stale.message());

    let org = w.seed(ORG, "", "house", "org").await;
    let seeded = w
        .try_update(update_req(&org, 1, "mine"))
        .await
        .expect_err("a seeded row");
    assert_eq!(seeded.code(), Code::FailedPrecondition);
    assert_eq!(seeded.message(), stale.message());

    let theirs = w.create(scope_of(U2, P_A, &[]), "theirs", 0, "t").await;
    let other_user = w
        .try_update(update_req(&theirs, 1, "mine"))
        .await
        .expect_err("u2's row");
    assert_eq!(other_user.message(), stale.message());

    let elsewhere = w.create(s1_in(P_B), "elsewhere", 0, "e").await;
    let other_project = w
        .try_update(update_req(&elsewhere, 1, "mine"))
        .await
        .expect_err("acme/b's row from acme/a");
    assert_eq!(other_project.message(), stale.message());

    assert_eq!(w.block_row(&id).await.2, "g2");
    assert_eq!(w.block_row(&org).await.2, "org");
    assert_eq!(w.block_row(&theirs).await.0, 1);
    assert_eq!(w.block_row(&elsewhere).await.0, 1);
}

/// Criterion 3: content over the current cap is refused; with the cap raised
/// in the same mask it succeeds and the owner's capped bytes rise.
#[tokio::test]
async fn content_over_the_cap_is_refused_and_a_raised_cap_admits_it() {
    let w = World::fresh("block_db_update_cap").await;
    let id = w.create(s1(), "gotchas", 2048, "g1").await;
    let big = "x".repeat(2049);

    let err = w
        .try_update(update_req(&id, 1, &big))
        .await
        .expect_err("2,049 bytes over 2,048");
    assert_eq!(err.code(), Code::InvalidArgument, "{err:?}");
    assert_eq!(w.block_row(&id).await, (1, 2048, "g1".into(), false));

    let before = w.owner_row(USER, U1, P_A).await.expect("owner").1;
    let mut both = update_req(&id, 1, &big);
    both.mask = mask(&["content", "byte_cap"]);
    both.byte_cap = 4096;
    let meta = w.try_update(both).await.expect("raised cap");
    assert_eq!(meta.version, 2);
    assert_eq!(w.block_row(&id).await, (2, 4096, big.clone(), false));
    let after = w.owner_row(USER, U1, P_A).await.expect("owner").1;
    assert_eq!(after, before + 2048);
}

/// A cap below the stored content, a cap over 8,192, and content over a new
/// cap named in the same mask are refused; 0 means 2,048 (ADR-1689).
#[tokio::test]
async fn cap_bounds_are_refused_and_zero_means_the_default() {
    let w = World::fresh("block_db_update_cap_bounds").await;
    let id = w.create(s1(), "gotchas", 4096, &"y".repeat(3000)).await;

    let err = w
        .try_update(cap_req(&id, 1, 2048))
        .await
        .expect_err("the content is 3,000 bytes");
    assert_eq!(err.code(), Code::InvalidArgument, "{err:?}");
    assert_eq!(w.owner_row(USER, U1, P_A).await, Some((1, 4096)));

    let err = w
        .try_update(cap_req(&id, 1, 8193))
        .await
        .expect_err("over 8,192");
    assert_eq!(err.code(), Code::InvalidArgument, "{err:?}");

    let mut both = update_req(&id, 1, &"z".repeat(1025));
    both.mask = mask(&["content", "byte_cap"]);
    both.byte_cap = 1024;
    let err = w.try_update(both).await.expect_err("over the new cap");
    assert_eq!(err.code(), Code::InvalidArgument, "{err:?}");
    assert_eq!(w.block_row(&id).await.0, 1);

    let shrunk = w.create(s1(), "small", 8192, "s").await;
    w.try_update(cap_req(&shrunk, 1, 0))
        .await
        .expect("0 is 2,048");
    assert_eq!(w.block_row(&shrunk).await.1, 2048);
    assert_eq!(w.owner_row(USER, U1, P_A).await, Some((2, 4096 + 2048)));
}

/// Criterion 5: `name` is not a mask path; an empty or absent mask is refused.
#[tokio::test]
async fn a_name_path_or_an_empty_mask_is_refused() {
    let w = World::fresh("block_db_update_mask").await;
    let id = w.create(s1(), "gotchas", 0, "g1").await;
    for (label, m) in [
        ("name", mask(&["name"])),
        ("empty", mask(&[])),
        ("absent", None),
        ("level", mask(&["content", "level"])),
    ] {
        let mut req = update_req(&id, 1, "g2");
        req.mask = m;
        let err = w.try_update(req).await.expect_err(label);
        assert_eq!(err.code(), Code::InvalidArgument, "{label}: {err:?}");
    }
    assert_eq!(w.block_row(&id).await.0, 1);
}

/// Criterion 8: a cap change whose CAS misses after the owner row was locked
/// rolls back; `block_owner` is unchanged, and an owner row the transaction
/// created for the lock is gone.
#[tokio::test]
async fn a_cap_change_that_misses_rolls_back_the_owner_row() {
    let w = World::fresh("block_db_update_rollback").await;
    let id = w.create(s1(), "gotchas", 2048, "g1").await;
    w.try_update(update_req(&id, 1, "g2")).await.expect("v2");

    let err = w
        .try_update(cap_req(&id, 1, 4096))
        .await
        .expect_err("stale version");
    assert_eq!(err.code(), Code::FailedPrecondition, "{err:?}");
    assert_eq!(w.owner_row(USER, U1, P_A).await, Some((1, 2048)));
    assert_eq!(w.block_row(&id).await, (2, 2048, "g2".into(), false));

    // u2 has no owner row in acme/a; its refused cap change leaves none.
    let mut theirs = cap_req(&id, 2, 4096);
    theirs.scope = Some(scope_of(U2, P_A, &[]));
    let err = w.try_update(theirs).await.expect_err("not u2's row");
    assert_eq!(err.code(), Code::FailedPrecondition, "{err:?}");
    assert_eq!(w.owner_row(USER, U2, P_A).await, None);
    assert_eq!(w.owner_row(USER, U1, P_A).await, Some((1, 2048)));
}

/// A request with no scope, an over-long key or a malformed fingerprint is
/// refused before any connection.
#[tokio::test]
async fn malformed_requests_are_invalid_argument() {
    let w = World::fresh("block_db_update_malformed").await;
    let id = w.create(s1(), "gotchas", 0, "g1").await;
    let mut no_scope = update_req(&id, 1, "g2");
    no_scope.scope = None;
    let err = w.try_update(no_scope).await.expect_err("no scope");
    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(err.message().contains("scope"), "{}", err.message());

    let mut long = update_req(&id, 1, "g2");
    long.idempotency = key(&"k".repeat(256));
    assert_eq!(
        w.try_update(long).await.expect_err("256").code(),
        Code::InvalidArgument
    );
    assert_eq!(w.block_row(&id).await.0, 1);
}
