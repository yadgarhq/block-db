//! `CreateBlock` (B3): the row it writes, the name and size bounds, the live
//! name, and BQ12's refusal of a name a governed row holds.

mod support;

use support::*;
use tonic::Code;

#[tokio::test]
async fn a_create_writes_a_private_user_row_with_the_default_cap() {
    let w = World::fresh("block_db_create_default").await;
    let meta = w
        .try_create(create_req(s1(), "gotchas", 0, "g1"))
        .await
        .expect("create")
        .meta
        .expect("meta");

    let urn = regex_like_urn(&meta.id);
    assert!(urn, "id {:?} is not yadgar:block:<uuid>", meta.id);
    assert_eq!(meta.version, 1);
    assert_eq!(meta.owner_user_id, U1);
    assert_eq!(meta.visibility, 1, "VISIBILITY_PRIVATE");
    assert_eq!(meta.project_id, P_A);

    let block = w.get(s1(), &meta.id).await.expect("get");
    assert_eq!(block.level, USER);
    assert_eq!(block.byte_cap, 2048);
    assert_eq!(block.content, "g1");
    assert_eq!(block.name, "gotchas");
    assert_eq!(block.content_sha256.len(), 32);
}

/// `^yadgar:block:[0-9a-f-]{36}$`, without a regex crate.
fn regex_like_urn(id: &str) -> bool {
    id.strip_prefix("yadgar:block:").is_some_and(|rest| {
        rest.len() == 36
            && rest
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b) || b == b'-')
    })
}

#[tokio::test]
async fn a_second_live_name_is_already_exists_naming_the_first_urn() {
    let w = World::fresh("block_db_create_duplicate").await;
    let first = w.create(s1(), "gotchas", 0, "g1").await;

    let err = w
        .try_create(create_req(s1(), "gotchas", 0, "g2"))
        .await
        .expect_err("a live name");
    assert_eq!(err.code(), Code::AlreadyExists, "{err:?}");
    assert!(err.message().contains(&first), "{}", err.message());
    assert_eq!(w.live_count(USER, U1, P_A).await, 1);

    // Another project of the same owner is another owner key (ADR-1688).
    w.create(s1_in(P_B), "gotchas", 0, "g3").await;
    assert_eq!(w.live_count(USER, U1, P_B).await, 1);
}

#[tokio::test]
async fn names_caps_and_content_out_of_bounds_are_invalid_argument() {
    let w = World::fresh("block_db_create_bounds").await;
    let long = "a".repeat(65);
    for name in ["Gotchas", "9x", "-a", "a b", "", long.as_str()] {
        let err = w
            .try_create(create_req(s1(), name, 0, "x"))
            .await
            .expect_err(name);
        assert_eq!(err.code(), Code::InvalidArgument, "{name:?}: {err:?}");
    }
    let err = w
        .try_create(create_req(s1(), "big", 8193, "x"))
        .await
        .expect_err("byte_cap 8193");
    assert_eq!(err.code(), Code::InvalidArgument, "{err:?}");
    let over = "x".repeat(2049);
    let err = w
        .try_create(create_req(s1(), "over", 0, &over))
        .await
        .expect_err("2049 bytes under the default cap");
    assert_eq!(err.code(), Code::InvalidArgument, "{err:?}");
    // A multi-byte character counts in bytes, not characters.
    let err = w
        .try_create(create_req(s1(), "wide", 3, "üü"))
        .await
        .expect_err("4 bytes over a cap of 3");
    assert_eq!(err.code(), Code::InvalidArgument, "{err:?}");
    assert_eq!(w.row_count().await, 0, "no refused create wrote a row");
    assert_eq!(w.owner_row(USER, U1, P_A).await, None);

    w.create(s1(), "full", 0, &"x".repeat(2048)).await;
    w.create(s1(), "capture-routing", 1, "").await;
    w.create(s1(), "a-b", 1, "").await;
    w.create(s1(), "a_b", 1, "").await;
    w.create(s1(), &"a".repeat(64), 1, "").await;
}

#[tokio::test]
async fn a_soft_deleted_name_is_free_again() {
    let w = World::fresh("block_db_create_live_name").await;
    let first = w.create(s1(), "rules", 0, "old").await;
    w.soft_delete(&first).await;
    let second = w.create(s1(), "rules", 0, "new").await;
    assert_ne!(first, second);
    assert_eq!(w.live_count(USER, U1, P_A).await, 1);
}

/// BQ12, decided (seeds OR4 (c)): a name a live SYSTEM, ORG or caller's TEAM
/// row holds is refused `ALREADY_EXISTS`, naming that row's URN.
#[tokio::test]
async fn a_name_a_governed_row_holds_is_already_exists_naming_it() {
    let w = World::fresh("block_db_create_governed").await;
    let org = w.seed(ORG, "", "rules", "org rules").await;

    let err = w
        .try_create(create_req(s1(), "rules", 0, "mine"))
        .await
        .expect_err("ORG holds rules");
    assert_eq!(err.code(), Code::AlreadyExists, "{err:?}");
    assert!(err.message().contains(&org), "{}", err.message());
    assert_eq!(w.live_count(USER, U1, P_A).await, 0, "no USER row written");
    assert_eq!(
        w.owner_row(USER, U1, P_A).await,
        None,
        "the refusal rolled the owner row back"
    );

    let resolved = w.resolve(s1()).await.expect("resolve");
    let rules: Vec<_> = resolved
        .blocks
        .iter()
        .filter(|b| b.name == "rules")
        .collect();
    assert_eq!(rules.len(), 1);
    assert_eq!(rules[0].meta.as_ref().expect("meta").id, org);

    let system = w.seed(SYSTEM, "", "sys", "s").await;
    let err = w
        .try_create(create_req(s1(), "sys", 0, "mine"))
        .await
        .expect_err("SYSTEM holds sys");
    assert_eq!(err.code(), Code::AlreadyExists);
    assert!(err.message().contains(&system), "{}", err.message());

    let team = w.seed(TEAM, "t2", "teamed", "t").await;
    let err = w
        .try_create(create_req(s1(), "teamed", 0, "mine"))
        .await
        .expect_err("the caller's team t2 holds teamed");
    assert_eq!(err.code(), Code::AlreadyExists);
    assert!(err.message().contains(&team), "{}", err.message());

    // A team the caller is not in governs nothing for this caller.
    w.seed(TEAM, "t9", "elsewhere", "t").await;
    w.create(s1(), "elsewhere", 0, "mine").await;

    // A soft-deleted governed row holds nothing.
    let gone = w.seed(ORG, "", "retired", "o").await;
    w.soft_delete(&gone).await;
    w.create(s1(), "retired", 0, "mine").await;

    // A caller with no teams: the TEAM arm is left out, never `IN ()`.
    w.create(scope_of(U1, P_A, &[]), "teamless", 0, "x").await;
}
