//! `GetBlock` (B3): the read reach of The ladder (9), with a USER row bound to
//! its project (ADR-1688; BQ11 under (a)).

mod support;

use support::*;
use tonic::Code;

#[tokio::test]
async fn a_user_block_is_not_found_from_another_project_or_user() {
    let w = World::fresh("block_db_read_user").await;
    let id = w.create(s1(), "gotchas", 0, "g1").await;

    let err = w.get(s1_in(P_B), &id).await.expect_err("acme/b");
    assert_eq!(err.code(), Code::NotFound, "{err:?}");
    let err = w
        .get(scope_of(U2, P_A, &["t1", "t2"]), &id)
        .await
        .expect_err("u2");
    assert_eq!(err.code(), Code::NotFound, "{err:?}");

    assert_eq!(w.get(s1(), &id).await.expect("owner").content, "g1");
}

#[tokio::test]
async fn governed_rows_are_read_by_their_reach() {
    let w = World::fresh("block_db_read_governed").await;
    let team = w.seed(TEAM, "t1", "tr", "team").await;
    let other = w.seed(TEAM, "t9", "tr9", "team9").await;
    let org = w.seed(ORG, "", "or", "org").await;
    let system = w.seed(SYSTEM, "", "sy", "sys").await;

    let got = w.get(s1(), &team).await.expect("t1 is the caller's");
    assert_eq!(got.level, TEAM);
    assert_eq!(got.meta.as_ref().expect("meta").team_id, "t1");
    assert_eq!(w.get(s1(), &org).await.expect("org").level, ORG);
    assert_eq!(w.get(s1(), &system).await.expect("system").level, SYSTEM);
    let err = w.get(s1(), &other).await.expect_err("t9 is not");
    assert_eq!(err.code(), Code::NotFound);

    w.soft_delete(&org).await;
    let err = w.get(s1(), &org).await.expect_err("deleted");
    assert_eq!(err.code(), Code::NotFound);
}

#[tokio::test]
async fn an_unknown_id_is_not_found() {
    let w = World::fresh("block_db_read_unknown").await;
    let err = w
        .get(s1(), "yadgar:block:00000000-0000-7000-8000-000000000000")
        .await
        .expect_err("no row");
    assert_eq!(err.code(), Code::NotFound);
}
