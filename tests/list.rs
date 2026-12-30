//! `ListBlocks` (ADR-1692): the caller's own USER rows in every project, the
//! TEAM rows of `Scope.team_ids`, the ORG and SYSTEM rows; `shadowed` judged
//! by name alone; keyset pages with no content.

mod support;

use support::*;
use tonic::Code;
use yadgar_block_db::pb::yadgar::block::v1::BlockSummary;

fn find<'a>(rows: &'a [BlockSummary], name: &str, level: i32) -> &'a BlockSummary {
    rows.iter()
        .find(|r| r.name == name && r.level == level)
        .unwrap_or_else(|| panic!("no {} {name:?} in {rows:?}", level_name(level)))
}

#[tokio::test]
async fn the_read_predicate_is_adr_1692s() {
    let w = World::fresh("block_db_list_predicate").await;
    w.create(s1(), "p", 0, "p").await;
    w.create(s1_in(P_B), "q", 0, "q").await;
    w.create(scope_of(U2, P_A, &["t1"]), "u2s", 0, "x").await;
    w.seed(TEAM, "t1", "r", "r").await;
    w.seed(TEAM, "t9", "s", "s").await;
    w.seed(ORG, "", "o", "o").await;
    w.seed(SYSTEM, "", "y", "y").await;
    let gone = w.seed(ORG, "", "z", "z").await;
    w.soft_delete(&gone).await;

    let rows = w.list_all(s1()).await;
    let names: Vec<&str> = rows.iter().map(|r| r.name.as_str()).collect();
    assert_eq!(names, ["o", "p", "q", "r", "y"]);
    assert_eq!(find(&rows, "p", USER).project, P_A);
    assert_eq!(find(&rows, "q", USER).project, P_B);
    for (name, level) in [("o", ORG), ("r", TEAM), ("y", SYSTEM)] {
        assert_eq!(find(&rows, name, level).project, "", "{name}");
    }

    // The level filter.
    let users = w.list(s1(), USER, 0, "").await.expect("USER only");
    let names: Vec<&str> = users.blocks.iter().map(|r| r.name.as_str()).collect();
    assert_eq!(names, ["p", "q"]);
    let err = w.list(s1(), 9, 0, "").await.expect_err("no level 9");
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn shadowed_is_judged_by_name_in_the_callers_reach() {
    let w = World::fresh("block_db_list_shadowed").await;
    w.create(s1_in(P_B), "rules", 0, "mine").await;
    w.create(s1(), "solo", 0, "solo").await;
    w.seed(TEAM, "t1", "rules", "team").await;

    let rows = w.list_all(s1()).await;
    assert!(find(&rows, "rules", USER).shadowed, "TEAM t1 holds rules");
    assert!(!find(&rows, "rules", TEAM).shadowed);
    assert!(!find(&rows, "solo", USER).shadowed);

    // A USER-only page still reports it: `shadowed` does not come from the page.
    let users = w.list(s1(), USER, 0, "").await.expect("USER only");
    let rules = users
        .blocks
        .iter()
        .find(|r| r.name == "rules")
        .expect("rules");
    assert!(rules.shadowed);

    let rows = w.list_all(scope_of(U1, P_A, &["t3"])).await;
    assert!(
        !find(&rows, "rules", USER).shadowed,
        "t1's row is out of reach for a member of t3 only"
    );
}

#[tokio::test]
async fn pages_follow_the_keyset_and_carry_no_content() {
    let w = World::fresh("block_db_list_pages").await;
    for name in ["a", "b", "c"] {
        w.create(s1(), name, 0, "some content").await;
    }
    let first = w.list(s1(), 0, 2, "").await.expect("page 1");
    assert_eq!(first.blocks.len(), 2);
    assert!(!first.next_page_token.is_empty());
    let second = w
        .list(s1(), 0, 2, &first.next_page_token)
        .await
        .expect("page 2");
    assert_eq!(second.blocks.len(), 1);
    assert_eq!(second.blocks[0].name, "c");
    assert!(second.next_page_token.is_empty());
    for r in first.blocks.iter().chain(&second.blocks) {
        assert_eq!(r.content_bytes, 12, "{}", r.name);
        assert!(r.updated_at.is_some(), "{}", r.name);
        assert_eq!(r.version, 1);
    }

    let err = w
        .list(s1(), 0, 2, "not a token")
        .await
        .expect_err("a forged token");
    assert_eq!(err.code(), Code::InvalidArgument);
    let err = w.list(s1(), 0, -1, "").await.expect_err("negative");
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn page_size_zero_is_50_and_over_500_is_500() {
    let w = World::fresh("block_db_list_page_size").await;
    // ORG rows by SQL: no RPC budget applies to a seed.
    sqlx::query(
        "INSERT INTO block (id, project_id, owner_user_id, team_id, visibility, created_by,
                            updated_by, level, owner_key, project_key, name, byte_cap, content,
                            content_bytes, content_sha256, origin, seed_key)
         WITH RECURSIVE n (i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 510)
         SELECT CONCAT('yadgar:block:00000000-0000-5000-8000-', LPAD(i, 12, '0')), '', ?, '',
                3, ?, ?, 2, '', '', CONCAT('n', LPAD(i, 4, '0')), 1, '', 0,
                UNHEX(SHA2('', 256)), 3, CONCAT('governed/org/n', LPAD(i, 4, '0'))
           FROM n",
    )
    .bind(yadgar_store::SYSTEM_USER_ID)
    .bind(yadgar_store::SYSTEM_USER_ID)
    .bind(yadgar_store::SYSTEM_USER_ID)
    .execute(&w.pool)
    .await
    .expect("510 ORG rows");

    let page = w.list(s1(), 0, 0, "").await.expect("default");
    assert_eq!(page.blocks.len(), 50);
    let page = w.list(s1(), 0, 1000, "").await.expect("over the maximum");
    assert_eq!(page.blocks.len(), 500);
    assert!(!page.next_page_token.is_empty());
    assert_eq!(w.list_all(s1()).await.len(), 510);
}
