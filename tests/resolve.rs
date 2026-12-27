//! `ResolveBlocks` (B3): one winner per name by ADR-1618's order, `ambiguous`
//! for two teams (ADR-1691), USER rows per project (ADR-1688), ordered by
//! level and then by name.

mod support;

use support::*;
use yadgar_block_db::pb::yadgar::block::v1::{Block, ResolveBlocksResponse};

fn named<'a>(r: &'a ResolveBlocksResponse, name: &str) -> Vec<&'a Block> {
    r.blocks.iter().filter(|b| b.name == name).collect()
}

fn id(b: &Block) -> &str {
    &b.meta.as_ref().expect("meta").id
}

#[tokio::test]
async fn system_then_org_then_team_then_user() {
    let w = World::fresh("block_db_resolve_order").await;
    let system = w.seed(SYSTEM, "", "rules", "s").await;
    let org = w.seed(ORG, "", "rules", "o").await;
    let team = w.seed(TEAM, "t1", "rules", "t").await;
    // The governed rows hold `rules`, so BQ12 refuses a USER create now. The
    // seeds are hidden for the create and come back after it: a governed row
    // that arrives after the create still shadows the USER row.
    sqlx::query("UPDATE block SET deleted_at = NOW(6) WHERE id IN (?, ?, ?)")
        .bind(&system)
        .bind(&org)
        .bind(&team)
        .execute(&w.pool)
        .await
        .expect("hide the seeds");
    let user = w.create(s1(), "rules", 0, "u").await;
    sqlx::query("UPDATE block SET deleted_at = NULL WHERE id IN (?, ?, ?)")
        .bind(&system)
        .bind(&org)
        .bind(&team)
        .execute(&w.pool)
        .await
        .expect("the seeds arrive after the create");

    let expect = [
        (&system, "SYSTEM"),
        (&org, "ORG"),
        (&team, "TEAM"),
        (&user, "USER"),
    ];
    for (n, (winner, level)) in expect.iter().enumerate() {
        let r = w.resolve(s1()).await.expect("resolve");
        let rules = named(&r, "rules");
        assert_eq!(rules.len(), 1, "step {n}: one `rules`");
        assert_eq!(
            id(rules[0]),
            winner.as_str(),
            "step {n}: the {level} row wins"
        );
        if n < 3 {
            w.soft_delete(winner).await;
        }
    }
}

#[tokio::test]
async fn a_user_block_resolves_only_in_its_project() {
    let w = World::fresh("block_db_resolve_project").await;
    w.create(s1_in(P_B), "rules", 0, "b").await;
    let org = w.seed(ORG, "", "rules", "o").await;

    let r = w.resolve(s1()).await.expect("resolve");
    let rules = named(&r, "rules");
    assert_eq!(rules.len(), 1);
    assert_eq!(id(rules[0]), org);

    w.soft_delete(&org).await;
    let r = w.resolve(s1()).await.expect("resolve");
    assert!(
        named(&r, "rules").is_empty(),
        "no project rollup (ADR-1688)"
    );
}

#[tokio::test]
async fn two_teams_one_name_is_ambiguous_until_org_holds_it() {
    let w = World::fresh("block_db_resolve_ambiguous").await;
    let user = w.create(s1(), "x", 0, "u").await;
    w.seed(TEAM, "t2", "x", "two").await;
    w.seed(TEAM, "t1", "x", "one").await;
    assert!(!user.is_empty());

    let r = w.resolve(s1()).await.expect("resolve");
    assert!(named(&r, "x").is_empty(), "a USER row never beats TEAM");
    assert_eq!(r.ambiguous.len(), 1);
    assert_eq!(r.ambiguous[0].name, "x");
    assert_eq!(r.ambiguous[0].team_ids, ["t1", "t2"]);

    let org = w.seed(ORG, "", "x", "org").await;
    let r = w.resolve(s1()).await.expect("resolve");
    let x = named(&r, "x");
    assert_eq!(x.len(), 1);
    assert_eq!(id(x[0]), org);
    assert!(r.ambiguous.is_empty());
}

#[tokio::test]
async fn the_set_is_ordered_by_level_then_name_with_whole_content() {
    let w = World::fresh("block_db_resolve_sorted").await;
    w.create(s1(), "b", 0, "content of b").await;
    w.create(s1(), "a", 0, "content of a").await;
    w.seed(ORG, "", "e", "content of e").await;
    w.seed(SYSTEM, "", "c", "content of c").await;
    w.seed(TEAM, "t9", "d", "content of d").await;

    let r = w.resolve(s1()).await.expect("resolve");
    let got: Vec<(&str, i32, &str)> = r
        .blocks
        .iter()
        .map(|b| (b.name.as_str(), b.level, b.content.as_str()))
        .collect();
    assert_eq!(
        got,
        [
            ("c", SYSTEM, "content of c"),
            ("e", ORG, "content of e"),
            ("a", USER, "content of a"),
            ("b", USER, "content of b"),
        ]
    );
    assert!(r.ambiguous.is_empty());
    for b in &r.blocks {
        assert_eq!(b.content_sha256.len(), 32, "{}", b.name);
        assert_eq!(b.byte_cap, 2048);
    }
}

#[tokio::test]
async fn another_users_blocks_never_resolve() {
    let w = World::fresh("block_db_resolve_other_user").await;
    w.create(scope_of(U2, P_A, &["t1"]), "theirs", 0, "u2")
        .await;
    let r = w.resolve(s1()).await.expect("resolve");
    assert!(r.blocks.is_empty(), "{:?}", r.blocks);
}
