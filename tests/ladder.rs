//! The ADR-1618 ladder over seeded rows (seeds SD-B2, criteria 9, 10 and 15),
//! on `ResolveBlocks`, `ListBlocks` and `GetBlock`.
//!
//! LEVEL 1 HOLDS TWO ORIGINS: a SYSTEM row (final) and a STARTER row (ranked
//! below every other row of its name). Every read path splits it by `origin`:
//! the resolution, the create's name claim, `shadowed` and `shadowed_by`.
//!
//! The seeded rows come from `SyncBlocks`; the USER rows that share a governed
//! name are inserted by SQL, as the criterion says, because a create of a
//! governed name is refused.

mod support;

use support::*;
use tonic::Code;
use yadgar_block_db::pb::yadgar::block::v1::{Block, BlockSummary};

const UNSPECIFIED: i32 = 0;

fn by_name<'a>(blocks: &'a [Block], name: &str) -> &'a Block {
    blocks
        .iter()
        .find(|b| b.name == name)
        .unwrap_or_else(|| panic!("{name} is not resolved: {blocks:?}"))
}

fn id(b: &Block) -> &str {
    &b.meta.as_ref().expect("meta").id
}

fn summary<'a>(rows: &'a [BlockSummary], row_id: &str) -> &'a BlockSummary {
    rows.iter()
        .find(|r| r.id == row_id)
        .unwrap_or_else(|| panic!("{row_id} is not listed: {rows:?}"))
}

/// The criterion 9 world: SYSTEM `capture-routing`, ORG `org-rules`,
/// TEAM(`backend`) `team-rules`, STARTER `style`, and USER rows of `u1` named
/// `capture-routing`, `team-rules` and `style`. Returns the three USER ids.
async fn criterion_9(w: &World) -> [String; 3] {
    w.sync(sync_req(
        SYSTEM_ORIGIN,
        vec![bc("system/capture-routing")],
        true,
    ))
    .await
    .expect("system");
    w.sync(sync_req(
        GOVERNED,
        vec![
            bc("governed/org/org-rules"),
            bc("governed/team:backend/team-rules"),
        ],
        false,
    ))
    .await
    .expect("governed");
    w.sync(sync_req(STARTER, vec![bc("starter/style")], false))
        .await
        .expect("starter");
    [
        w.user_row("u1", P_A, "capture-routing", "mine").await,
        w.user_row("u1", P_A, "team-rules", "mine").await,
        w.user_row("u1", P_A, "style", "mine").await,
    ]
}

/// Criterion 9: SYSTEM beats USER, TEAM beats USER, USER beats STARTER; the
/// beaten USER rows are listed with `shadowed_by`.
#[tokio::test]
async fn the_ladder_resolves_system_team_and_the_user_overlay() {
    let w = World::fresh("block_db_ladder_criterion_9").await;
    let [user_cr, user_tr, user_style] = criterion_9(&w).await;

    let r = w.resolve(u1()).await.expect("resolve");
    assert!(r.ambiguous.is_empty(), "{:?}", r.ambiguous);
    assert_eq!(
        id(by_name(&r.blocks, "capture-routing")),
        seeded_id("system/capture-routing")
    );
    assert_eq!(
        id(by_name(&r.blocks, "team-rules")),
        seeded_id("governed/team:backend/team-rules")
    );
    assert_eq!(id(by_name(&r.blocks, "style")), user_style);
    assert_eq!(
        id(by_name(&r.blocks, "org-rules")),
        seeded_id("governed/org/org-rules")
    );
    assert_eq!(r.blocks.len(), 4, "{:?}", r.blocks);
    // Every resolved block carries its origin.
    assert_eq!(by_name(&r.blocks, "capture-routing").origin, 4);
    assert_eq!(by_name(&r.blocks, "team-rules").origin, 3);
    assert_eq!(by_name(&r.blocks, "style").origin, 1);

    let listed = w.list_all(u1()).await;
    for (row, level) in [(&user_cr, SYSTEM), (&user_tr, TEAM)] {
        let s = summary(&listed, row);
        assert_eq!(s.shadowed_by, level, "{s:?}");
        assert!(s.shadowed, "{s:?}");
    }
    let style = summary(&listed, &user_style);
    assert_eq!(style.shadowed_by, UNSPECIFIED, "an overlay is not shadowed");
    assert!(!style.shadowed);
    // THE INVARIANT on every row: shadowed == (shadowed_by != UNSPECIFIED),
    // and no row that is not USER is shadowed.
    for s in &listed {
        assert_eq!(s.shadowed, s.shadowed_by != UNSPECIFIED, "{s:?}");
        if s.level != USER {
            assert_eq!(s.shadowed_by, UNSPECIFIED, "{s:?}");
        }
    }

    // GetBlock derives shadowed_by too, and carries origin.
    let got = w.get(u1(), &user_cr).await.expect("get");
    assert_eq!((got.origin, got.shadowed_by), (1, SYSTEM));
    let got = w.get(u1(), &user_style).await.expect("get");
    assert_eq!((got.origin, got.shadowed_by), (1, UNSPECIFIED));
    let got = w
        .get(u1(), &seeded_id("starter/style"))
        .await
        .expect("get the starter row");
    assert_eq!(
        (got.origin, got.level, got.shadowed_by),
        (2, SYSTEM, UNSPECIFIED)
    );

    // The starter overlay resolves for its owner only: u2 gets the STARTER row,
    // and does not get the TEAM row of a team it is not in.
    let r = w.resolve(u2()).await.expect("resolve as u2");
    assert_eq!(id(by_name(&r.blocks, "style")), seeded_id("starter/style"));
    assert!(
        r.blocks.iter().all(|b| b.name != "team-rules"),
        "{:?}",
        r.blocks
    );
}

/// yaadgaar 1415: a listed row carries its stored `origin`, so a SYSTEM row
/// and a STARTER row (both level 1) are told apart in a listing.
#[tokio::test]
async fn a_listing_carries_the_origin_of_every_row() {
    let w = World::fresh("block_db_ladder_list_origin").await;
    let [user_cr, _, _] = criterion_9(&w).await;
    let listed = w.list_all(u1()).await;
    let system = summary(&listed, &seeded_id("system/capture-routing"));
    let starter = summary(&listed, &seeded_id("starter/style"));
    let governed = summary(&listed, &seeded_id("governed/team:backend/team-rules"));
    let user = summary(&listed, &user_cr);
    assert_eq!((system.level, system.origin), (SYSTEM, 4), "{system:?}");
    assert_eq!((starter.level, starter.origin), (SYSTEM, 2), "{starter:?}");
    assert_eq!((governed.level, governed.origin), (TEAM, 3), "{governed:?}");
    assert_eq!(user.origin, 1, "{user:?}");
    assert_eq!(
        system.level, starter.level,
        "level alone cannot tell them apart"
    );
}

/// `shadowed_by` takes the highest rank, the LOWEST level number: ORG (2) over
/// TEAM (3), and SYSTEM (1) over both. Rule 4 (two teams) reports TEAM.
#[tokio::test]
async fn shadowed_by_names_the_highest_ranked_governed_level() {
    let w = World::fresh("block_db_ladder_shadowed_by").await;
    // ORG and TEAM of one name cannot come from one GOVERNED sync (The lock,
    // 7), so these governed rows are inserted by SQL.
    w.seed(ORG, "", "x", "o").await;
    w.seed(TEAM, BACKEND, "x", "t").await;
    w.seed(TEAM, BACKEND, "y", "t").await;
    w.seed(SYSTEM, "", "y", "s").await;
    w.seed(TEAM, BACKEND, "z", "t").await;
    w.seed(TEAM, FRONTEND, "z", "t").await;
    let x = w.user_row("u1", P_A, "x", "mine").await;
    let y = w.user_row("u1", P_A, "y", "mine").await;
    let z = w.user_row("u1", P_A, "z", "mine").await;
    let listed = w.list_all(u1_both()).await;
    assert_eq!(summary(&listed, &x).shadowed_by, ORG);
    assert_eq!(summary(&listed, &y).shadowed_by, SYSTEM);
    assert_eq!(
        summary(&listed, &z).shadowed_by,
        TEAM,
        "rule 4 reports TEAM"
    );
    assert_eq!(w.get(u1_both(), &x).await.expect("get").shadowed_by, ORG);
}

/// Criterion 10 (ADR-1691, read as C16 states): two of the caller's teams
/// hold `rules`, no SYSTEM or ORG row does, so `rules` is left out and listed
/// as ambiguous with both team ids; every other block is returned.
#[tokio::test]
async fn two_teams_leave_the_name_out_and_list_it_as_ambiguous() {
    let w = World::fresh("block_db_ladder_ambiguous").await;
    w.sync(sync_req(
        GOVERNED,
        vec![
            bc("governed/team:frontend/rules"),
            bc("governed/team:backend/rules"),
            bc("governed/org/other"),
        ],
        false,
    ))
    .await
    .expect("governed");
    w.sync(sync_req(
        STARTER,
        vec![bc("starter/rules"), bc("starter/style")],
        false,
    ))
    .await
    .expect("starter");
    w.user_row("u1", P_A, "rules", "mine").await;

    let r = w.resolve(u1_both()).await.expect("resolve");
    assert!(r.blocks.iter().all(|b| b.name != "rules"), "{:?}", r.blocks);
    assert_eq!(r.ambiguous.len(), 1, "{:?}", r.ambiguous);
    assert_eq!(r.ambiguous[0].name, "rules");
    assert_eq!(r.ambiguous[0].team_ids, [BACKEND, FRONTEND]);
    let names: Vec<&str> = r.blocks.iter().map(|b| b.name.as_str()).collect();
    assert_eq!(names, ["other", "style"], "every other block, STARTER last");
}

/// Criterion 15: a SYSTEM and a STARTER `capture-routing` both stand (the
/// unique key includes `origin`), and the read returns the SYSTEM row.
#[tokio::test]
async fn a_system_and_a_starter_row_of_one_name_both_live_and_system_resolves() {
    let w = World::fresh("block_db_ladder_system_starter").await;
    w.sync(sync_req(
        SYSTEM_ORIGIN,
        vec![bc("system/capture-routing")],
        true,
    ))
    .await
    .expect("system");
    w.sync(sync_req(
        STARTER,
        vec![bc("starter/capture-routing")],
        false,
    ))
    .await
    .expect("a STARTER row of the SYSTEM row's name");
    let live: Vec<_> = w
        .stored()
        .await
        .into_iter()
        .filter(|s| !s.deleted)
        .collect();
    assert_eq!(live.len(), 2, "{live:?}");
    assert!(live
        .iter()
        .all(|s| s.level == 1 && s.name == "capture-routing"));
    let r = w.resolve(u2()).await.expect("resolve");
    assert_eq!(r.blocks.len(), 1, "{:?}", r.blocks);
    assert_eq!(id(&r.blocks[0]), seeded_id("system/capture-routing"));
    assert_eq!(w.list_all(u2()).await.len(), 2, "both are listed");
}

/// The create's name claim splits level 1 by origin too: a STARTER name is
/// free to overlay, a SYSTEM name is `ALREADY_EXISTS` naming the SYSTEM row,
/// even with a STARTER row of the same name beside it.
#[tokio::test]
async fn a_create_overlays_a_starter_name_and_is_refused_a_system_name() {
    let w = World::fresh("block_db_ladder_create").await;
    w.sync(sync_req(
        STARTER,
        vec![bc("starter/style"), bc("starter/capture-routing")],
        false,
    ))
    .await
    .expect("starter");
    w.sync(sync_req(
        SYSTEM_ORIGIN,
        vec![bc("system/capture-routing")],
        true,
    ))
    .await
    .expect("system");
    let overlay = w.create(u1(), "style", 64, "mine").await;
    let r = w.resolve(u1()).await.expect("resolve");
    assert_eq!(id(by_name(&r.blocks, "style")), overlay);

    let err = w
        .try_create(create_req(u1(), "capture-routing", 64, "mine"))
        .await
        .expect_err("a SYSTEM name");
    assert_eq!(err.code(), Code::AlreadyExists, "{err:?}");
    assert!(
        err.message().contains(&seeded_id("system/capture-routing")),
        "{}",
        err.message()
    );
}

/// ADR-1623's `U0` owns every seeded row, and owning one gives no reach: `U0`
/// with no teams reads exactly what any user of no team reads, so no TEAM
/// row, while ORG, SYSTEM and STARTER rows are everyone's.
#[tokio::test]
async fn u0_with_no_team_reads_no_team_row() {
    let w = World::fresh("block_db_ladder_u0").await;
    w.sync(sync_req(
        GOVERNED,
        vec![bc("governed/team:backend/t"), bc("governed/org/o")],
        false,
    ))
    .await
    .expect("governed");
    w.sync(sync_req(STARTER, vec![bc("starter/s")], false))
        .await
        .expect("starter");
    // Every origin (the plan, SD-B2): the SYSTEM row too (yaadgaar 1417).
    w.sync(sync_req(SYSTEM_ORIGIN, vec![bc("system/sys")], true))
        .await
        .expect("system");
    let as_u0 = scope_of(U0, P_A, &[]);
    let listed: Vec<String> = w
        .list_all(as_u0.clone())
        .await
        .into_iter()
        .map(|s| s.id)
        .collect();
    let as_u2: Vec<String> = w.list_all(u2()).await.into_iter().map(|s| s.id).collect();
    assert_eq!(listed, as_u2);
    for key in ["system/sys", "starter/s", "governed/org/o"] {
        assert!(
            listed.contains(&seeded_id(key)),
            "{key} is everyone's: {listed:?}"
        );
    }
    w.get(as_u0.clone(), &seeded_id("system/sys"))
        .await
        .expect("a SYSTEM row is in U0's reach");
    assert!(
        !listed.contains(&seeded_id("governed/team:backend/t")),
        "{listed:?}"
    );
    let err = w
        .get(as_u0.clone(), &seeded_id("governed/team:backend/t"))
        .await
        .expect_err("not in reach");
    assert_eq!(err.code(), Code::NotFound);
    let r = w.resolve(as_u0).await.expect("resolve");
    assert!(r.blocks.iter().all(|b| b.level != TEAM), "{:?}", r.blocks);
    assert!(
        r.blocks.iter().any(|b| id(b) == seeded_id("system/sys")),
        "{:?}",
        r.blocks
    );
}
