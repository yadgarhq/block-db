//! `SyncBlocks` (seeds SD-B2): the whole set of one origin in one transaction.
//!
//! Criteria 1-7 and 11 of `plans/the-seeds-module.md` § SD-B2, and the
//! mutation cases agent-prompt-db's SD-AP2 review found its first pass
//! missed (yaadgaar 1412): the guard's denominator, a repeated reduced sync,
//! `differs` on every field.

mod support;

use support::*;
use tonic::Code;
use yadgar_block_db::write::EDIT_REFUSED;

fn names(n: usize, prefix: &str) -> Vec<String> {
    (0..n).map(|i| format!("{prefix}{i}")).collect()
}

/// Criterion 1: an empty store, a GOVERNED org and team block.
#[tokio::test]
async fn a_first_governed_sync_inserts_both_rows_owned_by_u0_at_their_seed_key_ids() {
    let w = World::fresh("block_db_sync_first").await;
    let r = w
        .sync(sync_req(
            GOVERNED,
            vec![
                bc("governed/org/rules"),
                bc("governed/team:backend/rules-api"),
            ],
            false,
        ))
        .await
        .expect("sync");
    assert_eq!(counts(&r), (2, 0, 0, 0, 0, 2));

    let org = w.stored_row(&seeded_id("governed/org/rules")).await;
    let team = w
        .stored_row(&seeded_id("governed/team:backend/rules-api"))
        .await;
    for (row, level, team_id, visibility) in [(&org, 2, "", 3), (&team, 3, BACKEND, 2)] {
        assert_eq!(row.origin, 3, "{row:?}");
        assert_eq!(row.level, level, "{row:?}");
        assert_eq!(row.project_id, "", "{row:?}");
        assert_eq!(row.project_key, "", "{row:?}");
        assert_eq!(row.owner_user_id, U0, "{row:?}");
        assert_eq!(row.created_by, U0, "{row:?}");
        assert_eq!(row.updated_by, U0, "{row:?}");
        assert_eq!(row.team_id, team_id, "{row:?}");
        assert_eq!(row.owner_key, team_id, "{row:?}");
        assert_eq!(row.visibility, visibility, "{row:?}");
        assert_eq!(row.version, 1, "{row:?}");
        assert!(!row.deleted, "{row:?}");
    }
    assert_eq!(org.seed_key.as_deref(), Some("governed/org/rules"));
    assert_eq!(org.name, "rules");
    assert_eq!(team.name, "rules-api");
    // The owner rows of the two owners, origin 3.
    assert_eq!(
        w.owner_rows().await,
        vec![
            (2, 3, String::new(), String::new(), 1, 64),
            (3, 3, BACKEND.to_string(), String::new(), 1, 64),
        ]
    );
}

/// Criterion 2: the same request again changes nothing and moves no version.
#[tokio::test]
async fn the_same_request_again_is_unchanged_and_moves_no_version() {
    let w = World::fresh("block_db_sync_again").await;
    let req = || {
        sync_req(
            GOVERNED,
            vec![
                bc("governed/org/rules"),
                bc("governed/team:backend/rules-api"),
            ],
            false,
        )
    };
    w.sync(req()).await.expect("first");
    let before = w.stored().await;
    let r = w.sync(req()).await.expect("second");
    assert_eq!(counts(&r), (0, 0, 0, 0, 2, 2));
    assert_eq!(w.stored().await, before);
}

/// `differs` covers every declared field the key does not spell: `byte_cap`
/// alone and `content` alone each update the row.
#[tokio::test]
async fn a_change_of_byte_cap_alone_or_content_alone_updates_the_row() {
    let w = World::fresh("block_db_sync_differs").await;
    w.sync(sync_req(
        GOVERNED,
        vec![b("governed/org/rules", 64, "c")],
        false,
    ))
    .await
    .expect("first");
    let id = seeded_id("governed/org/rules");

    let r = w
        .sync(sync_req(
            GOVERNED,
            vec![b("governed/org/rules", 65, "c")],
            false,
        ))
        .await
        .expect("cap");
    assert_eq!(counts(&r), (0, 1, 0, 0, 0, 1));
    let row = w.stored_row(&id).await;
    assert_eq!((row.version, row.byte_cap), (2, 65));

    let r = w
        .sync(sync_req(
            GOVERNED,
            vec![b("governed/org/rules", 65, "d")],
            false,
        ))
        .await
        .expect("content");
    assert_eq!(counts(&r), (0, 1, 0, 0, 0, 1));
    let row = w.stored_row(&id).await;
    assert_eq!((row.version, row.content.as_str()), (3, "d"));
    let sha: Vec<u8> = sqlx::query_scalar("SELECT content_sha256 FROM block WHERE id = ?")
        .bind(&id)
        .fetch_one(&w.pool)
        .await
        .expect("sha");
    use sha2::Digest as _;
    assert_eq!(sha, sha2::Sha256::digest(b"d").to_vec());
    assert_eq!(
        w.owner_rows().await,
        vec![(2, 3, String::new(), String::new(), 1, 65)],
        "the owner row follows the cap"
    );
}

/// Criterion 3: 11 ORG entries, or ORG caps summing to 16,385.
#[tokio::test]
async fn over_the_owner_budget_is_invalid_argument_and_writes_nothing() {
    let w = World::fresh("block_db_sync_budget").await;
    let eleven: Vec<_> = names(11, "b")
        .iter()
        .map(|n| bc(&format!("governed/org/{n}")))
        .collect();
    let caps = vec![
        b("governed/org/a", 8192, ""),
        b("governed/org/b", 8192, ""),
        b("governed/org/c", 1, ""),
    ];
    for (what, blocks) in [("11 blocks", eleven), ("16,385 bytes", caps)] {
        let err = w
            .sync(sync_req(GOVERNED, blocks, false))
            .await
            .expect_err(what);
        assert_eq!(err.code(), Code::InvalidArgument, "{what}: {err:?}");
        assert!(
            err.message().contains("owner budget"),
            "{what}: {}",
            err.message()
        );
    }
    assert!(w.stored().await.is_empty(), "nothing is written");
    assert!(w.owner_rows().await.is_empty(), "no owner row either");
    // The budget itself is admitted: 10 blocks, and 16,384 bytes.
    let ten: Vec<_> = names(10, "b")
        .iter()
        .map(|n| bc(&format!("governed/org/{n}")))
        .collect();
    w.sync(sync_req(GOVERNED, ten, false)).await.expect("ten");
    let w = World::fresh("block_db_sync_budget_bytes").await;
    w.sync(sync_req(
        GOVERNED,
        vec![b("governed/org/a", 8192, ""), b("governed/org/b", 8192, "")],
        false,
    ))
    .await
    .expect("16,384 bytes");
}

/// Criterion 4: SYSTEM and STARTER share level 1 and the empty keys, and each
/// has its own budget, because `block_owner`'s key includes `origin`.
#[tokio::test]
async fn system_and_starter_each_have_their_own_budget() {
    let w = World::fresh("block_db_sync_budget_origin").await;
    let system: Vec<_> = names(10, "s")
        .iter()
        .map(|n| bc(&format!("system/{n}")))
        .collect();
    w.sync(sync_req(SYSTEM_ORIGIN, system.clone(), true))
        .await
        .expect("10 SYSTEM");
    let starter: Vec<_> = names(10, "t")
        .iter()
        .map(|n| bc(&format!("starter/{n}")))
        .collect();
    let r = w
        .sync(sync_req(STARTER, starter, false))
        .await
        .expect("10 STARTER beside 10 SYSTEM");
    assert_eq!(counts(&r), (10, 0, 0, 0, 0, 10));
    assert_eq!(
        w.owner_rows().await,
        vec![
            (1, 2, String::new(), String::new(), 10, 640),
            (1, 4, String::new(), String::new(), 10, 640),
        ],
        "two owner rows at level 1, one per origin"
    );

    let mut eleven = system;
    eleven.push(bc("system/s10"));
    let before = w.stored().await;
    let err = w
        .sync(sync_req(SYSTEM_ORIGIN, eleven, true))
        .await
        .expect_err("an 11th SYSTEM block");
    assert_eq!(err.code(), Code::InvalidArgument, "{err:?}");
    assert!(err.message().contains("owner budget"), "{}", err.message());
    assert!(err.message().contains("system/s10"), "{}", err.message());
    assert_eq!(w.stored().await, before);
}

/// Criterion 5: a removed entry is soft-deleted; re-declared, it is restored
/// with the same id.
#[tokio::test]
async fn a_removed_entry_is_soft_deleted_and_a_redeclared_one_restored_with_its_id() {
    let w = World::fresh("block_db_sync_restore").await;
    let both = || vec![bc("governed/org/a"), bc("governed/org/b")];
    w.sync(sync_req(GOVERNED, both(), false))
        .await
        .expect("first");
    let id = seeded_id("governed/org/b");

    let r = w
        .sync(sync_req(GOVERNED, vec![bc("governed/org/a")], false))
        .await
        .expect("remove b");
    assert_eq!(counts(&r), (0, 0, 0, 1, 1, 1));
    let row = w.stored_row(&id).await;
    assert!(row.deleted);
    assert_eq!(row.version, 2);
    assert_eq!(
        w.owner_rows().await,
        vec![(2, 3, String::new(), String::new(), 1, 64)],
        "the owner row drops the removed block"
    );
    let gone = w
        .get(u2(), &id)
        .await
        .expect_err("a removed block is not read");
    assert_eq!(gone.code(), Code::NotFound);

    // A repeated reduced sync removes nothing more and moves no version.
    let r = w
        .sync(sync_req(GOVERNED, vec![bc("governed/org/a")], false))
        .await
        .expect("the same reduced set");
    assert_eq!(counts(&r), (0, 0, 0, 0, 1, 1));
    assert_eq!(w.stored_row(&id).await.version, 2);

    let r = w
        .sync(sync_req(GOVERNED, both(), false))
        .await
        .expect("restore");
    assert_eq!(counts(&r), (0, 0, 1, 0, 1, 2));
    let row = w.stored_row(&id).await;
    assert!(!row.deleted);
    assert_eq!(row.version, 3);
    assert_eq!(w.stored().await.len(), 2, "the same row, not a new one");
    assert_eq!(
        w.owner_rows().await,
        vec![(2, 3, String::new(), String::new(), 2, 128)]
    );
}

async fn four_live(name: &str) -> World {
    let w = World::fresh(name).await;
    let four: Vec<_> = ["a", "b", "c", "d"]
        .iter()
        .map(|n| bc(&format!("governed/org/{n}")))
        .collect();
    w.sync(sync_req(GOVERNED, four, false)).await.expect("four");
    w
}

/// Criterion 6: the mass-removal guard (ADR-1706).
#[tokio::test]
async fn removing_3_of_4_needs_allow_mass_removal() {
    let w = four_live("block_db_sync_guard").await;
    let before = w.stored().await;
    let err = w
        .sync(sync_req(GOVERNED, vec![bc("governed/org/a")], false))
        .await
        .expect_err("3 of 4");
    assert_eq!(err.code(), Code::FailedPrecondition, "{err:?}");
    for word in ["3", "4", "allow_mass_removal"] {
        assert!(err.message().contains(word), "{word}: {}", err.message());
    }
    assert_eq!(w.stored().await, before, "nothing changes");

    let r = w
        .sync(sync_req(
            GOVERNED,
            vec![bc("governed/org/a"), bc("governed/org/b")],
            false,
        ))
        .await
        .expect("2 of 4 is admitted");
    assert_eq!(counts(&r), (0, 0, 0, 2, 2, 2));

    let w = four_live("block_db_sync_guard_allowed").await;
    let r = w
        .sync(sync_req(GOVERNED, vec![bc("governed/org/a")], true))
        .await
        .expect("3 of 4 with allow_mass_removal");
    assert_eq!(counts(&r), (0, 0, 0, 3, 1, 1));
}

/// The guard counts LIVE rows of the origin: soft-deleted rows are not in the
/// denominator. 6 synced, 2 removed (2 of 6), then 3 of the 4 live ones: a
/// denominator of 6 would admit it.
#[tokio::test]
async fn the_guard_s_denominator_leaves_out_soft_deleted_rows() {
    let w = World::fresh("block_db_sync_guard_denominator").await;
    let all: Vec<_> = names(6, "n")
        .iter()
        .map(|n| bc(&format!("governed/org/{n}")))
        .collect();
    w.sync(sync_req(GOVERNED, all.clone(), false))
        .await
        .expect("six");
    w.sync(sync_req(GOVERNED, all[..4].to_vec(), false))
        .await
        .expect("2 of 6");
    let err = w
        .sync(sync_req(GOVERNED, all[..1].to_vec(), false))
        .await
        .expect_err("3 of the 4 live rows");
    assert_eq!(err.code(), Code::FailedPrecondition, "{err:?}");
    assert!(err.message().contains("3 of the 4"), "{}", err.message());
}

/// Criterion 7: in one GOVERNED request, a TEAM entry may not hold an ORG
/// entry's name.
#[tokio::test]
async fn a_team_entry_of_an_org_name_is_invalid_argument_naming_both_keys() {
    let w = World::fresh("block_db_sync_org_name").await;
    let err = w
        .sync(sync_req(
            GOVERNED,
            vec![bc("governed/org/rules"), bc("governed/team:backend/rules")],
            false,
        ))
        .await
        .expect_err("the org owns the name");
    assert_eq!(err.code(), Code::InvalidArgument, "{err:?}");
    for key in ["governed/org/rules", "governed/team:backend/rules"] {
        assert!(err.message().contains(key), "{key}: {}", err.message());
    }
    assert!(w.stored().await.is_empty(), "nothing is written");
    // Two TEAM entries of different teams may share a name (ADR-1691).
    w.sync(sync_req(
        GOVERNED,
        vec![
            bc("governed/team:backend/rules"),
            bc("governed/team:frontend/rules"),
        ],
        false,
    ))
    .await
    .expect("two teams");
}

/// Plan step 1: every malformed entry is refused naming the seed key and its
/// index, and nothing is written.
#[tokio::test]
async fn a_malformed_entry_is_refused_naming_its_key_and_index() {
    let w = World::fresh("block_db_sync_invalid").await;
    let mut wrong_level = bc("system/x");
    wrong_level.level = 3;
    let mut governed_system = bc("governed/org/x");
    governed_system.level = 1;
    let mut governed_user = bc("governed/org/x");
    governed_user.level = 4;
    let mut no_team = bc("governed/team:backend/x");
    no_team.team_id.clear();
    let mut other_team = bc("governed/team:backend/x");
    other_team.team_id = FRONTEND.into();
    let mut renamed = bc("governed/org/x");
    renamed.name = "y".into();
    let cases = vec![
        (SYSTEM_ORIGIN, wrong_level, "system/x"),
        (GOVERNED, governed_system, "governed/org/x"),
        (GOVERNED, governed_user, "governed/org/x"),
        (GOVERNED, bc("system/x"), "system/x"),
        (STARTER, bc("system/x"), "system/x"),
        (GOVERNED, no_team, "governed/team:backend/x"),
        (GOVERNED, other_team, "governed/team:backend/x"),
        (GOVERNED, renamed, "governed/org/x"),
        (GOVERNED, b("governed/org/x", 0, ""), "governed/org/x"),
        (GOVERNED, b("governed/org/x", 8193, ""), "governed/org/x"),
        (GOVERNED, b("governed/org/x", 1, "cc"), "governed/org/x"),
        (GOVERNED, bc("governed/org/X"), "governed/org/X"),
    ];
    for (origin, entry, key) in cases {
        let ok = match origin {
            SYSTEM_ORIGIN => bc("system/ok"),
            STARTER => bc("starter/ok"),
            _ => bc("governed/org/ok"),
        };
        let err = w
            .sync(sync_req(origin, vec![ok, entry], false))
            .await
            .expect_err(key);
        assert_eq!(err.code(), Code::InvalidArgument, "{key}: {err:?}");
        assert!(
            err.message().contains(&format!("blocks[1] {key:?}")),
            "{key}: {}",
            err.message()
        );
    }
    let err = w
        .sync(sync_req(
            GOVERNED,
            vec![bc("governed/org/x"), bc("governed/org/x")],
            false,
        ))
        .await
        .expect_err("one seed key twice");
    assert!(err.message().contains("blocks[1]"), "{}", err.message());
    for origin in [0, 1] {
        let mut req = sync_req(GOVERNED, vec![], false);
        req.origin = origin;
        let err = w.sync(req).await.expect_err("not a seeded origin");
        assert_eq!(err.code(), Code::InvalidArgument, "{origin}");
    }
    assert!(w.stored().await.is_empty());
}

/// Plan step 7: a sync touches only its own origin. A GOVERNED sync with no
/// entries leaves the SYSTEM, STARTER and USER rows as they are.
#[tokio::test]
async fn a_sync_leaves_every_other_origin_and_every_user_row_untouched() {
    let w = World::fresh("block_db_sync_other_origins").await;
    w.sync(sync_req(
        SYSTEM_ORIGIN,
        vec![bc("system/capture-routing")],
        true,
    ))
    .await
    .expect("system");
    w.sync(sync_req(STARTER, vec![bc("starter/style")], false))
        .await
        .expect("starter");
    w.create(u1(), "mine", 64, "m").await;
    let before = w.stored().await;
    let owners = w.owner_rows().await;
    let r = w
        .sync(sync_req(GOVERNED, vec![], false))
        .await
        .expect("an empty governed set");
    assert_eq!(counts(&r), (0, 0, 0, 0, 0, 0));
    assert_eq!(w.stored().await, before);
    assert_eq!(w.owner_rows().await, owners);
}

/// Criterion 11: the live CAS update and delete match zero rows on a seeded
/// row of every origin, and answer the module's one CAS refusal.
#[tokio::test]
async fn the_live_cas_matches_no_seeded_row() {
    let w = World::fresh("block_db_sync_cas").await;
    w.sync(sync_req(SYSTEM_ORIGIN, vec![bc("system/s")], true))
        .await
        .expect("system");
    w.sync(sync_req(
        GOVERNED,
        vec![bc("governed/org/o"), bc("governed/team:backend/t")],
        false,
    ))
    .await
    .expect("governed");
    w.sync(sync_req(STARTER, vec![bc("starter/st")], false))
        .await
        .expect("starter");
    let before = w.stored().await;
    for key in [
        "system/s",
        "governed/org/o",
        "governed/team:backend/t",
        "starter/st",
    ] {
        let id = seeded_id(key);
        let mut update = update_req(&id, 1, "x");
        update.scope = Some(u1());
        let err = w.try_update(update).await.expect_err(key);
        assert_eq!(err.code(), Code::FailedPrecondition, "{key}");
        assert_eq!(err.message(), EDIT_REFUSED, "{key}");
        let err = w.try_delete(delete_req(u1(), &id, 1)).await.expect_err(key);
        assert_eq!(err.code(), Code::FailedPrecondition, "{key}");
        assert_eq!(err.message(), EDIT_REFUSED, "{key}");
        // As U0, the owner of every seeded row, too.
        let as_u0 = scope_of(U0, P_A, &[BACKEND]);
        let mut update = update_req(&id, 1, "x");
        update.scope = Some(as_u0.clone());
        let err = w.try_update(update).await.expect_err(key);
        assert_eq!(err.message(), EDIT_REFUSED, "{key} as U0");
        let err = w
            .try_delete(delete_req(as_u0, &id, 1))
            .await
            .expect_err(key);
        assert_eq!(err.message(), EDIT_REFUSED, "{key} as U0");
    }
    assert_eq!(w.stored().await, before, "no seeded row changed");
}

/// Mutant M1 of the SD-B2 review (yaadgaar 1417): delete the zero-out in
/// `owners()`, the loop that visits an owner the stored rows name and the
/// declared set no longer does. Every other sync test keeps each owner in the
/// set, so none removes a seeded owner's LAST row. Here the second sync
/// declares no team block, so the TEAM owner row must be set to 0 and 0, not
/// left at the 1 and 64 the first sync wrote.
#[tokio::test]
async fn a_sync_that_drops_an_owner_s_last_block_zeroes_that_owner_row() {
    let w = World::fresh("block_db_sync_zero_owner").await;
    w.sync(sync_req(
        GOVERNED,
        vec![bc("governed/org/a"), bc("governed/team:backend/t")],
        false,
    ))
    .await
    .expect("first sync");
    assert_eq!(
        w.owner_rows().await,
        vec![
            (2, 3, String::new(), String::new(), 1, 64),
            (3, 3, BACKEND.to_string(), String::new(), 1, 64),
        ],
        "the first sync counts both owners"
    );

    // Exactly half of the 2 live rows: the guard (ADR-1706) admits it.
    let r = w
        .sync(sync_req(GOVERNED, vec![bc("governed/org/a")], false))
        .await
        .expect("second sync");
    assert_eq!(counts(&r), (0, 0, 0, 1, 1, 1));
    assert_eq!(
        w.owner_rows().await,
        vec![
            (2, 3, String::new(), String::new(), 1, 64),
            (3, 3, BACKEND.to_string(), String::new(), 0, 0),
        ],
        "the team owner row stays, at 0 and 0"
    );
}
