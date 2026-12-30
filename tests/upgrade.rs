//! A store the release before SD-B2 migrated, with USER rows in it, boots this
//! release (seeds SD-B2, criterion 14): the new migrations apply on top, every
//! existing row reads `origin` 1 and `seed_key` NULL, the owner rows keep
//! their budgets under the new key, and a first sync then applies.

mod support;

use support::*;
use yadgar_block_db::schema;
use yadgar_store::migrate::{apply, MigrationSet};

/// The migrations the release before this one shipped: 1 to 5 (B2 to B8).
const BEFORE: u64 = 5;

#[tokio::test]
async fn an_older_store_with_user_rows_migrates_and_reads_origin_1() {
    let pool = bare_pool("block_db_upgrade").await;
    let all = schema::migrations().expect("set");
    let older = MigrationSet::new(
        all.pending_after(0)
            .filter(|m| m.version <= BEFORE)
            .cloned()
            .collect(),
    )
    .expect("older set");
    assert_eq!(apply(&pool, &older, &lock()).await.expect("older"), BEFORE);

    // Two USER rows and their owner rows, by SQL in the older schema's
    // columns: this release's create writes `block_owner.origin`, which the
    // older schema does not have.
    for (user, name, cap) in [("u1", "one", 100), ("u2", "two", 200)] {
        sqlx::query(
            "INSERT INTO block (id, project_id, owner_user_id, team_id, visibility, created_by, \
             updated_by, level, owner_key, project_key, name, byte_cap, content, content_bytes, \
             content_sha256) VALUES (?, ?, ?, '', 1, ?, ?, 4, ?, ?, ?, ?, 'c', 1, \
             UNHEX(SHA2('c', 256)))",
        )
        .bind(format!("yadgar:block:old-{user}"))
        .bind(P_A)
        .bind(user)
        .bind(user)
        .bind(user)
        .bind(user)
        .bind(P_A)
        .bind(name)
        .bind(cap)
        .execute(&pool)
        .await
        .expect("a B8 USER row");
        sqlx::query(
            "INSERT INTO block_owner (level, owner_key, project_key, block_count, cap_bytes) \
             VALUES (4, ?, ?, 1, ?)",
        )
        .bind(user)
        .bind(P_A)
        .bind(cap)
        .execute(&pool)
        .await
        .expect("its B8 owner row");
    }
    let w = World {
        db: yadgar_block_db::service::BlockDb::new(pool.clone()),
        pool: pool.clone(),
        applied: BEFORE,
    };

    let head = *all.versions().last().expect("a head");
    assert!(head > BEFORE);
    assert_eq!(
        apply(&pool, &all, &lock()).await.expect("this release"),
        head
    );

    let rows: Vec<(String, i8, Option<String>)> =
        sqlx::query_as("SELECT owner_key, origin, seed_key FROM block ORDER BY owner_key")
            .fetch_all(&pool)
            .await
            .expect("rows");
    assert_eq!(rows, vec![("u1".into(), 1, None), ("u2".into(), 1, None)]);
    assert_eq!(
        w.owner_rows().await,
        vec![
            (4, 1, "u1".into(), P_A.into(), 1, 100),
            (4, 1, "u2".into(), P_A.into(), 1, 200),
        ],
        "the owner rows survive the key change, as USER owners"
    );
    let sentinel: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM block_sync_lock")
        .fetch_one(&pool)
        .await
        .expect("the sentinel table exists after an upgrade");
    assert_eq!(sentinel, 0, "no migration seeds the sentinel row");

    let r = w
        .sync(sync_req(GOVERNED, vec![bc("governed/org/rules")], false))
        .await
        .expect("a first sync on the upgraded store");
    assert_eq!(counts(&r), (1, 0, 0, 0, 0, 1));
    // A USER owner's budget still moves under the new key.
    w.create(scope_of("u1", P_A, &[]), "three", 50, "c").await;
    assert_eq!(w.owner_row(USER, "u1", P_A).await, Some((2, 150)));
}
