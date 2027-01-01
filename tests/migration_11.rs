//! Migration 11: `block.seed_key` compares byte for byte (yaadgaar #1493,
//! ADR-1808; the same class as task-db's migration 12, project-db's migration
//! 10 and iam-db's migration 24).
//!
//! Migration 6 put `seed_key` on `utf8mb4_bin`, which is PAD SPACE in MariaDB:
//! `'system/x '` equals `'system/x'`, so `uq_block_seed_key` refused the second
//! as a duplicate of the first, and `WHERE seed_key = 'system/x '` found the
//! `system/x` row. ADR-1808 allows `utf8mb4_bin` only where a CHECK forbids
//! spaces; the sync's grammar is application code, not a CHECK.
//!
//! The shape test reads `information_schema`, so it also proves that type,
//! nullability and default survived the MODIFY. The upgrade tests build at
//! 10, write rows, and run the ordinary `apply` over them.

mod support;

use sqlx::MySqlPool;
use support::*;
use tonic::Code;
use yadgar_block_db::schema;
use yadgar_store::migrate::{MigrationError, MigrationSet};

/// The migration this file tests, and the head of the set.
const HEAD: u64 = 11;

/// Every character column of the four tables, `(table, column)`. Each is
/// `utf8mb4_nopad_bin`: the table default since migration 1 for all but
/// `seed_key`, which migration 11 moves. `content` is text no query compares;
/// it carries the table default and nothing depends on it.
const CHARACTER_COLUMNS: [(&str, &str); 18] = [
    ("block", "content"),
    ("block", "created_by"),
    ("block", "id"),
    ("block", "live_name"),
    ("block", "name"),
    ("block", "owner_key"),
    ("block", "owner_user_id"),
    ("block", "project_id"),
    ("block", "project_key"),
    ("block", "seed_key"),
    ("block", "team_id"),
    ("block", "updated_by"),
    ("block_owner", "owner_key"),
    ("block_owner", "project_key"),
    ("block_write", "idem_key"),
    ("block_write", "project_id"),
    ("block_write", "rpc"),
    ("block_write", "user_id"),
];

async fn count(pool: &MySqlPool, sql: &str) -> i64 {
    // AUDIT: `sql` is a literal in this file.
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql.to_string()))
        .fetch_one(pool)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// A SYSTEM row (level 1, origin 4) with `seed_key`, by SQL: the sync admits
/// no key with a space, and the point is what the ENGINE compares.
async fn insert_seeded(pool: &MySqlPool, id: &str, seed_key: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO block (id, project_id, owner_user_id, visibility, created_by, updated_by, \
         level, owner_key, project_key, name, byte_cap, content, content_bytes, content_sha256, \
         origin, seed_key) \
         VALUES (?, '', ?, 3, ?, ?, 1, '', '', ?, 64, 'c', 1, UNHEX(SHA2('c', 256)), 4, ?)",
    )
    .bind(id)
    .bind(U0)
    .bind(U0)
    .bind(U0)
    .bind(id.rsplit(':').next().expect("an id"))
    .bind(seed_key)
    .execute(pool)
    .await
    .map(|_| ())
}

// ------------------------------------------------------------- behaviour

/// `system/x` and `system/x ` are two seed keys: both rows are stored, and a
/// lookup of one finds only itself. Under PAD SPACE the second insert was a
/// duplicate of the first (1062).
#[tokio::test]
async fn seed_keys_differing_by_a_trailing_space_are_distinct() {
    let w = World::fresh("block_db_m11_space").await;
    insert_seeded(&w.pool, "yadgar:block:x", "system/x")
        .await
        .expect("system/x");
    insert_seeded(&w.pool, "yadgar:block:xs", "system/x ")
        .await
        .expect("system/x with a trailing space is another key");
    for (key, id) in [
        ("system/x", "yadgar:block:x"),
        ("system/x ", "yadgar:block:xs"),
    ] {
        let found: Vec<String> = sqlx::query_scalar("SELECT id FROM block WHERE seed_key = ?")
            .bind(key)
            .fetch_all(&w.pool)
            .await
            .expect("lookup");
        assert_eq!(found, [id], "{key:?}");
    }
}

/// An exact duplicate is still refused: the unique key stands.
#[tokio::test]
async fn an_exact_duplicate_seed_key_is_still_refused() {
    let w = World::fresh("block_db_m11_dup").await;
    insert_seeded(&w.pool, "yadgar:block:x", "system/x")
        .await
        .expect("system/x");
    let err = insert_seeded(&w.pool, "yadgar:block:x2", "system/x")
        .await
        .expect_err("a second system/x");
    let number = err
        .as_database_error()
        .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
        .map(|e| e.number())
        .expect("a MariaDB refusal");
    assert_eq!(number, 1062, "{err}");
}

/// Through the service: a row stored by hand under `system/x ` no longer
/// stands in the way of a sync that declares `system/x`. Under PAD SPACE the
/// sync's insert hit `uq_block_seed_key` and the whole call failed.
#[tokio::test]
async fn a_hand_written_variant_key_does_not_block_the_sync_of_the_exact_key() {
    let w = World::fresh("block_db_m11_sync").await;
    insert_seeded(&w.pool, "yadgar:block:hand", "system/x ")
        .await
        .expect("a hand-written row");
    sqlx::query(
        "INSERT INTO block_owner (level, owner_key, project_key, origin, block_count, cap_bytes) \
         VALUES (1, '', '', 4, 1, 64)",
    )
    .execute(&w.pool)
    .await
    .expect("its owner row");

    let r = w
        .sync(sync_req(SYSTEM_ORIGIN, vec![bc("system/x")], true))
        .await
        .expect("the sync applies");
    assert_eq!(r.inserted, 1, "{r:?}");
    let row = w.stored_row(&seeded_id("system/x")).await;
    assert_eq!(row.seed_key.as_deref(), Some("system/x"));
}

/// The sync refuses a declared key with a trailing space or in upper case
/// (INVALID_ARGUMENT, nothing written): its grammar still holds, and the
/// column no longer depends on it.
#[tokio::test]
async fn the_sync_refuses_a_variant_key_and_writes_nothing() {
    let w = World::fresh("block_db_m11_sync_refuses").await;
    let before = w.stored().await;
    for key in ["system/x ", "system/X"] {
        let mut d = bc("system/x");
        d.seed_key = key.into();
        let err = w
            .sync(sync_req(SYSTEM_ORIGIN, vec![d], false))
            .await
            .expect_err("a variant key is outside the grammar");
        assert_eq!(err.code(), Code::InvalidArgument, "{key:?}: {err:?}");
    }
    assert_eq!(w.stored().await, before);
}

// ----------------------------------------------------------------- shape

/// `seed_key` is `utf8mb4` / `utf8mb4_nopad_bin`, still `varchar(255)`,
/// nullable with a NULL default, not generated, and still the one column of
/// `uq_block_seed_key`.
#[tokio::test]
async fn seed_key_is_nopad_bin_with_its_shape_kept() {
    let w = World::fresh("block_db_m11_shape").await;
    let row: (String, String, String, String, Option<String>, String) = sqlx::query_as(
        "SELECT CAST(CHARACTER_SET_NAME AS CHAR), CAST(COLLATION_NAME AS CHAR),
                CAST(COLUMN_TYPE AS CHAR), CAST(IS_NULLABLE AS CHAR),
                CAST(COLUMN_DEFAULT AS CHAR), CAST(IS_GENERATED AS CHAR)
           FROM information_schema.COLUMNS
          WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'block'
            AND COLUMN_NAME = 'seed_key'",
    )
    .fetch_one(&w.pool)
    .await
    .expect("block.seed_key");
    assert_eq!(
        row,
        (
            "utf8mb4".into(),
            "utf8mb4_nopad_bin".into(),
            "varchar(255)".into(),
            "YES".into(),
            Some("NULL".into()),
            "NEVER".into()
        )
    );
    let index: Vec<(String, i64)> = sqlx::query_as(
        "SELECT CAST(COLUMN_NAME AS CHAR), CAST(NON_UNIQUE AS SIGNED)
           FROM information_schema.STATISTICS
          WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'block'
            AND INDEX_NAME = 'uq_block_seed_key' ORDER BY SEQ_IN_INDEX",
    )
    .fetch_all(&w.pool)
    .await
    .expect("uq_block_seed_key");
    assert_eq!(index, [("seed_key".to_string(), 0)]);
}

/// Every character column of every table is `utf8mb4_nopad_bin`, and no
/// character column outside [`CHARACTER_COLUMNS`] exists: a new one has to be
/// classified here.
#[tokio::test]
async fn every_character_column_is_nopad_bin_and_classified() {
    let w = World::fresh("block_db_m11_census").await;
    let all: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT CAST(TABLE_NAME AS CHAR), CAST(COLUMN_NAME AS CHAR),
                CAST(COLLATION_NAME AS CHAR)
           FROM information_schema.COLUMNS
          WHERE TABLE_SCHEMA = DATABASE() AND CHARACTER_SET_NAME IS NOT NULL
            AND TABLE_NAME <> 'yadgar_schema_migrations'
          ORDER BY TABLE_NAME, COLUMN_NAME",
    )
    .fetch_all(&w.pool)
    .await
    .expect("columns");
    let names: Vec<(&str, &str)> = all
        .iter()
        .map(|(t, c, _)| (t.as_str(), c.as_str()))
        .collect();
    assert_eq!(names, CHARACTER_COLUMNS, "a new column must be classified");
    for (table, column, collation) in &all {
        assert_eq!(collation, "utf8mb4_nopad_bin", "{table}.{column}");
    }
}

// --------------------------------------------------------------- upgrade

/// This release's migrations 1-10, the store as the previous release left it.
fn through_10() -> MigrationSet {
    MigrationSet::new(
        schema::migrations()
            .expect("set")
            .pending_after(0)
            .filter(|m| m.version < HEAD)
            .cloned()
            .collect(),
    )
    .expect("the previous release's set")
}

async fn apply(pool: &MySqlPool, set: &MigrationSet) -> Result<u64, MigrationError> {
    yadgar_store::migrate::apply(pool, set, &lock()).await
}

async fn apply_full(pool: &MySqlPool) -> Result<u64, MigrationError> {
    apply(pool, &schema::migrations().expect("set")).await
}

async fn ledger_head(pool: &MySqlPool) -> u64 {
    count(
        pool,
        "SELECT CAST(MAX(version) AS SIGNED) FROM yadgar_schema_migrations",
    )
    .await as u64
}

/// A store at 10 with a USER row (NULL key) and two SYSTEM rows.
async fn at_10_with_rows(name: &str) -> MySqlPool {
    let pool = bare_pool(name).await;
    assert_eq!(apply(&pool, &through_10()).await.expect("1-10"), 10);
    insert_seeded(&pool, "yadgar:block:x", "system/x")
        .await
        .expect("system/x");
    insert_seeded(&pool, "yadgar:block:y", "system/Y")
        .await
        .expect("system/Y");
    sqlx::raw_sql(
        "INSERT INTO block (id, project_id, owner_user_id, visibility, created_by, updated_by, \
         level, owner_key, project_key, name, byte_cap, content, content_bytes, content_sha256) \
         VALUES ('yadgar:block:u', 'acme/a', 'u1', 1, 'u1', 'u1', 4, 'u1', 'acme/a', 'mine', 64, \
         'c', 1, UNHEX(SHA2('c', 256)))",
    )
    .execute(&pool)
    .await
    .expect("a USER row");
    pool
}

/// Over a database at 10 that holds rows, migration 11 applies and keeps every
/// row and key byte for byte, every CHECK and both unique keys. The CHECK tying
/// `seed_key` to `origin` still refuses a USER row with a key.
#[tokio::test]
async fn migration_11_keeps_the_rows_and_the_constraints() {
    let pool = at_10_with_rows("block_db_m11_upgrade").await;
    let checks_before: Vec<String> = sqlx::query_scalar(
        "SELECT CAST(CONSTRAINT_NAME AS CHAR) FROM information_schema.CHECK_CONSTRAINTS
          WHERE CONSTRAINT_SCHEMA = DATABASE() ORDER BY CONSTRAINT_NAME",
    )
    .fetch_all(&pool)
    .await
    .expect("check constraints");

    assert_eq!(apply_full(&pool).await.expect("migrate"), HEAD);
    assert_eq!(ledger_head(&pool).await, HEAD);

    let rows: Vec<(String, Option<String>)> =
        sqlx::query_as("SELECT id, seed_key FROM block ORDER BY id")
            .fetch_all(&pool)
            .await
            .expect("rows");
    assert_eq!(
        rows,
        [
            ("yadgar:block:u".to_string(), None),
            ("yadgar:block:x".to_string(), Some("system/x".to_string())),
            ("yadgar:block:y".to_string(), Some("system/Y".to_string())),
        ]
    );
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM block WHERE seed_key = 'system/y'"
        )
        .await,
        0,
        "system/Y matches only its own spelling"
    );

    let checks_after: Vec<String> = sqlx::query_scalar(
        "SELECT CAST(CONSTRAINT_NAME AS CHAR) FROM information_schema.CHECK_CONSTRAINTS
          WHERE CONSTRAINT_SCHEMA = DATABASE() ORDER BY CONSTRAINT_NAME",
    )
    .fetch_all(&pool)
    .await
    .expect("check constraints");
    assert_eq!(checks_after, checks_before);
    assert!(checks_after.iter().any(|c| c == "ck_block_seed_key"));

    let uniques: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT CAST(INDEX_NAME AS CHAR) FROM information_schema.STATISTICS
          WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'block' AND NON_UNIQUE = 0
          ORDER BY 1",
    )
    .fetch_all(&pool)
    .await
    .expect("unique keys");
    assert_eq!(uniques, ["PRIMARY", "uq_block_live", "uq_block_seed_key"]);

    let refused = sqlx::raw_sql(
        "INSERT INTO block (id, project_id, owner_user_id, visibility, created_by, updated_by, \
         level, owner_key, project_key, name, byte_cap, content, content_bytes, content_sha256, \
         seed_key) \
         VALUES ('yadgar:block:bad', 'acme/a', 'u1', 1, 'u1', 'u1', 4, 'u1', 'acme/a', 'bad', \
         64, 'c', 1, UNHEX(SHA2('c', 256)), 'system/bad')",
    )
    .execute(&pool)
    .await
    .expect_err("a USER row with a seed key");
    assert!(
        refused.to_string().contains("ck_block_seed_key"),
        "{refused}"
    );
}

/// DDL is not transactional: a boot can finish migration 11's ALTER and stop
/// before the ledger records 11. The next boot runs it again over the moved
/// column and succeeds.
#[tokio::test]
async fn migration_11_is_safe_to_re_run() {
    let w = World::fresh("block_db_m11_rerun").await;
    sqlx::query("DELETE FROM yadgar_schema_migrations WHERE version = ?")
        .bind(HEAD)
        .execute(&w.pool)
        .await
        .expect("forget 11");
    assert_eq!(apply_full(&w.pool).await.expect("re-run"), HEAD);
}
