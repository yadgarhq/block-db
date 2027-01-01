//! The schema of stage B2 (`plans/the-block-module.md`, "Schema"):
//! migrations 1-3 and what the engine enforces itself (D82: a contract binds
//! where it is enforced). B8 adds migrations 4 and 5, and seeds SD-B2 adds 6
//! to 10: `origin`, `seed_key`, their `CHECK`s, the owner budget per origin
//! and `block_sync_lock`. Migration 11 (`seed_key` on `utf8mb4_nopad_bin`)
//! has its own file, `tests/migration_11.rs`.
//!
//! Every insert here goes straight to the table. B2 has no RPC that writes a
//! row, and the point is what the ENGINE refuses, whoever the writer is.

mod support;

use sqlx::MySqlPool;
use support::World;

/// `4025` is `ER_CONSTRAINT_FAILED` (a `CHECK`). `1406` is `ER_DATA_TOO_LONG`:
/// under the strict `sql_mode` MariaDB ships with, a value wider than its
/// `VARCHAR` is refused. `1062` is `ER_DUP_ENTRY`.
const CHECK_FAILED: &str = "4025";
const DATA_TOO_LONG: &str = "1406";
const DUPLICATE: &str = "1062";

/// MariaDB's own error number, not the SQLSTATE: `CHECK` and duplicate-key
/// refusals share SQLSTATE `23000`, so only the number tells them apart.
fn code(err: &sqlx::Error) -> String {
    err.as_database_error()
        .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
        .map(|e| e.number().to_string())
        .unwrap_or_else(|| panic!("not a MariaDB refusal: {err}"))
}

/// One column of `information_schema.COLUMNS`, every text field cast to
/// `CHAR` so sqlx decodes it the same way on every engine version.
#[derive(Debug)]
struct Column {
    column_type: String,
    nullable: String,
    extra: String,
    collation: Option<String>,
}

async fn column(pool: &MySqlPool, table: &str, name: &str) -> Column {
    let row: (String, String, String, Option<String>) = sqlx::query_as(
        "SELECT CAST(column_type AS CHAR), CAST(is_nullable AS CHAR), CAST(extra AS CHAR), \
         CAST(collation_name AS CHAR) FROM information_schema.columns \
         WHERE table_schema = DATABASE() AND table_name = ? AND column_name = ?",
    )
    .bind(table)
    .bind(name)
    .fetch_optional(pool)
    .await
    .expect("columns")
    .unwrap_or_else(|| panic!("{table}.{name} does not exist"));
    Column {
        column_type: row.0,
        nullable: row.1,
        extra: row.2,
        collation: row.3,
    }
}

/// The columns of index `index` on `table`, in key order, and whether it is
/// unique.
async fn index_columns(pool: &MySqlPool, table: &str, index: &str) -> (Vec<String>, bool) {
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT CAST(column_name AS CHAR), CAST(non_unique AS SIGNED) \
         FROM information_schema.statistics \
         WHERE table_schema = DATABASE() AND table_name = ? AND index_name = ? \
         ORDER BY seq_in_index",
    )
    .bind(table)
    .bind(index)
    .fetch_all(pool)
    .await
    .expect("statistics");
    let unique = rows.first().is_some_and(|r| r.1 == 0);
    (rows.into_iter().map(|r| r.0).collect(), unique)
}

/// Every index on `table` as (name, columns in key order, unique).
async fn indexes(pool: &MySqlPool, table: &str) -> Vec<(String, Vec<String>, bool)> {
    let names: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT CAST(index_name AS CHAR) FROM information_schema.statistics \
         WHERE table_schema = DATABASE() AND table_name = ? ORDER BY 1",
    )
    .bind(table)
    .fetch_all(pool)
    .await
    .expect("index names");
    let mut out = Vec::new();
    for name in names {
        let (columns, unique) = index_columns(pool, table, &name).await;
        out.push((name, columns, unique));
    }
    out
}

#[tokio::test]
async fn an_empty_database_boots_to_migration_11_with_the_four_tables() {
    let w = World::fresh("block_db_migration_boot").await;
    assert_eq!(w.applied, 11, "migrations 1-11 apply, and no other");
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT CAST(table_name AS CHAR) FROM information_schema.tables \
         WHERE table_schema = DATABASE() AND table_name LIKE 'block%' \
         ORDER BY table_name",
    )
    .fetch_all(&w.pool)
    .await
    .expect("tables");
    assert_eq!(
        tables,
        ["block", "block_owner", "block_sync_lock", "block_write"]
    );
}

#[tokio::test]
async fn the_columns_have_the_planned_types() {
    let w = World::fresh("block_db_migration_columns").await;
    for (name, expected) in [
        ("content", "text"),
        ("name", "varchar(64)"),
        ("project_key", "varchar(255)"),
        ("owner_key", "varchar(160)"),
        ("content_sha256", "binary(32)"),
        ("byte_cap", "int(10) unsigned"),
        ("content_bytes", "int(10) unsigned"),
        ("level", "tinyint(4)"),
    ] {
        let c = column(&w.pool, "block", name).await;
        assert_eq!(c.column_type, expected, "block.{name}: {c:?}");
        assert_eq!(c.nullable, "NO", "block.{name}: {c:?}");
    }
    let deleted_at = column(&w.pool, "block", "deleted_at").await;
    assert_eq!(deleted_at.nullable, "YES", "{deleted_at:?}");

    let live_name = column(&w.pool, "block", "live_name").await;
    assert_eq!(live_name.column_type, "varchar(64)", "{live_name:?}");
    assert_eq!(live_name.extra, "STORED GENERATED", "{live_name:?}");

    for (name, expected) in [
        ("level", "tinyint(4)"),
        ("owner_key", "varchar(160)"),
        ("project_key", "varchar(255)"),
        ("block_count", "int(10) unsigned"),
        ("cap_bytes", "int(10) unsigned"),
        ("origin", "tinyint(4)"),
    ] {
        let c = column(&w.pool, "block_owner", name).await;
        assert_eq!(c.column_type, expected, "block_owner.{name}: {c:?}");
        assert_eq!(c.nullable, "NO", "block_owner.{name}: {c:?}");
    }
}

/// The unique key and the owner's primary key: the unique key's
/// `(level, owner_key, project_key)` prefix serves B3's reads, B8's migration
/// 4 adds `ix_block_deleted`, the `deleted_at` index the tombstone sweep
/// reads, and SD-B2's migration 7 adds `uq_block_seed_key` and puts `origin`
/// into the live-name key after that prefix. No other index.
#[tokio::test]
async fn the_unique_key_and_the_owner_primary_key_are_in_the_planned_order() {
    let w = World::fresh("block_db_migration_indexes").await;
    let block = indexes(&w.pool, "block").await;
    let others: Vec<&String> = block
        .iter()
        .filter(|(n, _, _)| n != "PRIMARY")
        .map(|(n, _, _)| n)
        .collect();
    assert_eq!(
        others.len(),
        3,
        "the two unique keys and the sweep's index beside the primary key: {block:?}"
    );
    assert!(
        block
            .iter()
            .any(|(n, c, u)| n == "uq_block_seed_key" && *u && c == &["seed_key"]),
        "the seed key is unique: {block:?}"
    );
    assert!(
        block
            .iter()
            .any(|(n, c, u)| n == "ix_block_deleted" && !*u && c == &["deleted_at"]),
        "the tombstone sweep's index on (deleted_at): {block:?}"
    );
    assert!(
        block.iter().any(|(n, c, u)| n == "uq_block_live"
            && *u
            && c == &["level", "owner_key", "project_key", "origin", "live_name"]),
        "the unique key (level, owner_key, project_key, origin, live_name): {block:?}"
    );
    let (pk, unique) = index_columns(&w.pool, "block", "PRIMARY").await;
    assert_eq!(pk, ["id"]);
    assert!(unique);

    let owner = indexes(&w.pool, "block_owner").await;
    assert_eq!(owner.len(), 1, "the primary key only: {owner:?}");
    let (pk, unique) = index_columns(&w.pool, "block_owner", "PRIMARY").await;
    assert_eq!(pk, ["level", "owner_key", "project_key", "origin"]);
    assert!(unique);
}

/// A row at `level` with the origin and seed key SD-B2's `CHECK`s require of
/// it: USER (4) is origin 1 with no key; SYSTEM (1) is origin 4 and ORG or
/// TEAM (2, 3) origin 3, each with a key unique to `id`.
#[allow(clippy::too_many_arguments)]
async fn insert_block(
    pool: &MySqlPool,
    id: &str,
    level: i64,
    owner_key: &str,
    project_key: &str,
    name: &str,
    byte_cap: i64,
    content_bytes: i64,
) -> Result<(), sqlx::Error> {
    let (origin, key) = match level {
        4 => (1, None),
        1 => (4, Some(format!("system/{id}"))),
        _ => (3, Some(format!("governed/org/{id}"))),
    };
    insert_raw(
        pool,
        id,
        level,
        origin,
        key.as_deref(),
        owner_key,
        project_key,
        name,
        byte_cap,
        content_bytes,
    )
    .await
}

/// A row with every SD-B2 column stated, for the `CHECK` tests.
#[allow(clippy::too_many_arguments)]
async fn insert_raw(
    pool: &MySqlPool,
    id: &str,
    level: i64,
    origin: i64,
    seed_key: Option<&str>,
    owner_key: &str,
    project_key: &str,
    name: &str,
    byte_cap: i64,
    content_bytes: i64,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO block (id, project_id, owner_user_id, visibility, created_by, updated_by, \
         level, owner_key, project_key, name, byte_cap, content, content_bytes, content_sha256, \
         origin, seed_key) \
         VALUES (?, 'acme/a', 'u1', 1, 'u1', 'u1', ?, ?, ?, ?, ?, 'c', ?, UNHEX(SHA2('c', 256)), \
         ?, ?)",
    )
    .bind(id)
    .bind(level)
    .bind(owner_key)
    .bind(project_key)
    .bind(name)
    .bind(byte_cap)
    .bind(content_bytes)
    .bind(origin)
    .bind(seed_key)
    .execute(pool)
    .await
    .map(|_| ())
}

/// A USER block (level 4, `common.v1.Level`) of `u1` in `acme/a`.
async fn insert_user_block(
    pool: &MySqlPool,
    id: &str,
    name: &str,
    byte_cap: i64,
    content_bytes: i64,
) -> Result<(), sqlx::Error> {
    insert_block(pool, id, 4, "u1", "acme/a", name, byte_cap, content_bytes).await
}

async fn count(pool: &MySqlPool, table: &str) -> i64 {
    // AUDIT: `table` is a literal in this file.
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT COUNT(*) FROM {table}")))
        .fetch_one(pool)
        .await
        .expect("count")
}

/// `byte_cap` is 1 to 8,192 (ADR-1689), and `content_bytes` never exceeds the
/// cap: the database refuses a direct insert that breaks either.
#[tokio::test]
async fn the_check_refuses_a_cap_outside_1_to_8192_and_content_over_its_cap() {
    let w = World::fresh("block_db_migration_block_check").await;
    for (i, (cap, bytes)) in [(8193, 1), (0, 0), (10, 11)].into_iter().enumerate() {
        let err = insert_user_block(&w.pool, &format!("yadgar:block:c{i}"), "n", cap, bytes)
            .await
            .expect_err("out of range");
        assert_eq!(
            code(&err),
            CHECK_FAILED,
            "byte_cap {cap}, content_bytes {bytes}: {err}"
        );
    }
    assert_eq!(count(&w.pool, "block").await, 0);
    for (i, (cap, bytes)) in [(8192, 8192), (1, 1), (10, 10), (10, 0)]
        .into_iter()
        .enumerate()
    {
        insert_user_block(
            &w.pool,
            &format!("yadgar:block:ok{i}"),
            &format!("n{i}"),
            cap,
            bytes,
        )
        .await
        .unwrap_or_else(|e| panic!("byte_cap {cap}, content_bytes {bytes} is legal: {e}"));
    }
}

/// Level is SYSTEM=1 .. USER=4 (`common.v1.Level`).
#[tokio::test]
async fn the_check_refuses_a_level_outside_1_to_4() {
    let w = World::fresh("block_db_migration_level").await;
    for (i, level) in [0, 5].into_iter().enumerate() {
        let err = insert_block(
            &w.pool,
            &format!("yadgar:block:l{i}"),
            level,
            "u1",
            "",
            "n",
            1,
            1,
        )
        .await
        .expect_err("out of range");
        assert_eq!(code(&err), CHECK_FAILED, "level {level}: {err}");
    }
    for level in 1..=4 {
        insert_block(
            &w.pool,
            &format!("yadgar:block:ok{level}"),
            level,
            "u1",
            "",
            "n",
            1,
            1,
        )
        .await
        .expect("every level in range is legal");
    }
}

async fn insert_owner(
    pool: &MySqlPool,
    owner: &str,
    count: i64,
    cap: i64,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO block_owner (level, owner_key, project_key, block_count, cap_bytes) \
         VALUES (4, ?, 'acme/a', ?, ?)",
    )
    .bind(owner)
    .bind(count)
    .bind(cap)
    .execute(pool)
    .await
    .map(|_| ())
}

/// The owner budget is at most 10 blocks and 16,384 capped bytes (ADR-1689).
#[tokio::test]
async fn the_owner_check_refuses_11_blocks_and_16385_bytes() {
    let w = World::fresh("block_db_migration_owner_check").await;
    for (owner, n, cap) in [("u1", 11, 0), ("u2", 0, 16385)] {
        let err = insert_owner(&w.pool, owner, n, cap)
            .await
            .expect_err("over the budget");
        assert_eq!(
            code(&err),
            CHECK_FAILED,
            "block_count {n}, cap_bytes {cap}: {err}"
        );
    }
    assert_eq!(count(&w.pool, "block_owner").await, 0);
    insert_owner(&w.pool, "u3", 10, 16384)
        .await
        .expect("the budget itself is legal");
    let err = insert_owner(&w.pool, "u3", 0, 0)
        .await
        .expect_err("one row per owner");
    assert_eq!(code(&err), DUPLICATE, "{err}");
}

/// `live_name` is `name` while the row is live and NULL once `deleted_at` is
/// set, so a deleted name is free again for its owner and project.
#[tokio::test]
async fn live_name_follows_deleted_at() {
    let w = World::fresh("block_db_migration_live_name").await;
    insert_user_block(&w.pool, "yadgar:block:a", "n", 10, 1)
        .await
        .expect("insert");
    let live: Option<String> =
        sqlx::query_scalar("SELECT live_name FROM block WHERE id = 'yadgar:block:a'")
            .fetch_one(&w.pool)
            .await
            .expect("read");
    assert_eq!(live.as_deref(), Some("n"));
    sqlx::query("UPDATE block SET deleted_at = CURRENT_TIMESTAMP WHERE id = 'yadgar:block:a'")
        .execute(&w.pool)
        .await
        .expect("delete");
    let live: Option<String> =
        sqlx::query_scalar("SELECT live_name FROM block WHERE id = 'yadgar:block:a'")
            .fetch_one(&w.pool)
            .await
            .expect("read");
    assert_eq!(live, None);
    insert_user_block(&w.pool, "yadgar:block:b", "n", 10, 1)
        .await
        .expect("the name is free again once the first row is deleted");
}

/// The key is (level, owner_key, project_key, live_name): the same name is
/// legal at another level, owner or project, and refused only within one.
#[tokio::test]
async fn the_unique_key_refuses_a_second_live_name_within_level_owner_and_project() {
    let w = World::fresh("block_db_migration_unique").await;
    insert_user_block(&w.pool, "yadgar:block:1", "n", 10, 1)
        .await
        .expect("first");
    let err = insert_user_block(&w.pool, "yadgar:block:2", "n", 10, 1)
        .await
        .expect_err("same level, owner, project and name");
    assert_eq!(code(&err), DUPLICATE, "{err}");
    for (id, level, owner, project) in [
        ("yadgar:block:3", 3, "u1", "acme/a"),
        ("yadgar:block:4", 4, "u2", "acme/a"),
        ("yadgar:block:5", 4, "u1", "acme/b"),
    ] {
        insert_block(&w.pool, id, level, owner, project, "n", 10, 1)
            .await
            .expect("another level, owner or project");
    }
    // Byte for byte (#1107): a case or trailing-space variant is another name.
    insert_user_block(&w.pool, "yadgar:block:6", "N", 10, 1)
        .await
        .expect("case variant");
    insert_user_block(&w.pool, "yadgar:block:7", "n ", 10, 1)
        .await
        .expect("trailing-space variant");
}

#[tokio::test]
async fn block_write_has_the_claim_columns_and_key() {
    let w = World::fresh("block_db_migration_write").await;
    let key = column(&w.pool, "block_write", "idem_key").await;
    assert_eq!(key.column_type, "varchar(255)");
    column(&w.pool, "block_write", "rpc").await;
    column(&w.pool, "block_write", "response").await;
    for name in ["request_fingerprint", "caller_fingerprint"] {
        let c = column(&w.pool, "block_write", name).await;
        assert_eq!(c.column_type, "binary(32)", "{name}");
        assert_eq!(c.nullable, "YES", "{name}");
    }
    let (pk, _) = index_columns(&w.pool, "block_write", "PRIMARY").await;
    assert_eq!(pk, ["project_id", "user_id", "idem_key"]);
    // B8's migration 5: the claim sweep's age index, and no other.
    let all = indexes(&w.pool, "block_write").await;
    assert_eq!(all.len(), 2, "{all:?}");
    let (age, unique) = index_columns(&w.pool, "block_write", "ix_block_write_created").await;
    assert_eq!(age, ["created_at"]);
    assert!(!unique);
}

async fn insert_claim(pool: &MySqlPool, key: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO block_write (project_id, user_id, idem_key, rpc, response) \
         VALUES ('p', 'u', ?, 'CreateBlock', '')",
    )
    .bind(key)
    .execute(pool)
    .await
    .map(|_| ())
}

#[tokio::test]
async fn block_write_takes_a_255_character_key_and_refuses_256() {
    let w = World::fresh("block_db_migration_idem_key").await;
    insert_claim(&w.pool, &"k".repeat(255))
        .await
        .expect("255 characters is a legal key");
    let err = insert_claim(&w.pool, &"k".repeat(256))
        .await
        .expect_err("256 characters");
    assert_eq!(code(&err), DATA_TOO_LONG, "{err}");
    // Byte for byte (#1107): `k9 ` is not `k9`.
    insert_claim(&w.pool, "k9").await.expect("k9");
    insert_claim(&w.pool, "k9 ")
        .await
        .expect("a trailing space is another key");
}

/// Every key and id column compares byte for byte, with no pad (#1107).
#[tokio::test]
async fn every_key_and_id_column_is_utf8mb4_nopad_bin() {
    let w = World::fresh("block_db_migration_collation").await;
    for (table, name) in [
        ("block", "id"),
        ("block", "project_id"),
        ("block", "owner_user_id"),
        ("block", "team_id"),
        ("block", "created_by"),
        ("block", "updated_by"),
        ("block", "owner_key"),
        ("block", "project_key"),
        ("block", "name"),
        ("block", "live_name"),
        ("block_owner", "owner_key"),
        ("block_owner", "project_key"),
        ("block_write", "project_id"),
        ("block_write", "user_id"),
        ("block_write", "idem_key"),
        ("block_write", "rpc"),
    ] {
        let c = column(&w.pool, table, name).await;
        assert_eq!(
            c.collation.as_deref(),
            Some("utf8mb4_nopad_bin"),
            "{table}.{name}"
        );
    }
}

/// D56 asks for `ROW_FORMAT=DYNAMIC`. The argocd E4 class A grammar admits no
/// `ROW_FORMAT` option, so the DDL leaves it to the engine default, and this
/// test holds the result.
#[tokio::test]
async fn every_table_is_row_format_dynamic() {
    let w = World::fresh("block_db_migration_row_format").await;
    let formats: Vec<(String, String)> = sqlx::query_as(
        "SELECT CAST(table_name AS CHAR), CAST(row_format AS CHAR) FROM information_schema.tables \
         WHERE table_schema = DATABASE() AND table_name LIKE 'block%' \
         ORDER BY table_name",
    )
    .fetch_all(&w.pool)
    .await
    .expect("tables");
    assert_eq!(formats.len(), 4, "{formats:?}");
    for (table, format) in formats {
        assert_eq!(format, "Dynamic", "{table}");
    }
}

/// Seeds SD-B2, criterion 13: the two new columns, as the plan states them.
#[tokio::test]
async fn origin_and_seed_key_have_the_planned_types() {
    let w = World::fresh("block_db_migration_origin_columns").await;
    let origin = column(&w.pool, "block", "origin").await;
    assert_eq!(origin.column_type, "tinyint(4)", "{origin:?}");
    assert_eq!(origin.nullable, "NO", "{origin:?}");
    let default: Option<String> = sqlx::query_scalar(
        "SELECT CAST(column_default AS CHAR) FROM information_schema.columns \
         WHERE table_schema = DATABASE() AND table_name = 'block' AND column_name = 'origin'",
    )
    .fetch_one(&w.pool)
    .await
    .expect("default");
    assert_eq!(default.as_deref(), Some("1"));

    let key = column(&w.pool, "block", "seed_key").await;
    assert_eq!(key.column_type, "varchar(255)", "{key:?}");
    assert_eq!(key.nullable, "YES", "{key:?}");
    // `utf8mb4_bin` as migration 6 shipped it; `utf8mb4_nopad_bin`, the
    // table's, since migration 11 (ADR-1808, `tests/migration_11.rs`).
    assert_eq!(
        key.collation.as_deref(),
        Some("utf8mb4_nopad_bin"),
        "{key:?}"
    );
    let (columns, unique) = index_columns(&w.pool, "block", "uq_block_seed_key").await;
    assert_eq!(columns, ["seed_key"]);
    assert!(unique);
}

/// Seeds SD-B2, criterion 13: the `CHECK`s (`common.v1.Level`: SYSTEM 1, ORG
/// 2, TEAM 3, USER 4; translated from the plan's older order). Each refusal
/// is a 4025; each legal combination is admitted.
#[tokio::test]
async fn the_checks_tie_origin_seed_key_and_level() {
    let w = World::fresh("block_db_migration_origin_checks").await;
    let refused: [(&str, i64, i64, Option<&str>); 9] = [
        ("a USER row with a seed key", 4, 1, Some("governed/org/x")),
        ("an origin 2 row at level 2", 2, 2, Some("starter/x")),
        ("an origin 2 row at level 3", 3, 2, Some("starter/x")),
        ("an origin 4 row at level 2", 2, 4, Some("system/x")),
        ("an origin 3 row at level 1", 1, 3, Some("governed/org/x")),
        ("an origin 3 row at level 4", 4, 3, Some("governed/org/x")),
        ("a seeded row with no seed key", 2, 3, None),
        ("an origin 1 row at level 2", 2, 1, None),
        ("an origin 5 row", 1, 5, Some("x")),
    ];
    for (i, (what, level, origin, key)) in refused.into_iter().enumerate() {
        let err = insert_raw(
            &w.pool,
            &format!("yadgar:block:r{i}"),
            level,
            origin,
            key,
            "",
            "",
            "n",
            10,
            1,
        )
        .await
        .expect_err(what);
        assert_eq!(code(&err), CHECK_FAILED, "{what}: {err}");
    }
    assert_eq!(count(&w.pool, "block").await, 0);
    let admitted: [(i64, i64, &str); 5] = [
        (1, 4, "system/n"),
        (1, 2, "starter/n"),
        (2, 3, "governed/org/n"),
        (3, 3, "governed/team:backend/n"),
        (4, 1, ""),
    ];
    for (i, (level, origin, key)) in admitted.into_iter().enumerate() {
        let key = (!key.is_empty()).then_some(key);
        insert_raw(
            &w.pool,
            &format!("yadgar:block:a{i}"),
            level,
            origin,
            key,
            "",
            "",
            "n",
            10,
            1,
        )
        .await
        .unwrap_or_else(|e| panic!("level {level}, origin {origin}: {e}"));
    }
    // One row per seed key, live or deleted.
    let err = insert_raw(
        &w.pool,
        "yadgar:block:dup",
        1,
        4,
        Some("system/n"),
        "",
        "",
        "m",
        10,
        1,
    )
    .await
    .expect_err("a second row of one seed key");
    assert_eq!(code(&err), DUPLICATE, "{err}");
}

/// The sentinel table holds row 1 and no other.
#[tokio::test]
async fn block_sync_lock_holds_row_1_only() {
    let w = World::fresh("block_db_migration_sync_lock").await;
    let err = sqlx::query("INSERT INTO block_sync_lock (id) VALUES (2)")
        .execute(&w.pool)
        .await
        .expect_err("row 2");
    assert_eq!(code(&err), CHECK_FAILED, "{err}");
    sqlx::query("INSERT INTO block_sync_lock (id) VALUES (1)")
        .execute(&w.pool)
        .await
        .expect("row 1");
}

/// The owner budget is per origin: two owner rows that differ only in
/// `origin` both stand.
#[tokio::test]
async fn block_owner_s_key_includes_origin() {
    let w = World::fresh("block_db_migration_owner_origin").await;
    for origin in [2, 4] {
        sqlx::query(
            "INSERT INTO block_owner (level, owner_key, project_key, origin, block_count, \
             cap_bytes) VALUES (1, '', '', ?, 10, 16384)",
        )
        .bind(origin)
        .execute(&w.pool)
        .await
        .unwrap_or_else(|e| panic!("origin {origin}: {e}"));
    }
}
