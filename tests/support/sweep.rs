//! The B8 fixture: tombstones and claims of a stated age, inserted by SQL, and
//! the counts the sweep suites read.
//!
//! An age is relative to the engine's `NOW()`, the clock the sweep's cutoff is
//! read from. Bulk rows come from MariaDB's `seq_1_to_<n>` table (the Sequence
//! engine), so 5,000 rows are one statement.

use sqlx::{MySqlPool, Row as _};

use super::World;

/// `n` soft-deleted USER rows of owner `u-<prefix>` in project `acme/sweep`,
/// each deleted `age_seconds` ago. Their content is `<prefix>content-<i>`, so a
/// log suite can look for it.
pub async fn seed_tombstones(pool: &MySqlPool, prefix: &str, n: u32, age_seconds: i64) {
    // AUDIT: `n` is a number; the table name is built from it and nothing else.
    let sql = format!(
        "INSERT INTO block (id, project_id, owner_user_id, team_id, visibility, created_by,
                            updated_by, level, owner_key, project_key, name, byte_cap,
                            content, content_bytes, content_sha256, deleted_at)
         SELECT CONCAT('yadgar:block:', ?, seq), 'acme/sweep', CONCAT('u-', ?), '', 1,
                CONCAT('u-', ?), CONCAT('u-', ?), 4, CONCAT('u-', ?), 'acme/sweep',
                CONCAT(?, 'name-', seq), 2048, CONCAT(?, 'content-', seq),
                LENGTH(CONCAT(?, 'content-', seq)),
                UNHEX(SHA2(CONCAT(?, 'content-', seq), 256)),
                NOW() - INTERVAL ? SECOND
           FROM seq_1_to_{n}"
    );
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(prefix)
        .bind(prefix)
        .bind(prefix)
        .bind(prefix)
        .bind(prefix)
        .bind(prefix)
        .bind(prefix)
        .bind(prefix)
        .bind(prefix)
        .bind(age_seconds)
        .execute(pool)
        .await
        .expect("seed tombstones");
}

/// `n` claims keyed `<prefix><i>`, each created `age_days` ago.
pub async fn seed_claims(pool: &MySqlPool, prefix: &str, n: u32, age_days: i64) {
    // AUDIT: `n` is a number; the table name is built from it and nothing else.
    let sql = format!(
        "INSERT INTO block_write (project_id, user_id, idem_key, rpc, response, created_at)
         SELECT 'acme/sweep', 'u-claims', CONCAT(?, seq), 'CreateBlock', '',
                NOW() - INTERVAL ? DAY
           FROM seq_1_to_{n}"
    );
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(prefix)
        .bind(age_days)
        .execute(pool)
        .await
        .expect("seed claims");
}

/// Move one row's `deleted_at` to `age_seconds` before `NOW()`.
pub async fn age_tombstone(pool: &MySqlPool, id: &str, age_seconds: i64) {
    let done = sqlx::query("UPDATE block SET deleted_at = NOW() - INTERVAL ? SECOND WHERE id = ?")
        .bind(age_seconds)
        .bind(id)
        .execute(pool)
        .await
        .expect("age tombstone");
    assert_eq!(done.rows_affected(), 1, "{id} was aged");
}

/// Move one claim's `created_at` to `age_days` before `NOW()`.
pub async fn age_claim(pool: &MySqlPool, key: &str, age_days: i64) {
    let done = sqlx::query(
        "UPDATE block_write SET created_at = NOW() - INTERVAL ? DAY WHERE idem_key = ?",
    )
    .bind(age_days)
    .bind(key)
    .execute(pool)
    .await
    .expect("age claim");
    assert_eq!(done.rows_affected(), 1, "{key} was aged");
}

/// The age in whole days of one claim, or `None` when it is gone.
pub async fn claim_age_days(pool: &MySqlPool, key: &str) -> Option<i64> {
    sqlx::query(
        "SELECT TIMESTAMPDIFF(DAY, created_at, NOW()) AS d FROM block_write WHERE idem_key = ?",
    )
    .bind(key)
    .fetch_optional(pool)
    .await
    .expect("claim age")
    .map(|r| r.get("d"))
}

/// Claims whose key starts with `prefix`.
pub async fn count_claims(pool: &MySqlPool, prefix: &str) -> i64 {
    sqlx::query("SELECT COUNT(*) AS n FROM block_write WHERE idem_key LIKE CONCAT(?, '%')")
        .bind(prefix)
        .fetch_one(pool)
        .await
        .expect("count claims")
        .get("n")
}

/// Soft-deleted rows, of any age.
pub async fn count_tombstones(pool: &MySqlPool) -> i64 {
    sqlx::query("SELECT COUNT(*) AS n FROM block WHERE deleted_at IS NOT NULL")
        .fetch_one(pool)
        .await
        .expect("count tombstones")
        .get("n")
}

/// Whether a row with this id exists, live or not.
pub async fn exists(pool: &MySqlPool, id: &str) -> bool {
    sqlx::query("SELECT 1 FROM block WHERE id = ?")
        .bind(id)
        .fetch_optional(pool)
        .await
        .expect("exists")
        .is_some()
}

/// Every `block_owner` row, in key order.
pub async fn owner_rows(pool: &MySqlPool) -> Vec<(i8, String, String, u32, u32)> {
    sqlx::query(
        "SELECT level, owner_key, project_key, block_count, cap_bytes FROM block_owner
          ORDER BY level, owner_key, project_key",
    )
    .fetch_all(pool)
    .await
    .expect("owner rows")
    .into_iter()
    .map(|r| {
        (
            r.get("level"),
            r.get("owner_key"),
            r.get("project_key"),
            r.get("block_count"),
            r.get("cap_bytes"),
        )
    })
    .collect()
}

impl World {
    /// The same store behind a pool whose every connection reads `NOW()` as
    /// the fixed epoch second `at` (`SET timestamp`), so a row can sit exactly
    /// on a cutoff. The sweep reads its cutoff from that clock.
    pub async fn frozen_pool(&self, at: i64) -> MySqlPool {
        sqlx::mysql::MySqlPoolOptions::new()
            .max_connections(2)
            .after_connect(move |conn, _| {
                Box::pin(async move {
                    sqlx::query("SET timestamp = ?")
                        .bind(at)
                        .execute(conn)
                        .await
                        .map(|_| ())
                })
            })
            .connect_with((*self.pool.connect_options()).clone())
            .await
            .expect("frozen pool")
    }
}
