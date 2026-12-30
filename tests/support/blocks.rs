//! The B3 fixture: scope `S1`, the seeded rows, and one call per RPC.
//!
//! `S1` is user `u1`, project `acme/a`, teams `["t1","t2"]` and
//! `owner_reads_own_record` stated `ON` (`plans/the-block-module.md`, B3).
//! A "seed" is a direct SQL `INSERT` of a TEAM, ORG or SYSTEM row, owned by
//! the seeded owner (ADR-1623), with an empty `project_key`. Since seeds SD-B2
//! the engine's `CHECK`s hold such a row to an `origin` and a seed key, so a
//! seed carries both: SYSTEM is origin 4 and `system/<name>`, ORG and TEAM are
//! origin 3 and `governed/org/<name>` or `governed/team:<team>/<name>`.
//! `SyncBlocks` (`tests/support/sync.rs`) is the only RPC that writes one.

use sqlx::Row as _;
use tonic::{Request, Status};
use yadgar_block_db::pb::yadgar::block::v1::block_db_service_server::BlockDbService as _;
use yadgar_block_db::pb::yadgar::block::v1::*;
use yadgar_block_db::pb::yadgar::common::v1::{
    Idempotency, InheritedSetting, Level, Meta, Scope, SettingValue,
};

pub use prost_types::FieldMask;

use super::World;

pub const U1: &str = "u1";
pub const U2: &str = "u2";
pub const P_A: &str = "acme/a";
pub const P_B: &str = "acme/b";

pub const SYSTEM: i32 = Level::System as i32;
pub const ORG: i32 = Level::Org as i32;
pub const TEAM: i32 = Level::Team as i32;
pub const USER: i32 = Level::User as i32;

/// `owner_reads_own_record` stated ON, locked, as ADR-0522 ships it.
pub fn setting_on() -> Option<InheritedSetting> {
    Some(InheritedSetting {
        org_value: SettingValue::On as i32,
        org_locked: true,
        ..Default::default()
    })
}

/// A scope with the setting stated ON.
pub fn scope_of(user: &str, project: &str, teams: &[&str]) -> Scope {
    Scope {
        user_id: user.into(),
        project_id: project.into(),
        team_ids: teams.iter().map(|t| t.to_string()).collect(),
        owner_reads_own_record: setting_on(),
        ..Default::default()
    }
}

/// `S1`: user `u1`, project `acme/a`, teams `["t1","t2"]`, setting ON.
pub fn s1() -> Scope {
    scope_of(U1, P_A, &["t1", "t2"])
}

/// `S1` in another project.
pub fn s1_in(project: &str) -> Scope {
    scope_of(U1, project, &["t1", "t2"])
}

pub fn key(k: &str) -> Option<Idempotency> {
    Some(Idempotency { key: k.into() })
}

/// A key no other call in the process uses.
pub fn fresh_key() -> Option<Idempotency> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    key(&format!(
        "k-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ))
}

pub fn mask(paths: &[&str]) -> Option<FieldMask> {
    Some(FieldMask {
        paths: paths.iter().map(|p| p.to_string()).collect(),
    })
}

/// A content-only update under `S1`, with a fresh key.
pub fn update_req(id: &str, expect_version: u64, content: &str) -> UpdateBlockRequest {
    UpdateBlockRequest {
        idempotency: fresh_key(),
        scope: Some(s1()),
        id: id.into(),
        expect_version,
        mask: mask(&["content"]),
        content: content.into(),
        ..Default::default()
    }
}

/// A cap-only update under `S1`, with a fresh key.
pub fn cap_req(id: &str, expect_version: u64, byte_cap: u32) -> UpdateBlockRequest {
    UpdateBlockRequest {
        idempotency: fresh_key(),
        scope: Some(s1()),
        id: id.into(),
        expect_version,
        mask: mask(&["byte_cap"]),
        byte_cap,
        ..Default::default()
    }
}

/// A delete under `scope`, with a fresh key.
pub fn delete_req(scope: Scope, id: &str, expect_version: u64) -> DeleteBlockRequest {
    DeleteBlockRequest {
        idempotency: fresh_key(),
        scope: Some(scope),
        id: id.into(),
        expect_version,
        ..Default::default()
    }
}

pub fn create_req(scope: Scope, name: &str, byte_cap: u32, content: &str) -> CreateBlockRequest {
    CreateBlockRequest {
        idempotency: fresh_key(),
        scope: Some(scope),
        name: name.into(),
        byte_cap,
        content: content.into(),
    }
}

/// A Level number as the enum names it, for messages.
pub fn level_name(level: i32) -> &'static str {
    match Level::try_from(level) {
        Ok(Level::System) => "SYSTEM",
        Ok(Level::Org) => "ORG",
        Ok(Level::Team) => "TEAM",
        Ok(Level::User) => "USER",
        _ => "?",
    }
}

impl World {
    pub async fn try_create(&self, req: CreateBlockRequest) -> Result<CreateBlockResponse, Status> {
        self.db
            .create_block(Request::new(req))
            .await
            .map(|r| r.into_inner())
    }

    /// Create under `scope` and return the URN; panics on a refusal.
    pub async fn create(&self, scope: Scope, name: &str, byte_cap: u32, content: &str) -> String {
        self.try_create(create_req(scope, name, byte_cap, content))
            .await
            .unwrap_or_else(|e| panic!("create {name:?}: {e:?}"))
            .meta
            .expect("meta")
            .id
    }

    pub async fn get(&self, scope: Scope, id: &str) -> Result<Block, Status> {
        self.db
            .get_block(Request::new(GetBlockRequest {
                scope: Some(scope),
                id: id.into(),
            }))
            .await
            .map(|r| r.into_inner().block.expect("block"))
    }

    pub async fn list(
        &self,
        scope: Scope,
        level: i32,
        page_size: i32,
        page_token: &str,
    ) -> Result<ListBlocksResponse, Status> {
        self.db
            .list_blocks(Request::new(ListBlocksRequest {
                scope: Some(scope),
                level,
                page_size,
                page_token: page_token.into(),
            }))
            .await
            .map(|r| r.into_inner())
    }

    /// Every page of a listing, followed to the end.
    pub async fn list_all(&self, scope: Scope) -> Vec<BlockSummary> {
        let mut all = Vec::new();
        let mut token = String::new();
        loop {
            let page = self.list(scope.clone(), 0, 0, &token).await.expect("list");
            all.extend(page.blocks);
            if page.next_page_token.is_empty() {
                return all;
            }
            token = page.next_page_token;
        }
    }

    pub async fn resolve(&self, scope: Scope) -> Result<ResolveBlocksResponse, Status> {
        self.db
            .resolve_blocks(Request::new(ResolveBlocksRequest { scope: Some(scope) }))
            .await
            .map(|r| r.into_inner())
    }

    /// A seeded TEAM, ORG or SYSTEM row, inserted by SQL. `team` is the team
    /// id for a TEAM row and ignored otherwise. Returns the URN.
    pub async fn seed(&self, level: i32, team: &str, name: &str, content: &str) -> String {
        assert!(level != USER, "a seed is a governed row");
        let (origin, seed_key) = match level {
            SYSTEM => (4, format!("system/{name}")),
            ORG => (3, format!("governed/org/{name}")),
            _ => (3, format!("governed/team:{team}/{name}")),
        };
        self.seed_row(level, origin, &seed_key, team, name, content)
            .await
    }

    /// A STARTER row (origin 2, level SYSTEM), inserted by SQL.
    pub async fn seed_starter(&self, name: &str, content: &str) -> String {
        self.seed_row(SYSTEM, 2, &format!("starter/{name}"), "", name, content)
            .await
    }

    /// One seeded row of `origin` with `seed_key`, inserted by SQL.
    pub async fn seed_row(
        &self,
        level: i32,
        origin: i8,
        seed_key: &str,
        team: &str,
        name: &str,
        content: &str,
    ) -> String {
        let (owner_key, team_id, visibility) = if level == TEAM {
            (team, team, 2i8)
        } else {
            ("", "", 3i8)
        };
        let id = format!("yadgar:block:{}", uuid_like());
        sqlx::query(
            "INSERT INTO block (id, project_id, owner_user_id, team_id, visibility, created_by,
                                updated_by, level, owner_key, project_key, name, byte_cap,
                                content, content_bytes, content_sha256, origin, seed_key)
             VALUES (?, '', ?, ?, ?, ?, ?, ?, ?, '', ?, 2048, ?, ?, UNHEX(SHA2(?, 256)), ?, ?)",
        )
        .bind(&id)
        .bind(yadgar_store::SYSTEM_USER_ID)
        .bind(team_id)
        .bind(visibility)
        .bind(yadgar_store::SYSTEM_USER_ID)
        .bind(yadgar_store::SYSTEM_USER_ID)
        .bind(level as i8)
        .bind(owner_key)
        .bind(name)
        .bind(content)
        .bind(content.len() as u32)
        .bind(content)
        .bind(origin)
        .bind(seed_key)
        .execute(&self.pool)
        .await
        .expect("seed");
        id
    }

    pub async fn try_update(&self, req: UpdateBlockRequest) -> Result<Meta, Status> {
        self.db
            .update_block(Request::new(req))
            .await
            .map(|r| r.into_inner().meta.expect("meta"))
    }

    pub async fn try_delete(&self, req: DeleteBlockRequest) -> Result<(), Status> {
        self.db.delete_block(Request::new(req)).await.map(|_| ())
    }

    pub async fn lookup(&self, req: LookupWriteRequest) -> Result<LookupWriteResponse, Status> {
        self.db
            .lookup_write(Request::new(req))
            .await
            .map(|r| r.into_inner())
    }

    /// `(version, byte_cap, content, deleted)` of one row, live or not.
    pub async fn block_row(&self, id: &str) -> (u64, u32, String, bool) {
        let r = sqlx::query(
            "SELECT version, byte_cap, content, deleted_at IS NOT NULL AS gone
               FROM block WHERE id = ?",
        )
        .bind(id)
        .fetch_one(&self.pool)
        .await
        .expect("block row");
        let gone: i64 = r.get("gone");
        (
            r.get("version"),
            r.get("byte_cap"),
            r.get("content"),
            gone == 1,
        )
    }

    /// THE ATTEMPT SEAM (B4). A MyISAM table, which a rollback does not
    /// undo, and a trigger that logs every claim `INSERT` into `block_write`.
    /// The claim is the first statement of every attempt of a write that
    /// carries a key, so one row per attempt. A call with no key takes no
    /// claim and is not counted.
    pub async fn count_attempts(&self) {
        for ddl in [
            "CREATE TABLE attempts (idem_key VARCHAR(255) NOT NULL, rpc VARCHAR(64) NOT NULL) \
             ENGINE=MyISAM",
            "CREATE TRIGGER count_attempts BEFORE INSERT ON block_write FOR EACH ROW \
             INSERT INTO attempts (idem_key, rpc) VALUES (NEW.idem_key, NEW.rpc)",
        ] {
            sqlx::raw_sql(sqlx::AssertSqlSafe(ddl))
                .execute(&self.pool)
                .await
                .expect("attempt seam");
        }
    }

    /// Attempts per key, as the seam logged them.
    pub async fn attempts(&self) -> Vec<(String, i64)> {
        sqlx::query(
            "SELECT idem_key, COUNT(*) AS n FROM attempts GROUP BY idem_key ORDER BY idem_key",
        )
        .fetch_all(&self.pool)
        .await
        .expect("attempts")
        .into_iter()
        .map(|r| (r.get("idem_key"), r.get("n")))
        .collect()
    }

    /// Every attempt the seam logged.
    pub async fn attempt_total(&self) -> i64 {
        sqlx::query("SELECT COUNT(*) AS n FROM attempts")
            .fetch_one(&self.pool)
            .await
            .expect("attempts")
            .get("n")
    }

    /// "Soft-deleted by SQL": `DeleteBlock` is B4's.
    pub async fn soft_delete(&self, id: &str) {
        let done = sqlx::query("UPDATE block SET deleted_at = NOW(6) WHERE id = ?")
            .bind(id)
            .execute(&self.pool)
            .await
            .expect("soft delete");
        assert_eq!(done.rows_affected(), 1, "{id} was soft-deleted");
    }

    /// Live rows of one owner key at one level in one project.
    pub async fn live_count(&self, level: i32, owner_key: &str, project_key: &str) -> i64 {
        sqlx::query(
            "SELECT COUNT(*) AS n FROM block
              WHERE level = ? AND owner_key = ? AND project_key = ? AND deleted_at IS NULL",
        )
        .bind(level as i8)
        .bind(owner_key)
        .bind(project_key)
        .fetch_one(&self.pool)
        .await
        .expect("count")
        .get("n")
    }

    /// Every row, live or not.
    pub async fn row_count(&self) -> i64 {
        sqlx::query("SELECT COUNT(*) AS n FROM block")
            .fetch_one(&self.pool)
            .await
            .expect("count")
            .get("n")
    }

    /// `(block_count, cap_bytes)` of one USER (origin 1) owner row, if it
    /// exists.
    pub async fn owner_row(
        &self,
        level: i32,
        owner_key: &str,
        project_key: &str,
    ) -> Option<(u32, u32)> {
        sqlx::query(
            "SELECT block_count, cap_bytes FROM block_owner
              WHERE level = ? AND owner_key = ? AND project_key = ? AND origin = 1",
        )
        .bind(level as i8)
        .bind(owner_key)
        .bind(project_key)
        .fetch_optional(&self.pool)
        .await
        .expect("owner row")
        .map(|r| (r.get("block_count"), r.get("cap_bytes")))
    }
}

/// A unique 36-character id for a seed, in the UUID shape. Seeds take the
/// seeds plan's UUIDv5 later; the shape is what the tests read.
fn uuid_like() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id() as u64;
    format!(
        "{:08x}-0000-5000-8000-{:012x}",
        pid & 0xffff_ffff,
        n & 0xffff_ffff_ffff
    )
}
