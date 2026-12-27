//! The B3 fixture: scope `S1`, the seeded rows, and one call per RPC.
//!
//! `S1` is user `u1`, project `acme/a`, teams `["t1","t2"]` and
//! `owner_reads_own_record` stated `ON` (`plans/the-block-module.md`, B3).
//! A "seed" is a direct SQL `INSERT` of a TEAM, ORG or SYSTEM row, owned by
//! the seeded owner (ADR-1623), with an empty `project_key`: no RPC writes
//! such a row.

use sqlx::Row as _;
use tonic::{Request, Status};
use yadgar_block_db::pb::yadgar::block::v1::block_db_service_server::BlockDbService as _;
use yadgar_block_db::pb::yadgar::block::v1::*;
use yadgar_block_db::pb::yadgar::common::v1::{
    Idempotency, InheritedSetting, Level, Scope, SettingValue,
};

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
        let (owner_key, team_id, visibility) = if level == TEAM {
            (team, team, 2i8)
        } else {
            ("", "", 3i8)
        };
        let id = format!("yadgar:block:{}", uuid_like());
        sqlx::query(
            "INSERT INTO block (id, project_id, owner_user_id, team_id, visibility, created_by,
                                updated_by, level, owner_key, project_key, name, byte_cap,
                                content, content_bytes, content_sha256)
             VALUES (?, '', ?, ?, ?, ?, ?, ?, ?, '', ?, 2048, ?, ?, UNHEX(SHA2(?, 256)))",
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
        .execute(&self.pool)
        .await
        .expect("seed");
        id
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

    /// `(block_count, cap_bytes)` of one owner row, if it exists.
    pub async fn owner_row(
        &self,
        level: i32,
        owner_key: &str,
        project_key: &str,
    ) -> Option<(u32, u32)> {
        sqlx::query(
            "SELECT block_count, cap_bytes FROM block_owner
              WHERE level = ? AND owner_key = ? AND project_key = ?",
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
