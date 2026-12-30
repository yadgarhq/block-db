//! The SD-B2 fixtures (`plans/the-seeds-module.md`, SD-B2).
//!
//! - Scope `Z` is the seeder's principal `U0` (ADR-1623, OR6 (a)), request id
//!   `r1`.
//! - `b(seed_key, …)` is a declared block. Its level, team and name come from
//!   the seed key, as the seeder builds the key.
//! - A sync goes through [`BlockDb::sync_as`] with `block`'s leaf name;
//!   `tests/sync_caller.rs` proves the handler reads that name off a real
//!   client certificate.
//! - `u1` is a member of team `backend` (`yadgar:team:backend`), `u2` of no
//!   team, as the stage's context states.

use sqlx::Row as _;
use tonic::Status;
use yadgar_block_db::pb::yadgar::block::v1::*;
use yadgar_block_db::pb::yadgar::common::v1::{Level, Origin, Scope};
use yadgar_dial::Deadline;

use super::{scope_of, World, P_A};

/// ADR-1623's user, the owner of every seeded row.
pub const U0: &str = yadgar_store::SYSTEM_USER_ID;
/// `block`'s client leaf, the one caller the sync admits.
pub const SYNC_CALLER: &str = "block-caller";
pub const BACKEND: &str = "yadgar:team:backend";
pub const FRONTEND: &str = "yadgar:team:frontend";

pub const GOVERNED: Origin = Origin::Governed;
pub const SYSTEM_ORIGIN: Origin = Origin::System;
pub const STARTER: Origin = Origin::Starter;

/// `Z`.
pub fn z() -> Option<Scope> {
    Some(Scope {
        user_id: U0.into(),
        request_id: "r1".into(),
        ..Default::default()
    })
}

/// `u1` in `acme/a`, a member of `backend`.
pub fn u1() -> Scope {
    scope_of("u1", P_A, &[BACKEND])
}

/// `u1` in `acme/a`, a member of `backend` and `frontend`.
pub fn u1_both() -> Scope {
    scope_of("u1", P_A, &[BACKEND, FRONTEND])
}

/// `u2` in `acme/a`, a member of no team.
pub fn u2() -> Scope {
    scope_of("u2", P_A, &[])
}

/// `b(seed_key)` with `byte_cap` and `content`. The seed key is
/// `system/<name>`, `starter/<name>` or `governed/<org|team:<t>>/<name>`.
pub fn b(seed_key: &str, byte_cap: u32, content: &str) -> DeclaredBlock {
    let parts: Vec<&str> = seed_key.split('/').collect();
    let (level, team_id, name) = match parts.as_slice() {
        ["governed", "org", name] => (Level::Org, String::new(), *name),
        ["governed", owner, name] => {
            let team = owner.strip_prefix("team:").expect("governed/team:<t>");
            (Level::Team, format!("yadgar:team:{team}"), *name)
        }
        [_, name] => (Level::System, String::new(), *name),
        _ => panic!("not a seed key: {seed_key}"),
    };
    DeclaredBlock {
        seed_key: seed_key.into(),
        level: level as i32,
        team_id,
        name: name.into(),
        byte_cap,
        content: content.into(),
    }
}

/// `b(seed_key)` with a 64-byte cap and the content `c`.
pub fn bc(seed_key: &str) -> DeclaredBlock {
    b(seed_key, 64, "c")
}

/// A request of `origin` under `Z`.
pub fn sync_req(
    origin: Origin,
    blocks: Vec<DeclaredBlock>,
    allow_mass_removal: bool,
) -> SyncBlocksRequest {
    SyncBlocksRequest {
        scope: z(),
        origin: origin as i32,
        blocks,
        allow_mass_removal,
        corpus_digest: String::new(),
    }
}

/// `(inserted, updated, restored, removed, unchanged, declared)`.
pub fn counts(r: &SyncBlocksResponse) -> (u32, u32, u32, u32, u32, u32) {
    (
        r.inserted,
        r.updated,
        r.restored,
        r.removed,
        r.unchanged,
        r.declared,
    )
}

/// The row id a seed key derives (the seeds plan, Identity), from the
/// literal namespace, not from the crate's constant.
pub fn seeded_id(seed_key: &str) -> String {
    const NS: uuid::Uuid = uuid::uuid!("633306da-aa3e-5a0a-82b5-f7e42a69df53");
    format!(
        "yadgar:block:{}",
        uuid::Uuid::new_v5(&NS, seed_key.as_bytes())
    )
}

/// One stored row, as the sync criteria read it.
#[derive(Debug, Clone, PartialEq)]
pub struct Stored {
    pub id: String,
    pub origin: i8,
    pub level: i8,
    pub seed_key: Option<String>,
    pub owner_user_id: String,
    pub created_by: String,
    pub updated_by: String,
    pub team_id: String,
    pub owner_key: String,
    pub project_id: String,
    pub project_key: String,
    pub visibility: i8,
    pub version: u64,
    pub deleted: bool,
    pub name: String,
    pub byte_cap: u32,
    pub content: String,
}

/// One `block_owner` row: `(level, origin, owner_key, project_key, count,
/// cap_bytes)`.
pub type OwnerRow = (i8, i8, String, String, u32, u32);

impl World {
    /// `SyncBlocks` as `block`'s leaf.
    pub async fn sync(&self, req: SyncBlocksRequest) -> Result<SyncBlocksResponse, Status> {
        self.db
            .sync_as(Some(SYNC_CALLER), req, Deadline::none())
            .await
    }

    /// Every row, by id: what "nothing changes" compares.
    pub async fn stored(&self) -> Vec<Stored> {
        sqlx::query(
            "SELECT id, origin, level, seed_key, owner_user_id, created_by, updated_by, team_id, \
             owner_key, project_id, project_key, visibility, version, \
             deleted_at IS NOT NULL AS gone, name, byte_cap, content FROM block ORDER BY id",
        )
        .fetch_all(&self.pool)
        .await
        .expect("rows")
        .iter()
        .map(|r| Stored {
            id: r.get("id"),
            origin: r.get("origin"),
            level: r.get("level"),
            seed_key: r.get("seed_key"),
            owner_user_id: r.get("owner_user_id"),
            created_by: r.get("created_by"),
            updated_by: r.get("updated_by"),
            team_id: r.get("team_id"),
            owner_key: r.get("owner_key"),
            project_id: r.get("project_id"),
            project_key: r.get("project_key"),
            visibility: r.get("visibility"),
            version: r.get("version"),
            deleted: r.get::<i64, _>("gone") != 0,
            name: r.get("name"),
            byte_cap: r.get("byte_cap"),
            content: r.get("content"),
        })
        .collect()
    }

    /// The stored row `id`.
    pub async fn stored_row(&self, id: &str) -> Stored {
        self.stored()
            .await
            .into_iter()
            .find(|s| s.id == id)
            .unwrap_or_else(|| panic!("no row {id}"))
    }

    /// Every `block_owner` row, in key order.
    pub async fn owner_rows(&self) -> Vec<OwnerRow> {
        sqlx::query(
            "SELECT level, origin, owner_key, project_key, block_count, cap_bytes \
             FROM block_owner ORDER BY level, owner_key, project_key, origin",
        )
        .fetch_all(&self.pool)
        .await
        .expect("owner rows")
        .iter()
        .map(|r| {
            (
                r.get("level"),
                r.get("origin"),
                r.get("owner_key"),
                r.get("project_key"),
                r.get("block_count"),
                r.get("cap_bytes"),
            )
        })
        .collect()
    }

    /// A USER row of `user` in `project` named `name`, inserted by SQL (the
    /// ladder criterion's "inserted by SQL": a create of a governed name is
    /// refused at the RPC).
    pub async fn user_row(&self, user: &str, project: &str, name: &str, content: &str) -> String {
        let id = format!("yadgar:block:user-{user}-{project}-{name}");
        sqlx::query(
            "INSERT INTO block (id, project_id, owner_user_id, team_id, visibility, created_by, \
             updated_by, level, owner_key, project_key, name, byte_cap, content, content_bytes, \
             content_sha256) VALUES (?, ?, ?, '', 1, ?, ?, 4, ?, ?, ?, 2048, ?, ?, \
             UNHEX(SHA2(?, 256)))",
        )
        .bind(&id)
        .bind(project)
        .bind(user)
        .bind(user)
        .bind(user)
        .bind(user)
        .bind(project)
        .bind(name)
        .bind(content)
        .bind(content.len() as u32)
        .bind(content)
        .execute(&self.pool)
        .await
        .expect("user row");
        id
    }
}
