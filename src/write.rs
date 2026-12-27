//! `CreateBlock`: one USER row, under the owner budget, in one transaction.
//!
//! **THE ROW.** `level` USER (4, `common.v1.Level`), `owner_key` =
//! `owner_user_id` = `Scope.user_id`, `project_key` = `Meta.project_id` =
//! `Scope.project_id` (ADR-1688), `visibility` PRIVATE, id
//! `yadgar:block:<uuidv7>`, version 1.
//!
//! **THE BOUNDS, BEFORE ANY CONNECTION.** The name is
//! `^[a-z][a-z0-9_-]{0,63}$` (ADR-1640). `byte_cap` is 1 to 8,192, and 0 means
//! 2,048 (ADR-1689). The content is at most `byte_cap` UTF-8 bytes. The
//! idempotency key is at most 255 characters, the claim column's width. Each
//! is `INVALID_ARGUMENT`.
//!
//! **ONE TRANSACTION AT REPEATABLE READ, IN THIS ORDER** (the plan's
//! "Transactions and lock order"; see `budget` for why no plain read comes
//! before step 2):
//! 1. The idempotency claim (`yadgar-store`'s unit, ADR-1620). A committed key
//!    replays its first answer; the same key with another request is
//!    `INVALID_ARGUMENT`. The replay lasts while the claim lives: B8's sweep
//!    deletes claims after `retention.claimDays` (ADR-1722 BGQ11).
//! 2. The owner row lock (`budget::lock_owner`).
//! 3. A live row of the name for the same owner and project is
//!    `ALREADY_EXISTS`, naming its URN.
//! 4. A live SYSTEM, ORG or caller's TEAM row of the name is `ALREADY_EXISTS`,
//!    naming that row's URN (BQ12, decided: seeds OR4 (c)). A governed row
//!    that arrives after the create still shadows the USER row.
//! 5. The budget (`budget::charge`): `RESOURCE_EXHAUSTED` `BLOCK_BUDGET:`.
//! 6. The `INSERT`. The unique key is the last duplicate check (1062 is
//!    `ALREADY_EXISTS`).
//!
//! A refusal returns before `record`, so its claim rolls back with it and the
//! key stays fresh. A deadlock (1213) runs the whole transaction again, at
//! most three times, then answers `UNAVAILABLE`; a lock wait timeout (1205) is
//! `UNAVAILABLE` at once (ADR-1616).

use prost::Message as _;
use sha2::{Digest, Sha256};
use sqlx::Row as _;
use tonic::Status;
use yadgar_dial::Deadline;
use yadgar_store::idem::{self, Claim, ClaimTable, Claimed};

use crate::budget::{self, Owner};
use crate::pb::yadgar::block::v1::{CreateBlockRequest, CreateBlockResponse};
use crate::pb::yadgar::common::v1::{Scope, Visibility};
use crate::reach::{scope_of, ORG, SYSTEM, TEAM, USER};
use crate::read::{columns, row_to_meta};
use crate::service::BlockDb;
use crate::txn::{self, duplicate, Fail, Held, Retry};

/// The claim table (`schema.rs`, migration 3).
pub const CLAIM_TABLE: &str = "block_write";

mod edit;

pub use edit::EDIT_REFUSED;

/// The rpc names a claim records (D9: a key used for another RPC is refused).
pub const CREATE_BLOCK: &str = "CreateBlock";
pub const UPDATE_BLOCK: &str = "UpdateBlock";
pub const DELETE_BLOCK: &str = "DeleteBlock";

/// The cap a create with `byte_cap` 0 gets (ADR-1689).
pub const DEFAULT_CAP: u32 = 2_048; // ADR-0569-EXCEPTION(CB): a ruled contract bound (ADR-1689), not a knob.
/// The largest cap (ADR-1689; the `CHECK` on `block.byte_cap`).
pub const MAX_CAP: u32 = 8_192; // ADR-0569-EXCEPTION(CB): a ruled contract bound (ADR-1689), not a knob.
/// The width of `block_write.idem_key`.
pub const MAX_KEY_CHARS: usize = 255; // ADR-0569-EXCEPTION(CB): the claim column's width (B2), not a knob.

/// Whether `name` matches `^[a-z][a-z0-9_-]{0,63}$` (ADR-1640).
pub fn valid_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    (1..=64).contains(&bytes.len())
        && bytes[0].is_ascii_lowercase()
        && bytes[1..]
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-'))
}

/// A create as the transaction needs it, checked.
struct Create<'a> {
    scope: &'a Scope,
    key: &'a str,
    name: &'a str,
    byte_cap: u32,
    content: &'a str,
    /// D9's payload: name, byte_cap as sent, and content. Not the scope (the
    /// claim's key) and not the key.
    payload: Vec<u8>,
}

fn check(req: &CreateBlockRequest) -> Result<Create<'_>, Status> {
    let scope = scope_of(&req.scope)?;
    let key = req.idempotency.as_ref().map_or("", |i| i.key.as_str());
    if key.chars().count() > MAX_KEY_CHARS {
        return Err(Status::invalid_argument(format!(
            "the idempotency key is over {MAX_KEY_CHARS} characters"
        )));
    }
    if !valid_name(&req.name) {
        return Err(Status::invalid_argument(format!(
            "name {:?} does not match ^[a-z][a-z0-9_-]{{0,63}}$ (ADR-1640)",
            req.name
        )));
    }
    let byte_cap = match req.byte_cap {
        0 => DEFAULT_CAP,
        n if n > MAX_CAP => {
            return Err(Status::invalid_argument(format!(
                "byte_cap {n} is over {MAX_CAP} (ADR-1689)"
            )))
        }
        n => n,
    };
    if req.content.len() > byte_cap as usize {
        return Err(Status::invalid_argument(format!(
            "content is {} bytes, over its byte_cap of {byte_cap}",
            req.content.len()
        )));
    }
    let payload = CreateBlockRequest {
        name: req.name.clone(),
        byte_cap: req.byte_cap,
        content: req.content.clone(),
        ..Default::default()
    }
    .encode_to_vec();
    Ok(Create {
        scope,
        key,
        name: &req.name,
        byte_cap,
        content: &req.content,
        payload,
    })
}

impl BlockDb {
    pub(crate) async fn create(
        &self,
        req: CreateBlockRequest,
        deadline: Deadline,
    ) -> Result<CreateBlockResponse, Status> {
        let call = check(&req)?;
        let mut held = txn::acquire(&self.pool, deadline).await?;
        let mut retry = Retry::new(deadline);
        loop {
            match once(&mut held, &call).await {
                Ok(response) => return Ok(response),
                Err(Fail::Answer(status)) => return Err(status),
                Err(Fail::Deadlock(e)) => retry.again(&e)?,
            }
        }
    }
}

/// One attempt, in one transaction.
async fn once(held: &mut Held, call: &Create<'_>) -> Result<CreateBlockResponse, Fail> {
    let scope = call.scope;
    let table = ClaimTable::new(CLAIM_TABLE)?;
    let claim = Claim {
        project_id: &scope.project_id,
        user_id: &scope.user_id,
        key: call.key,
        rpc: CREATE_BLOCK,
        caller: None,
    };
    let mut tx = held.begin().await?;

    // 1. The claim.
    match idem::claim(&mut tx, &table, &claim, &call.payload).await? {
        Claimed::Fresh => {}
        Claimed::Replay(stored) => {
            tx.rollback().await?;
            return CreateBlockResponse::decode(stored.as_slice()).map_err(|e| {
                tracing::error!(error = %e, "block-db stored a create answer it cannot decode");
                Fail::Answer(Status::internal("storage error"))
            });
        }
        Claimed::Differs => return Err(Status::invalid_argument(idem::DIFFERENT_REQUEST).into()),
        Claimed::DifferentOperation => {
            return Err(Status::invalid_argument(idem::DIFFERENT_OPERATION).into())
        }
    }

    // 2. The owner row, before any block row.
    let owner = Owner {
        level: USER,
        owner_key: &scope.user_id,
        project_key: &scope.project_id,
    };
    budget::lock_owner(&mut tx, &owner).await?;

    // 3 and 4. The name is free for this owner and in the caller's reach.
    name_free(&mut tx, scope, call.name).await?;

    // 5. The budget.
    budget::charge(&mut tx, &owner, 1, call.byte_cap).await?;

    // 6. The row.
    let id = format!("yadgar:block:{}", uuid::Uuid::now_v7());
    let sha: [u8; 32] = Sha256::digest(call.content.as_bytes()).into();
    let inserted = sqlx::query(
        "INSERT INTO block (id, version, project_id, owner_user_id, team_id, visibility,
                            created_by, updated_by, level, owner_key, project_key, name,
                            byte_cap, content, content_bytes, content_sha256)
         VALUES (?, 1, ?, ?, '', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(&id)
    .bind(&scope.project_id)
    .bind(&scope.user_id)
    .bind(Visibility::Private as i8)
    .bind(&scope.user_id)
    .bind(&scope.user_id)
    .bind(USER)
    .bind(&scope.user_id)
    .bind(&scope.project_id)
    .bind(call.name)
    .bind(call.byte_cap)
    .bind(call.content)
    .bind(call.content.len() as u32)
    .bind(&sha[..])
    .execute(&mut *tx)
    .await;
    match inserted {
        Ok(_) => {}
        Err(e) if duplicate(&e) => {
            return Err(Status::already_exists(format!(
                "block {:?} already exists in this project",
                call.name
            ))
            .into())
        }
        Err(e) => return Err(e.into()),
    }

    // AUDIT: `columns` is this crate's fixed column list; the id is bound.
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {} FROM block WHERE id = ?",
        columns("")
    )))
    .bind(&id)
    .fetch_one(&mut *tx)
    .await?;
    let response = CreateBlockResponse {
        meta: Some(row_to_meta(&row)?),
    };
    idem::record(&mut tx, &table, &claim, &response.encode_to_vec()).await?;
    tx.commit().await?;
    Ok(response)
}

/// Steps 3 and 4: `ALREADY_EXISTS` when a live row of `name` exists for this
/// owner and project, or a live SYSTEM, ORG or caller's TEAM row holds it.
/// Both reads come after the owner lock (see `budget`).
async fn name_free(
    tx: &mut sqlx::Transaction<'_, sqlx::MySql>,
    scope: &Scope,
    name: &str,
) -> Result<(), Fail> {
    // 3. The same name, live, for this owner and project. Read after the
    //    lock, so a create of this owner that committed first is seen.
    let own: Option<String> = sqlx::query(
        "SELECT id FROM block
          WHERE level = ? AND owner_key = ? AND project_key = ? AND live_name = ?",
    )
    .bind(USER)
    .bind(&scope.user_id)
    .bind(&scope.project_id)
    .bind(name)
    .fetch_optional(&mut **tx)
    .await?
    .map(|r| r.try_get("id"))
    .transpose()?;
    if let Some(id) = own {
        return Err(Status::already_exists(format!(
            "block {:?} already exists in this project: {id}",
            name
        ))
        .into());
    }

    // 4. BQ12: a governed row of the name in the caller's reach.
    if let Some((id, level)) = governed(tx, scope, name).await? {
        let level = match level {
            SYSTEM => "SYSTEM",
            ORG => "ORG",
            _ => "TEAM",
        };
        return Err(Status::already_exists(format!(
            "block {:?} is held by the {level} block {id}; a USER block cannot overlay it \
             under the same name (ADR-1618)",
            name
        ))
        .into());
    }
    Ok(())
}

/// The first live SYSTEM, ORG or caller's TEAM row of `name`, in that order.
/// An empty team list drops the TEAM arm, never `IN ()`.
async fn governed(
    tx: &mut sqlx::Transaction<'_, sqlx::MySql>,
    scope: &Scope,
    name: &str,
) -> Result<Option<(String, i8)>, Fail> {
    let team_arm = if scope.team_ids.is_empty() {
        String::new()
    } else {
        let holes = vec!["?"; scope.team_ids.len()].join(", ");
        format!(" OR (level = {TEAM} AND owner_key IN ({holes}) AND project_key = '')")
    };
    // AUDIT: only level numbers and placeholders are interpolated.
    let mut query = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT id, level FROM block
          WHERE live_name = ?
            AND ((level IN ({SYSTEM}, {ORG}) AND owner_key = '' AND project_key = ''){team_arm})
          ORDER BY level, owner_key LIMIT 1"
    )))
    .bind(name);
    for team in &scope.team_ids {
        query = query.bind(team);
    }
    let row = query.fetch_optional(&mut **tx).await?;
    Ok(match row {
        Some(r) => Some((r.try_get("id")?, r.try_get("level")?)),
        None => None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_name_rule_is_adr_1640s() {
        for ok in [
            "gotchas",
            "capture-routing",
            "a-b",
            "a_b",
            "a",
            &"a".repeat(64),
        ] {
            assert!(valid_name(ok), "{ok:?}");
        }
        for bad in ["Gotchas", "9x", "-a", "_a", "a b", "", "ü", &"a".repeat(65)] {
            assert!(!valid_name(bad), "{bad:?}");
        }
    }
}
