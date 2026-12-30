//! `UpdateBlock` and `DeleteBlock` (B4): the `expect_version` CAS on a live
//! USER row the caller owns, in the caller's project.
//!
//! **ONE TRANSACTION AT REPEATABLE READ, LOCK FIRST (ADR-1852).** The plan's
//! step 2 reads the block row with a plain `SELECT` before the owner lock.
//! That opens a read view, and under `innodb_snapshot_isolation` (MariaDB
//! 11.8) a locking statement that then waits on a row another transaction
//! changes fails with error 1020 (#1230 item 4). This module takes no plain
//! read before a lock:
//! 1. The idempotency claim (`yadgar-store`'s unit, ADR-1620). On a collision
//!    the unit compares the caller fingerprints when both sides carry one, and
//!    the store digests otherwise (ADR-1051 rules 4 and 8).
//! 2. A cap change or a delete only: the owner row lock
//!    ([`budget::lock_owner`]). The owner key `(USER, Scope.user_id,
//!    Scope.project_id)` comes from the scope, so no read names it. Then a
//!    LOCKING read of the block row (`SELECT ... FOR UPDATE`) with the CAS
//!    predicate: it reads the latest committed row, and gives the old cap and
//!    the content size. No row is the CAS refusal, before any budget change.
//!    Then the budget: [`budget::charge`] for a raise, [`budget::release`] for
//!    a decrease or a delete.
//! 3. The CAS `UPDATE block ... WHERE id = ? AND version = ? AND deleted_at IS
//!    NULL AND origin = 1 AND level = 4 AND owner_user_id = ? AND project_key
//!    = ?` (`origin = 1` is seeds SD-B2's wall). A
//!    content-only update has no step 2, so this is its only row lock and its
//!    first read of the row. Zero rows is `FAILED_PRECONDITION` with
//!    [`EDIT_REFUSED`], and the transaction rolls back, step 2 included.
//! 4. The answer, `record`ed under the key, then `COMMIT`.
//!
//! The owner row comes before the block row on every budget-changing path,
//! as in create: a delete that locked the block row first could deadlock
//! against a create that holds the owner row.
//!
//! **ONE REFUSAL TEXT.** A stale version, a missing or deleted id, a seeded
//! row, another user's row and the caller's row in another project are not
//! told apart, and the text names no id. The `SEEDED_READ_ONLY` refusal is the
//! logic tier's (B5).
//!
//! **CONTENT OVER THE CAP.** With `byte_cap` in the mask, the new cap is known
//! before any connection, and step 2 reads the stored content size for a cap
//! alone. A content-only edit reads no cap: the row's `CHECK (content_bytes
//! <= byte_cap)` refuses it with error 4025, which only the CAS maps to
//! `INVALID_ARGUMENT` ([`txn::check_violated`]).

use prost::Message as _;
use sqlx::{MySql, QueryBuilder, Row as _, Transaction};
use tonic::Status;
use yadgar_dial::Deadline;
use yadgar_store::idem::{self, Claim, ClaimTable, Claimed};

mod request;

use request::{over_cap, Delete, Target, Update};

use super::{CLAIM_TABLE, DELETE_BLOCK, UPDATE_BLOCK};
use crate::budget::{self, Owner};
use crate::pb::yadgar::block::v1::*;
use crate::pb::yadgar::common::v1::Scope;
use crate::reach::{RUNTIME, USER};
use crate::read::{columns, row_to_meta};
use crate::service::BlockDb;
use crate::txn::{self, check_violated, Fail, Held, Retry};

/// The one text of every CAS refusal, update and delete alike.
pub const EDIT_REFUSED: &str = "no block of the caller is live at that id and version in this \
     project (version mismatch, not the caller's USER row, or no such row)";

impl BlockDb {
    pub(crate) async fn update(
        &self,
        req: UpdateBlockRequest,
        deadline: Deadline,
    ) -> Result<UpdateBlockResponse, Status> {
        let call = Update::of(&req)?;
        let claim = claim_of(call.scope, call.key, UPDATE_BLOCK, call.caller.as_ref());
        let mut held = txn::acquire(&self.pool, deadline).await?;
        let mut retry = Retry::new(deadline);
        loop {
            match update_once(&mut held, &call, &claim).await {
                Ok(answer) => return Ok(answer),
                Err(Fail::Answer(status)) => return Err(status),
                Err(Fail::Deadlock(e)) => retry.again(&e)?,
            }
        }
    }

    pub(crate) async fn delete(
        &self,
        req: DeleteBlockRequest,
        deadline: Deadline,
    ) -> Result<DeleteBlockResponse, Status> {
        let call = Delete::of(&req)?;
        let claim = claim_of(call.scope, call.key, DELETE_BLOCK, call.caller.as_ref());
        let mut held = txn::acquire(&self.pool, deadline).await?;
        let mut retry = Retry::new(deadline);
        loop {
            match delete_once(&mut held, &call, &claim).await {
                Ok(answer) => return Ok(answer),
                Err(Fail::Answer(status)) => return Err(status),
                Err(Fail::Deadlock(e)) => retry.again(&e)?,
            }
        }
    }
}

fn claim_of<'a>(
    scope: &'a Scope,
    key: &'a str,
    rpc: &'static str,
    caller: Option<&'a [u8; 32]>,
) -> Claim<'a> {
    Claim {
        project_id: &scope.project_id,
        user_id: &scope.user_id,
        key,
        rpc,
        caller,
    }
}

/// Step 1: the claim. `Some` is the first call's answer, replayed.
async fn claim_first<T: prost::Message + Default>(
    tx: &mut Transaction<'_, MySql>,
    claim: &Claim<'_>,
    payload: &[u8],
) -> Result<Option<T>, Fail> {
    let table = ClaimTable::new(CLAIM_TABLE)?;
    match idem::claim(tx, &table, claim, payload).await? {
        Claimed::Fresh => Ok(None),
        Claimed::Replay(stored) => T::decode(stored.as_slice()).map(Some).map_err(|e| {
            tracing::error!(error = %e, "block-db stored an answer it cannot decode");
            Fail::Answer(Status::internal("storage error"))
        }),
        Claimed::Differs => Err(Status::invalid_argument(idem::DIFFERENT_REQUEST).into()),
        Claimed::DifferentOperation => {
            Err(Status::invalid_argument(idem::DIFFERENT_OPERATION).into())
        }
    }
}

/// The owner key of a caller's USER rows in its project (ADR-1688).
fn owner_of(scope: &Scope) -> Owner<'_> {
    Owner {
        level: USER,
        owner_key: &scope.user_id,
        project_key: &scope.project_id,
        origin: RUNTIME,
    }
}

/// Push the CAS predicate. `origin = 1` is the seeds plan's `-db` wall (The
/// lock 3): a seeded row matches zero rows whatever else the predicate says.
fn push_cas(qb: &mut QueryBuilder<MySql>, t: &Target<'_>) {
    qb.push(" WHERE id = ").push_bind(t.id.to_string());
    qb.push(" AND version = ").push_bind(t.version);
    qb.push(format!(
        " AND deleted_at IS NULL AND origin = {RUNTIME} AND level = {USER} AND owner_user_id = "
    ));
    qb.push_bind(t.scope.user_id.clone());
    qb.push(" AND project_key = ")
        .push_bind(t.scope.project_id.clone());
}

/// Step 2's read: the CAS row with `FOR UPDATE`, after the owner lock. `None`
/// is the CAS refusal. Returns `(byte_cap, content_bytes)`.
async fn lock_target(
    tx: &mut Transaction<'_, MySql>,
    t: &Target<'_>,
) -> Result<Option<(u32, u32)>, Fail> {
    let mut qb = QueryBuilder::<MySql>::new("SELECT byte_cap, content_bytes FROM block");
    push_cas(&mut qb, t);
    qb.push(" FOR UPDATE");
    let row = qb.build().fetch_optional(&mut **tx).await?;
    Ok(match row {
        Some(r) => Some((r.try_get("byte_cap")?, r.try_get("content_bytes")?)),
        None => None,
    })
}

/// Step 2's budget move for a cap change from `old` to `new`.
async fn move_cap(
    tx: &mut Transaction<'_, MySql>,
    owner: &Owner<'_>,
    old: u32,
    new: u32,
) -> Result<(), Fail> {
    if new > old {
        budget::charge(tx, owner, 0, new - old).await
    } else if old > new {
        budget::release(tx, owner, 0, old - new).await
    } else {
        Ok(())
    }
}

async fn refuse<T>(tx: Transaction<'_, MySql>, status: Status) -> Result<T, Fail> {
    tx.rollback().await?;
    Err(Fail::Answer(status))
}

/// One update attempt, in one REPEATABLE READ transaction.
async fn update_once(
    held: &mut Held,
    call: &Update<'_>,
    claim: &Claim<'_>,
) -> Result<UpdateBlockResponse, Fail> {
    let mut tx = held.begin().await?;
    if let Some(first) = claim_first(&mut tx, claim, &call.payload).await? {
        tx.rollback().await?;
        return Ok(first);
    }
    let target = call.target();
    if let Some(new_cap) = call.cap {
        let owner = owner_of(call.scope);
        budget::lock_owner(&mut tx, &owner).await?;
        let Some((old_cap, stored)) = lock_target(&mut tx, &target).await? else {
            return refuse(tx, Status::failed_precondition(EDIT_REFUSED)).await;
        };
        let bytes = call.content.map_or(stored as usize, |(c, _)| c.len());
        if bytes > new_cap as usize {
            return refuse(tx, over_cap(bytes, new_cap)).await;
        }
        move_cap(&mut tx, &owner, old_cap, new_cap).await?;
    }

    let mut qb = QueryBuilder::<MySql>::new("UPDATE block SET version = version + 1");
    qb.push(", updated_by = ")
        .push_bind(call.scope.user_id.clone());
    if let Some((content, sha)) = call.content {
        qb.push(", content = ").push_bind(content.to_string());
        qb.push(", content_bytes = ")
            .push_bind(content.len() as u32);
        qb.push(", content_sha256 = ").push_bind(sha.to_vec());
    }
    if let Some(cap) = call.cap {
        qb.push(", byte_cap = ").push_bind(cap);
    }
    push_cas(&mut qb, &target);
    let done = match qb.build().execute(&mut *tx).await {
        Ok(done) => done,
        Err(e) if check_violated(&e) => {
            // Content-only: the row's CHECK (content_bytes <= byte_cap).
            return refuse(
                tx,
                Status::invalid_argument("content is over the block's byte_cap"),
            )
            .await;
        }
        Err(e) => return Err(e.into()),
    };
    if done.rows_affected() == 0 {
        return refuse(tx, Status::failed_precondition(EDIT_REFUSED)).await;
    }

    // AUDIT: `columns` is this crate's fixed column list; the id is bound.
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {} FROM block WHERE id = ?",
        columns("")
    )))
    .bind(call.id)
    .fetch_one(&mut *tx)
    .await?;
    let answer = UpdateBlockResponse {
        meta: Some(row_to_meta(&row)?),
    };
    let table = ClaimTable::new(CLAIM_TABLE)?;
    idem::record(&mut tx, &table, claim, &answer.encode_to_vec()).await?;
    tx.commit().await?;
    Ok(answer)
}

/// One delete attempt, in one REPEATABLE READ transaction. Soft (D26): the
/// tombstone frees the name (`live_name`) and bumps the version; B8's sweep
/// erases it later and does not touch `block_owner`.
async fn delete_once(
    held: &mut Held,
    call: &Delete<'_>,
    claim: &Claim<'_>,
) -> Result<DeleteBlockResponse, Fail> {
    let mut tx = held.begin().await?;
    if let Some(first) = claim_first(&mut tx, claim, &call.payload).await? {
        tx.rollback().await?;
        return Ok(first);
    }
    let target = Target {
        id: call.id,
        version: call.expect_version,
        scope: call.scope,
    };
    let owner = owner_of(call.scope);
    budget::lock_owner(&mut tx, &owner).await?;
    let Some((cap, _)) = lock_target(&mut tx, &target).await? else {
        return refuse(tx, Status::failed_precondition(EDIT_REFUSED)).await;
    };
    budget::release(&mut tx, &owner, 1, cap).await?;

    let mut qb = QueryBuilder::<MySql>::new(
        "UPDATE block SET deleted_at = CURRENT_TIMESTAMP, version = version + 1",
    );
    qb.push(", updated_by = ")
        .push_bind(call.scope.user_id.clone());
    push_cas(&mut qb, &target);
    if qb.build().execute(&mut *tx).await?.rows_affected() == 0 {
        return refuse(tx, Status::failed_precondition(EDIT_REFUSED)).await;
    }

    let answer = DeleteBlockResponse {};
    let table = ClaimTable::new(CLAIM_TABLE)?;
    idem::record(&mut tx, &table, claim, &answer.encode_to_vec()).await?;
    tx.commit().await?;
    Ok(answer)
}
