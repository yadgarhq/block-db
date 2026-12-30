//! The owner budget (ADR-1689) and the owner row lock.
//!
//! For one `(level, owner_key, project_key, origin)`: at most [`MAX_BLOCKS`]
//! live blocks, and the sum of their `byte_cap` at most [`MAX_CAP_BYTES`]
//! bytes. `origin` joined the key in seeds SD-B2 (migration 9): a SYSTEM and a
//! STARTER owner share level 1 and the empty keys, and each has its own
//! budget. Every runtime path here names a USER owner, origin 1; `SyncBlocks`
//! keeps the seeded owners' rows (`crate::sync`).
//! The check is on caps, not on content, so only a create or a cap change can
//! fail it.
//!
//! **THE OWNER ROW IS TAKEN BEFORE ANY BLOCK ROW** (the plan's "Transactions
//! and lock order", step 3). [`lock_owner`] is one
//! `INSERT ... ON DUPLICATE KEY UPDATE`: it takes the exclusive lock on the
//! owner row whether the row existed or not, with no locking read of a
//! missing row and no shared-then-exclusive upgrade. This is task-db's
//! `allocate_number` shape (`src/write.rs:102-168`), raced there by four
//! connections on a fresh key. An `INSERT IGNORE` would take a shared lock on
//! an existing row, and three or more creates would deadlock on the upgrade.
//!
//! **NO PLAIN READ COMES BEFORE THE LOCK.** The transaction runs at REPEATABLE
//! READ and MariaDB 11.8 runs with `innodb_snapshot_isolation=ON`: a plain
//! `SELECT` opens a read view, and a write that then waits on the owner row
//! fails with error 1020 once the holder commits. So the claim (an `INSERT`)
//! and this lock come first, and the reads that name a URN come after it.
//! Measured in B4 on MariaDB 11.8.9: with a plain read put before this lock,
//! `tests/concurrency.rs`
//! `a_delete_behind_an_uncommitted_owner_change_succeeds_once_committed` gets
//! 1020 on `block_owner`, and a plain read before a `FOR UPDATE` or a CAS on
//! the block row gets 1020 on `block` (ADR-1852).

use sqlx::{MySql, Row as _, Transaction};
use tonic::Status;

use crate::txn::Fail;

/// The most live blocks one owner key holds (ADR-1689).
pub const MAX_BLOCKS: u32 = 10; // ADR-0569-EXCEPTION(CB): a ruled contract bound (ADR-1689), not a knob.
/// The most capped bytes one owner key holds (ADR-1689).
pub const MAX_CAP_BYTES: u32 = 16_384; // ADR-0569-EXCEPTION(CB): a ruled contract bound (ADR-1689), not a knob.

/// The reason token of a refusal over the budget (ADR-1625, `common.proto`).
pub const BLOCK_BUDGET: &str = "BLOCK_BUDGET";

/// One owner key: the budget's unit and the lock's row.
pub struct Owner<'a> {
    pub level: i8,
    pub owner_key: &'a str,
    pub project_key: &'a str,
    /// `common.v1.Origin`: 1 (USER) on every runtime path.
    pub origin: i8,
}

/// Take the exclusive lock on the owner row, creating it at zero if absent.
pub async fn lock_owner(tx: &mut Transaction<'_, MySql>, owner: &Owner<'_>) -> Result<(), Fail> {
    sqlx::query(
        "INSERT INTO block_owner (level, owner_key, project_key, origin, block_count, cap_bytes)
         VALUES (?, ?, ?, ?, 0, 0)
         ON DUPLICATE KEY UPDATE block_count = block_count",
    )
    .bind(owner.level)
    .bind(owner.owner_key)
    .bind(owner.project_key)
    .bind(owner.origin)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Add `blocks` blocks and `cap` capped bytes to the owner row this
/// transaction holds, or refuse with `RESOURCE_EXHAUSTED` `BLOCK_BUDGET:`.
///
/// One conditional `UPDATE`; zero rows means the budget would be exceeded.
/// The refusal's values are read with `FOR UPDATE`, the latest committed row,
/// which this transaction already holds: a plain read would see the snapshot.
pub async fn charge(
    tx: &mut Transaction<'_, MySql>,
    owner: &Owner<'_>,
    blocks: u32,
    cap: u32,
) -> Result<(), Fail> {
    let done = sqlx::query(
        "UPDATE block_owner SET block_count = block_count + ?, cap_bytes = cap_bytes + ?
          WHERE level = ? AND owner_key = ? AND project_key = ? AND origin = ?
            AND block_count + ? <= ? AND cap_bytes + ? <= ?",
    )
    .bind(blocks)
    .bind(cap)
    .bind(owner.level)
    .bind(owner.owner_key)
    .bind(owner.project_key)
    .bind(owner.origin)
    .bind(blocks)
    .bind(MAX_BLOCKS)
    .bind(cap)
    .bind(MAX_CAP_BYTES)
    .execute(&mut **tx)
    .await?;
    if done.rows_affected() == 1 {
        return Ok(());
    }
    let row = sqlx::query(
        "SELECT block_count, cap_bytes FROM block_owner
          WHERE level = ? AND owner_key = ? AND project_key = ? AND origin = ? FOR UPDATE",
    )
    .bind(owner.level)
    .bind(owner.owner_key)
    .bind(owner.project_key)
    .bind(owner.origin)
    .fetch_one(&mut **tx)
    .await?;
    let count: u32 = row.try_get("block_count")?;
    let bytes: u32 = row.try_get("cap_bytes")?;
    Err(Fail::Answer(exhausted(count, bytes)))
}

/// Take `blocks` blocks and `cap` capped bytes off the owner row this
/// transaction holds: a delete (1 and its cap) or a cap decrease (0 and the
/// difference).
///
/// A separate statement from [`charge`], not a signed delta: the columns are
/// `INT UNSIGNED`, and a subtraction below zero is an engine error, not a
/// refusal. The `>=` guard keeps the statement from reaching one. Zero rows
/// means the row holds less than a live block's cap, which only a broken
/// invariant gives: logged, and an opaque `INTERNAL`.
pub async fn release(
    tx: &mut Transaction<'_, MySql>,
    owner: &Owner<'_>,
    blocks: u32,
    cap: u32,
) -> Result<(), Fail> {
    let done = sqlx::query(
        "UPDATE block_owner SET block_count = block_count - ?, cap_bytes = cap_bytes - ?
          WHERE level = ? AND owner_key = ? AND project_key = ? AND origin = ?
            AND block_count >= ? AND cap_bytes >= ?",
    )
    .bind(blocks)
    .bind(cap)
    .bind(owner.level)
    .bind(owner.owner_key)
    .bind(owner.project_key)
    .bind(owner.origin)
    .bind(blocks)
    .bind(cap)
    .execute(&mut **tx)
    .await?;
    if done.rows_affected() == 1 {
        return Ok(());
    }
    tracing::error!(
        blocks,
        cap,
        "block-db owner row holds less than the blocks it releases"
    );
    Err(Fail::Answer(Status::internal("storage error")))
}

/// `BLOCK_BUDGET: <n> blocks, <b> of 16384 bytes`, with the values before the
/// write (the plan's "Transactions and lock order", step 3).
pub fn exhausted(count: u32, bytes: u32) -> Status {
    Status::resource_exhausted(format!(
        "{BLOCK_BUDGET}: {count} blocks, {bytes} of {MAX_CAP_BYTES} bytes; \
         at most {MAX_BLOCKS} blocks and {MAX_CAP_BYTES} capped bytes per owner and project"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_message_carries_the_values_before_the_write() {
        let s = exhausted(10, 10);
        assert_eq!(s.code(), tonic::Code::ResourceExhausted);
        assert!(s
            .message()
            .starts_with("BLOCK_BUDGET: 10 blocks, 10 of 16384 bytes"));
        assert!(exhausted(2, 16384)
            .message()
            .contains("16384 of 16384 bytes"));
    }
}
