//! `SyncBlocks` (seeds SD-B2): the whole set of one origin, applied in ONE
//! transaction (D5), the only writer of SYSTEM, GOVERNED and STARTER rows
//! (ADR-1707).
//!
//! # The order (`plans/the-seeds-module.md`, The sync verb)
//!
//! 1. **The caller.** `block`'s leaf only ([`crate::caller`]), before
//!    anything else, so a refused caller takes no connection.
//! 2. **The whole request, validated** ([`declared`]), the owner budget
//!    included. Any refusal names the seed key and its index and writes
//!    nothing.
//! 3. **The sentinel lock**, the transaction's first statement:
//!    `INSERT INTO block_sync_lock (id) VALUES (1) ON DUPLICATE KEY UPDATE
//!    id = id`. It takes the exclusive lock on row 1 whether the row exists
//!    or not, the shape of `budget::lock_owner`, so no migration seeds the
//!    row (an argocd E4 class D seed would wait for a human) and two first
//!    syncs into an empty store still serialise. The row it creates on the
//!    first sync is the only thing the lock needs.
//! 4. **The read**: every row of this origin, live or deleted, `FOR UPDATE` in
//!    `seed_key` order, over the `seed_key` index range of the origin's prefix
//!    (a USER row has a NULL key and is outside it).
//! 5. **The mass-removal guard** (ADR-1706), decided before a single write,
//!    over the LIVE rows of this origin.
//! 6. **The writes**: removals first, then updates and restores, then inserts;
//!    then the owner rows of this origin (`block_owner`, whose key includes
//!    `origin`), set to the declared set's count and cap sum per owner, 0 for
//!    an owner the set no longer names; then the commit. Every declared entry
//!    lands in exactly one of `inserted`, `updated`, `restored` and
//!    `unchanged`.
//!
//! # Isolation, lock order and 1213
//!
//! READ COMMITTED, as the plan's step 2 reads ([`crate::txn::Held::
//! begin_read_committed`] says why). The first statement is a lock and every
//! read is a locking read, so ADR-1852's default order holds too: no snapshot
//! exists for MariaDB 11.8's snapshot isolation to refuse (error 1020).
//!
//! The sync locks the sentinel, then `block` rows of seeded origins, then
//! `block_owner` rows of seeded origins. A live write locks a USER owner row
//! (origin 1), then one USER `block` row. The two sets are disjoint, so the
//! two cannot form a cycle. A 1213 rolls the whole transaction back, so the
//! sync runs again from the sentinel lock, at most 3 times, then answers
//! `UNAVAILABLE`; a 1205 answers `UNAVAILABLE` at once (ADR-1616,
//! [`crate::txn`]).
//!
//! # No D9 key, no `expect_version`
//!
//! Idempotent by CONVERGENCE (`SyncBlocksRequest`): the same set twice
//! changes nothing the second time and moves no `version`. So there is no
//! claim and no `block_write` row for this verb.

use std::collections::{BTreeMap, HashMap, HashSet};

use sqlx::{MySql, Row as _, Transaction};
use tonic::Status;
use yadgar_dial::Deadline;
use yadgar_store::SYSTEM_USER_ID;

use crate::caller;
use crate::pb::yadgar::block::v1::{SyncBlocksRequest, SyncBlocksResponse};
use crate::pb::yadgar::common::v1::Origin;
use crate::service::BlockDb;
use crate::txn::{self, internal, Fail, Held, Retry};

pub mod declared;

use declared::Entry;

/// The checked request: its origin, its entries in `seed_key` order, and the
/// guard's flag (false is the guard ON).
struct Set {
    origin: Origin,
    entries: Vec<Entry>,
    allow_mass_removal: bool,
}

/// One stored row of the origin, as the read in step 4 sees it.
struct Stored {
    id: String,
    level: i8,
    owner_key: String,
    deleted: bool,
    byte_cap: u32,
    content: String,
}

impl BlockDb {
    /// The sync as `caller`, the common name on the client leaf (`None` when
    /// the call carried no verified certificate). The gRPC handler reads it
    /// off the request; tests name it directly.
    pub async fn sync_as(
        &self,
        caller: Option<&str>,
        req: SyncBlocksRequest,
        deadline: Deadline,
    ) -> Result<SyncBlocksResponse, Status> {
        caller::admit(caller, req.scope.as_ref())?;
        let origin = declared::origin_of(req.origin)?;
        let mut entries = declared::validate(origin, &req.blocks)?;
        entries.sort_by(|a, b| a.seed_key.cmp(&b.seed_key));
        if !req.corpus_digest.is_empty() {
            tracing::info!(corpus_digest = %req.corpus_digest, "block-db starter sync");
        }
        let set = Set {
            origin,
            entries,
            allow_mass_removal: req.allow_mass_removal,
        };
        let mut held = txn::acquire(&self.pool, deadline).await?;
        let mut retry = Retry::new(deadline);
        loop {
            match once(&mut held, &set).await {
                Ok(mut answer) => {
                    answer.declared = set.entries.len() as u32;
                    return Ok(answer);
                }
                Err(Fail::Answer(status)) => return Err(status),
                Err(Fail::Deadlock(e)) => retry.again(&e)?,
            }
        }
    }
}

/// The `seed_key` range of `origin`: every key with its prefix, and no other.
/// The upper bound replaces the prefix's final `/` with the next byte, `0`.
fn key_range(origin: Origin) -> (&'static str, &'static str) {
    match origin {
        Origin::System => ("system/", "system0"),
        Origin::Starter => ("starter/", "starter0"),
        _ => ("governed/", "governed0"),
    }
}

/// One attempt, in one READ COMMITTED transaction.
async fn once(held: &mut Held, set: &Set) -> Result<SyncBlocksResponse, Fail> {
    let mut tx = held.begin_read_committed().await?;
    sqlx::query("INSERT INTO block_sync_lock (id) VALUES (1) ON DUPLICATE KEY UPDATE id = id")
        .execute(&mut *tx)
        .await?;
    let stored = read_origin(&mut tx, set.origin).await?;
    let mut answer = SyncBlocksResponse::default();

    let declared: HashSet<&str> = set.entries.iter().map(|e| e.seed_key.as_str()).collect();
    let live = stored.values().filter(|s| !s.deleted).count();
    let mut gone: Vec<(&String, &Stored)> = stored
        .iter()
        .filter(|(key, s)| !s.deleted && !declared.contains(key.as_str()))
        .collect();
    gone.sort_by(|a, b| a.0.cmp(b.0));
    guard(set, gone.len(), live)?;

    for (_, row) in &gone {
        remove(&mut tx, row).await?;
        answer.removed += 1;
    }
    let mut fresh = Vec::new();
    for entry in &set.entries {
        match stored.get(&entry.seed_key) {
            None => fresh.push(entry),
            Some(row) if row.deleted => {
                overwrite(&mut tx, entry, row).await?;
                answer.restored += 1;
            }
            Some(row) if differs(entry, row) => {
                overwrite(&mut tx, entry, row).await?;
                answer.updated += 1;
            }
            Some(_) => answer.unchanged += 1,
        }
    }
    for entry in fresh {
        insert(&mut tx, set.origin, entry).await?;
        answer.inserted += 1;
    }
    owners(&mut tx, set, &stored).await?;
    tx.commit().await?;
    Ok(answer)
}

/// Step 4: every row of `origin`, by seed key, locked in key order.
async fn read_origin(
    tx: &mut Transaction<'_, MySql>,
    origin: Origin,
) -> Result<HashMap<String, Stored>, Fail> {
    let (low, high) = key_range(origin);
    let rows = sqlx::query(
        "SELECT id, seed_key, level, owner_key, deleted_at IS NOT NULL AS gone, byte_cap, \
         content FROM block WHERE seed_key >= ? AND seed_key < ? AND origin = ? \
         ORDER BY seed_key FOR UPDATE",
    )
    .bind(low)
    .bind(high)
    .bind(origin as i8)
    .fetch_all(&mut **tx)
    .await?;
    let mut out = HashMap::with_capacity(rows.len());
    for r in rows {
        out.insert(
            r.try_get("seed_key").map_err(internal)?,
            Stored {
                id: r.try_get("id").map_err(internal)?,
                level: r.try_get("level").map_err(internal)?,
                owner_key: r.try_get("owner_key").map_err(internal)?,
                deleted: r.try_get::<i64, _>("gone").map_err(internal)? != 0,
                byte_cap: r.try_get("byte_cap").map_err(internal)?,
                content: r.try_get("content").map_err(internal)?,
            },
        );
    }
    Ok(out)
}

/// Step 5 (ADR-1706): with the guard on, removing strictly more than half of
/// the origin's LIVE rows is refused, naming both counts and the field.
/// Exactly half is admitted, and a first sync (no live row) never trips it.
fn guard(set: &Set, removing: usize, live: usize) -> Result<(), Status> {
    if set.allow_mass_removal || removing * 2 <= live {
        return Ok(());
    }
    Err(Status::failed_precondition(format!(
        "this sync would remove {removing} of the {live} live {} blocks, more than half; \
         nothing was written. Send allow_mass_removal true to apply it (ADR-1706)",
        set.origin.as_str_name()
    )))
}

/// A live row whose declared fields differ. Level, team and name are spelled
/// by the seed key, so only the cap and the content can.
fn differs(entry: &Entry, row: &Stored) -> bool {
    entry.byte_cap != row.byte_cap || entry.content != row.content
}

/// Soft delete, `version + 1` (as the module's own Delete).
async fn remove(tx: &mut Transaction<'_, MySql>, row: &Stored) -> Result<(), Fail> {
    sqlx::query(
        "UPDATE block SET deleted_at = CURRENT_TIMESTAMP, version = version + 1, \
         updated_by = ? WHERE id = ?",
    )
    .bind(SYSTEM_USER_ID)
    .bind(&row.id)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// An update or a restore: the declared fields, `deleted_at` cleared,
/// `version + 1`.
async fn overwrite(
    tx: &mut Transaction<'_, MySql>,
    entry: &Entry,
    row: &Stored,
) -> Result<(), Fail> {
    sqlx::query(
        "UPDATE block SET byte_cap = ?, content = ?, content_bytes = ?, content_sha256 = ?, \
         deleted_at = NULL, version = version + 1, updated_by = ? WHERE id = ?",
    )
    .bind(entry.byte_cap)
    .bind(&entry.content)
    .bind(entry.content.len() as u32)
    .bind(&entry.sha256)
    .bind(SYSTEM_USER_ID)
    .bind(&row.id)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// A new row at version 1, owned by `U0` (ADR-1623), with no project: a
/// seeded block is installation-wide (ADR-1688).
async fn insert(
    tx: &mut Transaction<'_, MySql>,
    origin: Origin,
    entry: &Entry,
) -> Result<(), Fail> {
    sqlx::query(
        "INSERT INTO block (id, version, project_id, owner_user_id, team_id, visibility, \
         created_by, updated_by, level, origin, seed_key, owner_key, project_key, name, \
         byte_cap, content, content_bytes, content_sha256) \
         VALUES (?, 1, '', ?, ?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?, ?, ?, ?)",
    )
    .bind(&entry.id)
    .bind(SYSTEM_USER_ID)
    .bind(&entry.team_id)
    .bind(entry.visibility)
    .bind(SYSTEM_USER_ID)
    .bind(SYSTEM_USER_ID)
    .bind(entry.level)
    .bind(origin as i8)
    .bind(&entry.seed_key)
    .bind(&entry.owner_key)
    .bind(&entry.name)
    .bind(entry.byte_cap)
    .bind(&entry.content)
    .bind(entry.content.len() as u32)
    .bind(&entry.sha256)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// The owner rows of this origin, after the writes: per `(level, owner_key)`,
/// the declared set's count and cap sum, which IS the origin's live set now.
/// An owner the stored rows named and the set no longer does is set to 0.
/// Absolute values, so the `CHECK`s on `block_owner` (at most 10 blocks and
/// 16,384 bytes) hold the budget a second time, at the engine. In key order,
/// so two writers lock owner rows in one order.
async fn owners(
    tx: &mut Transaction<'_, MySql>,
    set: &Set,
    stored: &HashMap<String, Stored>,
) -> Result<(), Fail> {
    let mut totals: BTreeMap<(i8, &str), (u32, u32)> = BTreeMap::new();
    for row in stored.values().filter(|s| !s.deleted) {
        totals
            .entry((row.level, row.owner_key.as_str()))
            .or_default();
    }
    for e in &set.entries {
        let t = totals.entry((e.level, e.owner_key.as_str())).or_default();
        t.0 += 1;
        t.1 += e.byte_cap;
    }
    for ((level, owner_key), (count, bytes)) in totals {
        sqlx::query(
            "INSERT INTO block_owner (level, owner_key, project_key, origin, block_count, \
             cap_bytes) VALUES (?, ?, '', ?, ?, ?) \
             ON DUPLICATE KEY UPDATE block_count = VALUES(block_count), \
             cap_bytes = VALUES(cap_bytes)",
        )
        .bind(level)
        .bind(owner_key)
        .bind(set.origin as i8)
        .bind(count)
        .bind(bytes)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(allow: bool) -> Set {
        Set {
            origin: Origin::Governed,
            entries: vec![],
            allow_mass_removal: allow,
        }
    }

    #[test]
    fn the_guard_admits_half_and_refuses_more() {
        assert!(guard(&set(false), 2, 4).is_ok());
        assert!(guard(&set(false), 0, 0).is_ok());
        let err = guard(&set(false), 3, 4).expect_err("3 of 4");
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
        assert!(guard(&set(true), 3, 4).is_ok());
        assert!(guard(&set(false), 1, 1).is_err());
    }

    #[test]
    fn each_origin_s_key_range_holds_only_its_prefix() {
        for origin in [Origin::System, Origin::Starter, Origin::Governed] {
            let (low, high) = key_range(origin);
            let inside = format!("{low}x");
            assert!(inside.as_str() >= low && inside.as_str() < high);
            assert!(format!("{high}x").as_str() >= high);
            // `/` (0x2f) is the byte just below `0` (0x30).
            assert_eq!(
                high.as_bytes()[high.len() - 1],
                low.as_bytes()[low.len() - 1] + 1
            );
        }
    }
}
