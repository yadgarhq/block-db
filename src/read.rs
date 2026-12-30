//! `GetBlock`, and the one place a row becomes a `Block` or a `BlockSummary`.
//!
//! `GetBlock` reads by URN under the read reach (The ladder, 9), with a USER
//! row bound to `Scope.project_id` (ADR-1688; BQ11 under (a)). A row out of
//! reach, deleted or absent is `NOT_FOUND`: the answer does not tell them
//! apart.
//!
//! **`origin` AND `shadowed_by`** (seeds SD-B2, `block.proto` v13.4.0): every
//! `Block` carries its stored `origin`. `shadowed_by` is derived on every read
//! by [`shadowed_by_column`]: the highest-ranked level (the LOWEST
//! `common.v1.Level` number) of a governed row of the same name in the
//! caller's reach, for the caller's USER row only, else `LEVEL_UNSPECIFIED`.

use sqlx::mysql::MySqlRow;
use sqlx::Row as _;
use tonic::Status;
use yadgar_dial::Deadline;

use crate::pb::yadgar::block::v1::{Block, BlockSummary, GetBlockRequest, GetBlockResponse};
use crate::pb::yadgar::common::v1::Meta;
use crate::reach::{governed_arms, scope_of, Reach, USER};
use crate::service::BlockDb;
use crate::txn::{self, internal};

/// The columns every read selects, with `alias.` before each. Named once, so
/// the reads cannot drift into selecting different columns.
pub fn columns(alias: &str) -> String {
    let a = alias;
    format!(
        "{a}id, {a}version, {a}project_id, {a}owner_user_id, {a}team_id, {a}visibility, \
         {a}created_by, {a}updated_by, \
         CAST(UNIX_TIMESTAMP({a}created_at) AS SIGNED) AS created_unix, \
         CAST(UNIX_TIMESTAMP({a}updated_at) AS SIGNED) AS updated_unix, \
         {a}level, {a}owner_key, {a}project_key, {a}name, {a}byte_cap, {a}content, \
         {a}content_bytes, {a}content_sha256, {a}origin"
    )
}

/// `shadowed_by` as a select-list column over the outer alias `b`: for a USER
/// row (`b.level = 4`), `MIN(level)` of the governed rows of its name in reach
/// ([`governed_arms`] over `teams` team ids), so SYSTEM (1) beats ORG (2)
/// beats TEAM (3); 0 (`LEVEL_UNSPECIFIED`) when none, and always 0 for a
/// row that is not USER. Two caller teams holding the name (rule 4) report
/// TEAM, as the SD-B1 ruling states. Bind the team ids, in order, before every
/// other value of the statement.
pub fn shadowed_by_column(teams: usize) -> String {
    format!(
        "CAST(IF(b.level = {USER}, COALESCE((SELECT MIN(g.level) FROM block g \
         WHERE g.live_name = b.name AND {}), 0), 0) AS SIGNED) AS shadowed_by",
        governed_arms("g.", teams)
    )
}

/// The `shadowed_by` column [`shadowed_by_column`] selected.
pub fn shadowed_by_of(row: &MySqlRow) -> Result<i32, Status> {
    Ok(row.try_get::<i64, _>("shadowed_by").map_err(internal)? as i32)
}

fn timestamp(row: &MySqlRow, column: &str) -> Result<Option<prost_types::Timestamp>, Status> {
    let seconds: Option<i64> = row.try_get(column).map_err(internal)?;
    Ok(seconds.map(|seconds| prost_types::Timestamp { seconds, nanos: 0 }))
}

/// The `Meta` envelope of one row.
pub fn row_to_meta(row: &MySqlRow) -> Result<Meta, Status> {
    Ok(Meta {
        id: row.try_get("id").map_err(internal)?,
        version: row.try_get("version").map_err(internal)?,
        project_id: row.try_get("project_id").map_err(internal)?,
        owner_user_id: row.try_get("owner_user_id").map_err(internal)?,
        team_id: row.try_get("team_id").map_err(internal)?,
        visibility: row.try_get::<i8, _>("visibility").map_err(internal)? as i32,
        created_by: row.try_get("created_by").map_err(internal)?,
        updated_by: row.try_get("updated_by").map_err(internal)?,
        created_at: timestamp(row, "created_unix")?,
        updated_at: timestamp(row, "updated_unix")?,
        ..Default::default()
    })
}

/// One row, whole.
pub fn row_to_block(row: &MySqlRow) -> Result<Block, Status> {
    Ok(Block {
        meta: Some(row_to_meta(row)?),
        level: row.try_get::<i8, _>("level").map_err(internal)? as i32,
        name: row.try_get("name").map_err(internal)?,
        byte_cap: row.try_get("byte_cap").map_err(internal)?,
        content: row.try_get("content").map_err(internal)?,
        content_sha256: row.try_get("content_sha256").map_err(internal)?,
        origin: row.try_get::<i8, _>("origin").map_err(internal)? as i32,
        shadowed_by: 0,
    })
}

/// One row without its content. `shadowed` and `shadowed_by` are the
/// caller's to set.
pub fn row_to_summary(row: &MySqlRow) -> Result<BlockSummary, Status> {
    Ok(BlockSummary {
        id: row.try_get("id").map_err(internal)?,
        version: row.try_get("version").map_err(internal)?,
        level: row.try_get::<i8, _>("level").map_err(internal)? as i32,
        name: row.try_get("name").map_err(internal)?,
        byte_cap: row.try_get("byte_cap").map_err(internal)?,
        content_bytes: row.try_get("content_bytes").map_err(internal)?,
        updated_at: timestamp(row, "updated_unix")?,
        project: row.try_get("project_key").map_err(internal)?,
        origin: row.try_get::<i8, _>("origin").map_err(internal)? as i32,
        shadowed: false,
        shadowed_by: 0,
    })
}

impl BlockDb {
    pub(crate) async fn get(
        &self,
        req: GetBlockRequest,
        deadline: Deadline,
    ) -> Result<GetBlockResponse, Status> {
        let scope = scope_of(&req.scope)?;
        let reach = Reach::read(scope)?;
        let sql = format!(
            "SELECT {}, {} FROM block b WHERE b.id = ? AND {}",
            columns("b."),
            shadowed_by_column(scope.team_ids.len()),
            reach.predicate("b.", true)
        );
        let mut held = txn::acquire(&self.pool, deadline).await?;
        // AUDIT: `sql` holds only this module's column list, level and origin
        // numbers and placeholders; every value is bound, in text order.
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
        for team in &scope.team_ids {
            query = query.bind(team);
        }
        query = query.bind(&req.id);
        for value in reach.binds(true) {
            query = query.bind(value);
        }
        let row = query
            .fetch_optional(held.conn())
            .await
            .map_err(internal)?
            .ok_or_else(|| Status::not_found(format!("no block {:?} in reach", req.id)))?;
        let mut block = row_to_block(&row)?;
        block.shadowed_by = shadowed_by_of(&row)?;
        Ok(GetBlockResponse { block: Some(block) })
    }
}
