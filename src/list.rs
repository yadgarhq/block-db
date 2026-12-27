//! `ListBlocks` (ADR-1692): the blocks the caller can clean up or inspect.
//!
//! **THE READ PREDICATE** is ADR-1692's: every live USER row the caller owns,
//! in every project, plus the live TEAM rows of `Scope.team_ids` and the live
//! ORG and SYSTEM rows. It resolves and injects nothing, and no row carries
//! content.
//!
//! **`shadowed`** is set on a USER row when a live SYSTEM, ORG or caller's
//! TEAM row of the same name exists (rules 1 to 4 of "Resolution order"),
//! judged by name alone: governed rows have no project. It is computed per
//! row by an `EXISTS` over the whole reach, never from the rows of the page,
//! so a page filtered to USER, or a later page, still reports it. Only a USER
//! row is ever shadowed: the shipped proto (`BlockSummary.shadowed`, v10.6.0)
//! defines it for USER rows.
//!
//! **KEYSET** on `(name, level, id)`: page size 0 is 50, the maximum 500
//! (`plans/the-block-module.md`, "Behaviour"). No listing index: every arm
//! filters on `(level, owner_key)`, the left prefix of the unique key, and the
//! owner budget bounds the set the sort runs over (#808 review).

use tonic::Status;
use yadgar_dial::Deadline;

use crate::pb::yadgar::block::v1::{ListBlocksRequest, ListBlocksResponse};
use crate::pb::yadgar::common::v1::Level;
use crate::reach::{scope_of, Reach, ORG, SYSTEM, TEAM, USER};
use crate::read::{columns, row_to_summary};
use crate::service::BlockDb;
use crate::txn::{self, internal};

/// The page size for 0 (`plans/the-block-module.md`, "List").
pub const DEFAULT_PAGE: u32 = 50; // ADR-0569-EXCEPTION(CB): the plan's contract bound, not a knob.
/// The largest page; a larger request is clamped to it.
pub const MAX_PAGE: u32 = 500; // ADR-0569-EXCEPTION(CB): the plan's contract bound, not a knob.

/// The page size `requested` gives. Negative is refused.
pub fn page_size(requested: i32) -> Result<u32, Status> {
    match requested {
        n if n < 0 => Err(Status::invalid_argument(format!(
            "page_size {n} is negative"
        ))),
        0 => Ok(DEFAULT_PAGE),
        n => Ok((n as u32).min(MAX_PAGE)),
    }
}

/// The last row of a page: where the next page starts.
#[derive(Debug, PartialEq)]
pub struct Cursor {
    pub name: String,
    pub level: i8,
    pub id: String,
}

const TOKEN_PREFIX: &str = "b1:";

impl Cursor {
    /// `b1:<level>:<name>:<id>`. A name holds no `:` (ADR-1640), so the first
    /// two separators after the prefix are unambiguous; the id may hold more.
    pub fn token(&self) -> String {
        format!("{TOKEN_PREFIX}{}:{}:{}", self.level, self.name, self.id)
    }

    pub fn parse(token: &str) -> Result<Self, Status> {
        let bad = || Status::invalid_argument("page_token is not one ListBlocks returned");
        let rest = token.strip_prefix(TOKEN_PREFIX).ok_or_else(bad)?;
        let mut parts = rest.splitn(3, ':');
        let level: i8 = parts.next().ok_or_else(bad)?.parse().map_err(|_| bad())?;
        let name = parts.next().ok_or_else(bad)?.to_string();
        let id = parts.next().ok_or_else(bad)?.to_string();
        if !(SYSTEM..=USER).contains(&level) || name.is_empty() || id.is_empty() {
            return Err(bad());
        }
        Ok(Self { name, level, id })
    }
}

/// The level filter: 0 is every level; any other value must name a level.
fn level_filter(level: i32) -> Result<Option<i8>, Status> {
    match Level::try_from(level) {
        Ok(Level::Unspecified) => Ok(None),
        Ok(l) => Ok(Some(l as i8)),
        Err(_) => Err(Status::invalid_argument(format!(
            "level {level} is not a common.v1.Level"
        ))),
    }
}

impl BlockDb {
    pub(crate) async fn list(
        &self,
        req: ListBlocksRequest,
        deadline: Deadline,
    ) -> Result<ListBlocksResponse, Status> {
        let scope = scope_of(&req.scope)?;
        let reach = Reach::read(scope)?;
        let size = page_size(req.page_size)?;
        let level = level_filter(req.level)?;
        let after = if req.page_token.is_empty() {
            None
        } else {
            Some(Cursor::parse(&req.page_token)?)
        };

        let team_arm = if scope.team_ids.is_empty() {
            String::new()
        } else {
            let holes = vec!["?"; scope.team_ids.len()].join(", ");
            format!(" OR (g.level = {TEAM} AND g.owner_key IN ({holes}) AND g.project_key = '')")
        };
        let mut sql = format!(
            "SELECT {}, CAST(b.level = {USER} AND EXISTS (
                 SELECT 1 FROM block g
                  WHERE g.live_name = b.name AND g.level < {USER}
                    AND ((g.level IN ({SYSTEM}, {ORG}) AND g.owner_key = '' AND g.project_key = ''){team_arm})) AS SIGNED) AS shadowed
               FROM block b
              WHERE {}",
            columns("b."),
            reach.predicate("b.", false)
        );
        if level.is_some() {
            sql.push_str(" AND b.level = ?");
        }
        if after.is_some() {
            sql.push_str(
                " AND (b.name > ? OR (b.name = ? AND (b.level > ? OR (b.level = ? AND b.id > ?))))",
            );
        }
        sql.push_str(" ORDER BY b.name, b.level, b.id LIMIT ?");

        let mut held = txn::acquire(&self.pool, deadline).await?;
        // AUDIT: `sql` holds only the column list, level numbers and
        // placeholders; every value is bound, in the order the text names them.
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
        for team in &scope.team_ids {
            query = query.bind(team);
        }
        for value in reach.binds(false) {
            query = query.bind(value);
        }
        if let Some(level) = level {
            query = query.bind(level);
        }
        if let Some(c) = &after {
            query = query
                .bind(&c.name)
                .bind(&c.name)
                .bind(c.level)
                .bind(c.level)
                .bind(&c.id);
        }
        query = query.bind(size + 1);
        let rows = query.fetch_all(held.conn()).await.map_err(internal)?;

        let more = rows.len() > size as usize;
        let mut blocks = Vec::with_capacity(rows.len().min(size as usize));
        for row in rows.iter().take(size as usize) {
            let mut summary = row_to_summary(row)?;
            summary.shadowed =
                sqlx::Row::try_get::<i64, _>(row, "shadowed").map_err(internal)? != 0;
            blocks.push(summary);
        }
        let next_page_token = match blocks.last() {
            Some(last) if more => Cursor {
                name: last.name.clone(),
                level: last.level as i8,
                id: last.id.clone(),
            }
            .token(),
            _ => String::new(),
        };
        Ok(ListBlocksResponse {
            blocks,
            next_page_token,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn page_sizes() {
        assert_eq!(page_size(0).unwrap(), 50);
        assert_eq!(page_size(1000).unwrap(), 500);
        assert_eq!(page_size(500).unwrap(), 500);
        assert_eq!(page_size(2).unwrap(), 2);
        assert!(page_size(-1).is_err());
    }

    #[test]
    fn a_token_round_trips() {
        let c = Cursor {
            name: "capture-routing".into(),
            level: 4,
            id: "yadgar:block:0192f3c1-8a4e-7c2d-9b11-5f0e7a3d84c6".into(),
        };
        assert_eq!(Cursor::parse(&c.token()).unwrap(), c);
    }

    #[test]
    fn forged_tokens_are_refused() {
        for t in ["x", "b1:", "b1:9:a:id", "b1:4::id", "b1:4:a:", "b1:z:a:id"] {
            assert!(Cursor::parse(t).is_err(), "{t:?}");
        }
    }

    #[test]
    fn an_unknown_level_is_refused() {
        assert_eq!(level_filter(0).unwrap(), None);
        assert_eq!(level_filter(4).unwrap(), Some(4));
        assert!(level_filter(9).is_err());
    }
}
