//! `ResolveBlocks`: the set the caller receives in `Scope.project_id`.
//!
//! **ONE STATEMENT** reads every live row in reach: the caller's USER rows
//! with `project_key = Scope.project_id`, the TEAM rows of `Scope.team_ids`,
//! and the ORG and SYSTEM rows (the plan's "Behaviour"). Each name is then
//! resolved in code by "Resolution order" (ADR-1618, the #990 erratum):
//!
//! 1. a SYSTEM row wins; it is final;
//! 2. else an ORG row wins; it is final;
//! 3. else the TEAM row of exactly one of the caller's teams wins;
//! 4. else, with two or more such TEAM rows, the name is left out and listed
//!    in `ambiguous` with the team ids ascending (ADR-1691); a USER row of
//!    that name does not win;
//! 5. else the caller's USER row in this project wins (ADR-1688);
//! 6. else the STARTER row wins (seeds SD-B2, ADR-1618): a row at level 1
//!    whose `origin` is STARTER. It is installation-wide like a SYSTEM row but
//!    ranks below every other row of its name, so a USER row of its name is an
//!    overlay that wins for its owner only.
//!
//! **LEVEL 1 IS SPLIT BY `origin`.** A SYSTEM row and a STARTER row share
//! level 1 (and may share a name: the unique key includes `origin`); only the
//! SYSTEM row is final.
//!
//! The winners come ordered by rank (SYSTEM, ORG, TEAM, USER, STARTER), then
//! by name, so a client that cuts the rendered section keeps the governed
//! blocks; a STARTER winner sorts last although its level number is 1. Nothing
//! is refused for one name (ADR-1691) or for size (ADR-1689).

use std::collections::BTreeMap;

use tonic::Status;
use yadgar_dial::Deadline;

use crate::pb::yadgar::block::v1::{Ambiguous, Block, ResolveBlocksRequest, ResolveBlocksResponse};
use crate::reach::{scope_of, Reach, ORG, STARTER, SYSTEM, TEAM, USER};
use crate::read::{columns, row_to_block};
use crate::service::BlockDb;
use crate::txn::{self, internal};

/// The candidates of one name, by level.
#[derive(Default)]
struct Candidates {
    system: Option<Block>,
    org: Option<Block>,
    /// `(team_id, row)`, one per team.
    teams: Vec<(String, Block)>,
    user: Option<Block>,
    starter: Option<Block>,
}

/// What one name resolves to.
#[derive(Debug, PartialEq)]
pub enum Outcome<T> {
    Winner(T),
    /// Two or more teams, with these ids ascending.
    Ambiguous(Vec<String>),
}

impl Candidates {
    fn resolve(mut self) -> Option<Outcome<Block>> {
        if let Some(b) = self.system.take() {
            return Some(Outcome::Winner(b));
        }
        if let Some(b) = self.org.take() {
            return Some(Outcome::Winner(b));
        }
        match self.teams.len() {
            0 => self
                .user
                .take()
                .or(self.starter.take())
                .map(Outcome::Winner),
            1 => self.teams.pop().map(|(_, b)| Outcome::Winner(b)),
            _ => {
                let mut ids: Vec<String> = self.teams.into_iter().map(|(t, _)| t).collect();
                ids.sort();
                Some(Outcome::Ambiguous(ids))
            }
        }
    }
}

/// Resolve the live rows in reach, given in any order.
pub fn resolve_rows(rows: Vec<Block>) -> ResolveBlocksResponse {
    let mut by_name: BTreeMap<String, Candidates> = BTreeMap::new();
    for block in rows {
        let slot = by_name.entry(block.name.clone()).or_default();
        let level = block.level as i8;
        if level == SYSTEM && block.origin as i8 == STARTER {
            slot.starter = Some(block);
        } else if level == SYSTEM {
            slot.system = Some(block);
        } else if level == ORG {
            slot.org = Some(block);
        } else if level == TEAM {
            let team = block
                .meta
                .as_ref()
                .map(|m| m.team_id.clone())
                .unwrap_or_default();
            slot.teams.push((team, block));
        } else if level == USER {
            slot.user = Some(block);
        }
    }
    let mut blocks = Vec::new();
    let mut ambiguous = Vec::new();
    // BTreeMap iterates by name, so `ambiguous` comes sorted by name.
    for (name, candidates) in by_name {
        match candidates.resolve() {
            Some(Outcome::Winner(b)) => blocks.push(b),
            Some(Outcome::Ambiguous(team_ids)) => ambiguous.push(Ambiguous { name, team_ids }),
            None => {}
        }
    }
    blocks.sort_by(|a, b| (rank(a), &a.name).cmp(&(rank(b), &b.name)));
    ResolveBlocksResponse { blocks, ambiguous }
}

/// A winner's place in the answer: its level, with STARTER after USER.
fn rank(block: &Block) -> i32 {
    if block.level as i8 == SYSTEM && block.origin as i8 == STARTER {
        i32::from(USER) + 1
    } else {
        block.level
    }
}

impl BlockDb {
    pub(crate) async fn resolve(
        &self,
        req: ResolveBlocksRequest,
        deadline: Deadline,
    ) -> Result<ResolveBlocksResponse, Status> {
        let scope = scope_of(&req.scope)?;
        let reach = Reach::read(scope)?;
        let sql = format!(
            "SELECT {} FROM block WHERE {} ORDER BY level, name, owner_key",
            columns(""),
            reach.predicate("", true)
        );
        let mut held = txn::acquire(&self.pool, deadline).await?;
        // AUDIT: `sql` holds only the column list and the reach's
        // placeholders; every value is bound.
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
        for value in reach.binds(true) {
            query = query.bind(value);
        }
        let rows = query.fetch_all(held.conn()).await.map_err(internal)?;
        let blocks = rows
            .iter()
            .map(row_to_block)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(resolve_rows(blocks))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pb::yadgar::common::v1::Meta;

    fn block(level: i8, name: &str, team: &str) -> Block {
        Block {
            meta: Some(Meta {
                id: format!("{level}-{name}-{team}"),
                team_id: team.into(),
                ..Default::default()
            }),
            level: level as i32,
            name: name.into(),
            ..Default::default()
        }
    }

    fn starter(name: &str) -> Block {
        let mut b = block(SYSTEM, name, "");
        b.origin = STARTER as i32;
        b.meta.as_mut().unwrap().id = format!("s-{name}");
        b
    }

    fn ids(r: &ResolveBlocksResponse) -> Vec<&str> {
        r.blocks
            .iter()
            .map(|b| b.meta.as_ref().unwrap().id.as_str())
            .collect()
    }

    #[test]
    fn system_beats_org_beats_team_beats_user() {
        let all = vec![
            block(USER, "n", ""),
            block(TEAM, "n", "t1"),
            block(ORG, "n", ""),
            block(SYSTEM, "n", ""),
        ];
        assert_eq!(ids(&resolve_rows(all.clone())), ["1-n-"]);
        assert_eq!(ids(&resolve_rows(all[..3].to_vec())), ["2-n-"]);
        assert_eq!(ids(&resolve_rows(all[..2].to_vec())), ["3-n-t1"]);
        assert_eq!(ids(&resolve_rows(all[..1].to_vec())), ["4-n-"]);
    }

    #[test]
    fn two_teams_are_ambiguous_and_the_user_row_does_not_win() {
        let r = resolve_rows(vec![
            block(TEAM, "x", "t2"),
            block(USER, "x", ""),
            block(TEAM, "x", "t1"),
        ]);
        assert!(r.blocks.is_empty());
        assert_eq!(r.ambiguous.len(), 1);
        assert_eq!(r.ambiguous[0].team_ids, ["t1", "t2"]);
    }

    #[test]
    fn starter_ranks_below_user_and_system_beats_starter() {
        assert_eq!(
            ids(&resolve_rows(vec![block(USER, "n", ""), starter("n")])),
            ["4-n-"]
        );
        assert_eq!(ids(&resolve_rows(vec![starter("n")])), ["s-n"]);
        assert_eq!(
            ids(&resolve_rows(vec![starter("n"), block(SYSTEM, "n", "")])),
            ["1-n-"]
        );
        assert_eq!(
            ids(&resolve_rows(vec![starter("n"), block(TEAM, "n", "t1")])),
            ["3-n-t1"]
        );
        let two = resolve_rows(vec![
            starter("n"),
            block(TEAM, "n", "t1"),
            block(TEAM, "n", "t2"),
        ]);
        assert!(two.blocks.is_empty(), "two teams leave the name out");
    }

    #[test]
    fn a_starter_winner_sorts_after_every_other_winner() {
        let r = resolve_rows(vec![
            starter("a"),
            block(USER, "z", ""),
            block(ORG, "m", ""),
        ]);
        assert_eq!(ids(&r), ["2-m-", "4-z-", "s-a"]);
    }

    #[test]
    fn order_is_level_then_name() {
        let r = resolve_rows(vec![
            block(USER, "b", ""),
            block(USER, "a", ""),
            block(ORG, "e", ""),
            block(SYSTEM, "c", ""),
        ]);
        let names: Vec<&str> = r.blocks.iter().map(|b| b.name.as_str()).collect();
        assert_eq!(names, ["c", "e", "a", "b"]);
    }
}
