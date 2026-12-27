//! What one caller can reach: the scope checks every RPC makes first, and the
//! `WHERE` arms of The ladder's read reach (9) for blocks.
//!
//! **SCOPE IS ENFORCED IN THE STATEMENT.** A row the caller may not see is
//! never fetched and then filtered.
//!
//! **THE ARMS BY LEVEL** (`common.v1.Level`: SYSTEM 1, ORG 2, TEAM 3, USER 4):
//! - USER (4): the caller's own rows, `owner_key = Scope.user_id`. Get and
//!   Resolve also bind `project_key = Scope.project_id` (ADR-1688: exact
//!   project, no subtree; BQ11 under (a)). List does not: ADR-1692 lists the
//!   caller's rows in every project.
//! - TEAM (3): `owner_key IN (Scope.team_ids)` and an empty `project_key`.
//!   An empty team list drops the arm, never `IN ()`.
//! - ORG (2) and SYSTEM (1): everyone, with the empty `owner_key` and
//!   `project_key` these rows carry.
//!
//! Every arm is a prefix of the unique key `(level, owner_key, project_key,
//! live_name)`, with empty keys for the governed rows (#808 review).
//! - Deleted rows: nobody (`deleted_at IS NULL` on every read).
//!
//! **`Scope.project_ids` IS NOT READ.** It is the subtree read set (ADR-1785),
//! and a USER block resolves only in the exact project it was created in
//! (ADR-1688).

use tonic::Status;

use crate::pb::yadgar::common::v1::{Level, Scope};
use crate::setting::owner_reach;

pub const SYSTEM: i8 = Level::System as i8;
pub const ORG: i8 = Level::Org as i8;
pub const TEAM: i8 = Level::Team as i8;
pub const USER: i8 = Level::User as i8;

/// The scope every RPC needs. Attested by the gateway (D12), never supplied
/// or defaulted here: an absent scope, an empty user or an empty project is
/// refused before any connection is taken.
pub fn scope_of(scope: &Option<Scope>) -> Result<&Scope, Status> {
    let scope = scope.as_ref().ok_or_else(|| {
        Status::invalid_argument("scope is required and is attested by the gateway")
    })?;
    if scope.user_id.is_empty() {
        return Err(Status::invalid_argument("scope.user_id is required"));
    }
    if scope.project_id.is_empty() {
        return Err(Status::invalid_argument("scope.project_id is required"));
    }
    Ok(scope)
}

/// The read reach of one caller.
pub struct Reach<'a> {
    scope: &'a Scope,
}

impl<'a> Reach<'a> {
    /// The reach of a read. Refuses a scope whose `owner_reads_own_record`
    /// names no policy (ADR-0522: a store in the enforcing state may not choose
    /// one), even though the arm it adds matches no block row.
    pub fn read(scope: &'a Scope) -> Result<Self, Status> {
        owner_reach(&scope.owner_reads_own_record)?;
        Ok(Self { scope })
    }

    pub fn scope(&self) -> &Scope {
        self.scope
    }

    /// The reach as one parenthesised predicate over `block`'s columns, with
    /// `alias.` before each. `in_project` binds USER rows to
    /// `Scope.project_id`. Bind with [`Reach::binds`] in the same order.
    pub fn predicate(&self, alias: &str, in_project: bool) -> String {
        let project = if in_project {
            format!(" AND {alias}project_key = ?")
        } else {
            String::new()
        };
        let team = if self.scope.team_ids.is_empty() {
            String::new()
        } else {
            let holes = vec!["?"; self.scope.team_ids.len()].join(", ");
            format!(
                " OR ({alias}level = {TEAM} AND {alias}owner_key IN ({holes}) AND {alias}project_key = '')"
            )
        };
        format!(
            "({alias}deleted_at IS NULL AND (({alias}level = {USER} AND {alias}owner_key = ?{project}){team} \
             OR ({alias}level IN ({SYSTEM}, {ORG}) AND {alias}owner_key = '' AND {alias}project_key = '')))"
        )
    }

    /// The values [`Reach::predicate`] binds, in order.
    pub fn binds(&self, in_project: bool) -> Vec<&str> {
        let mut binds = vec![self.scope.user_id.as_str()];
        if in_project {
            binds.push(self.scope.project_id.as_str());
        }
        binds.extend(self.scope.team_ids.iter().map(String::as_str));
        binds
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scope(teams: &[&str]) -> Scope {
        Scope {
            user_id: "u1".into(),
            project_id: "acme/a".into(),
            team_ids: teams.iter().map(|t| t.to_string()).collect(),
            ..Default::default()
        }
    }

    #[test]
    fn no_team_renders_no_team_arm() {
        let s = scope(&[]);
        let reach = Reach { scope: &s };
        let sql = reach.predicate("", true);
        assert!(!sql.contains("IN ()"), "{sql}");
        assert!(!sql.contains("level = 3"), "{sql}");
        assert_eq!(sql.matches('?').count(), reach.binds(true).len());
    }

    #[test]
    fn holes_match_binds() {
        let s = scope(&["t1", "t2"]);
        let reach = Reach { scope: &s };
        for in_project in [true, false] {
            let sql = reach.predicate("b.", in_project);
            assert_eq!(
                sql.matches('?').count(),
                reach.binds(in_project).len(),
                "{sql}"
            );
        }
        assert_eq!(reach.binds(true), ["u1", "acme/a", "t1", "t2"]);
        assert_eq!(reach.binds(false), ["u1", "t1", "t2"]);
    }

    #[test]
    fn an_absent_setting_is_refused_naming_it() {
        let s = scope(&[]);
        let err = Reach::read(&s).err().expect("no setting");
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(err.message().contains("owner_reads_own_record"));
    }

    #[test]
    fn an_empty_user_or_project_is_refused() {
        let mut s = scope(&[]);
        s.user_id.clear();
        assert!(scope_of(&Some(s)).is_err());
        let mut s = scope(&[]);
        s.project_id.clear();
        assert!(scope_of(&Some(s)).is_err());
        assert!(scope_of(&None).is_err());
    }
}
