//! Plan step 1 of `SyncBlocks`: the whole request, validated before any
//! connection is taken. Any refusal is `INVALID_ARGUMENT` naming the seed key
//! and its index, and nothing is written.
//!
//! **THE SEED KEY MUST SPELL ITS OWN ROW.** The key derives the id (the seeds
//! plan, Identity), so it must say what the row is: `system/<name>`,
//! `starter/<name>` or `governed/<org|team:<t>>/<name>`, and the entry's
//! `level`, `team_id` and `name` must match it. So moving a row between levels
//! or teams is always a removal plus an insert, never an overwrite of another
//! row's identity, and two entries with one `(level, owner, name)` are two
//! entries with one seed key.
//!
//! **THE FULL GRAMMAR IS ENFORCED:** `<name>` is ADR-1640's
//! `^[a-z][a-z0-9_-]{0,63}$` and `<t>` is `^[a-z][a-z0-9-]{0,62}$`, so no key
//! holds a space or an upper-case letter. Migration 6 put `seed_key` on
//! `utf8mb4_bin`, a PAD collation, and this grammar was what kept it exact;
//! migration 11 moved the column to `utf8mb4_nopad_bin`, so the column no
//! longer depends on it.
//!
//! **THE OWNER BUDGET** (ADR-1689; seeds plan, The sync verb 1): the declared
//! set IS this origin's whole set once the sync applies, so it is checked
//! here, per `(level, owner_key)`: at most 10 entries and 16,384 bytes of
//! `byte_cap`. The budget is per origin (`block_owner`'s key includes
//! `origin`), and one request carries one origin. The refusal is
//! `INVALID_ARGUMENT` naming the owner budget, not `BLOCK_BUDGET:`: that
//! token is registered as `RESOURCE_EXHAUSTED` (`common.proto`, ADR-1625),
//! and a declaration over the budget is a malformed request, not a full
//! store.

use std::collections::{HashMap, HashSet};

use sha2::{Digest, Sha256};
use tonic::Status;

use crate::budget::{MAX_BLOCKS, MAX_CAP_BYTES};
use crate::pb::yadgar::block::v1::DeclaredBlock;
use crate::pb::yadgar::common::v1::{Level, Origin, Visibility};
use crate::write::{valid_name, MAX_CAP};

/// The longest seed key (the plan, Identity: `VARCHAR(255)`).
pub const SEED_KEY_MAX: usize = 255; // ADR-0569-EXCEPTION(CB): contract bound, the migration 6 column width.

/// `NS_BLOCK`, the namespace of every seeded id: RFC 9562 UUIDv5 over the URL
/// namespace and "https://github.com/yadgarhq/seeds#block", as
/// `SyncBlocksRequest` states it.
pub const NS_BLOCK: uuid::Uuid = uuid::uuid!("633306da-aa3e-5a0a-82b5-f7e42a69df53"); // ADR-0569-EXCEPTION(CB): contract literal, block.proto.

/// One declared block, checked, with every column the sync writes.
#[derive(Debug, Clone)]
pub struct Entry {
    pub index: usize,
    pub seed_key: String,
    pub id: String,
    pub level: i8,
    pub team_id: String,
    pub owner_key: String,
    pub visibility: i8,
    pub name: String,
    pub byte_cap: u32,
    pub content: String,
    pub sha256: Vec<u8>,
}

/// The row id `seed_key` derives.
pub fn seeded_id(seed_key: &str) -> String {
    format!(
        "yadgar:block:{}",
        uuid::Uuid::new_v5(&NS_BLOCK, seed_key.as_bytes())
    )
}

/// SYSTEM, GOVERNED or STARTER. Every other value is refused.
pub fn origin_of(origin: i32) -> Result<Origin, Status> {
    match Origin::try_from(origin) {
        Ok(o @ (Origin::System | Origin::Governed | Origin::Starter)) => Ok(o),
        _ => Err(Status::invalid_argument(format!(
            "origin {origin} is not ORIGIN_SYSTEM (4), ORIGIN_GOVERNED (3) or ORIGIN_STARTER (2): \
             a sync never writes USER rows"
        ))),
    }
}

/// The whole request, or the first refusal.
pub fn validate(origin: Origin, blocks: &[DeclaredBlock]) -> Result<Vec<Entry>, Status> {
    let mut seen = HashSet::new();
    let mut out = Vec::with_capacity(blocks.len());
    for (index, d) in blocks.iter().enumerate() {
        let refuse = |why: String| {
            Status::invalid_argument(format!("blocks[{index}] {:?}: {why}", d.seed_key))
        };
        let entry = entry(origin, index, d).map_err(|s| refuse(s.message().to_string()))?;
        if !seen.insert(d.seed_key.as_str()) {
            return Err(refuse("an earlier entry has the same seed key".into()));
        }
        out.push(entry);
    }
    if origin == Origin::Governed {
        team_names_the_org_owns(&out)?;
    }
    owner_budget(&out)?;
    Ok(out)
}

/// The lock 7: in one GOVERNED request, a TEAM entry whose name an ORG entry
/// holds is refused, naming both seed keys ("the team sync refuses a name the
/// org owns", #990).
fn team_names_the_org_owns(entries: &[Entry]) -> Result<(), Status> {
    let org: HashMap<&str, &Entry> = entries
        .iter()
        .filter(|e| e.level == Level::Org as i8)
        .map(|e| (e.name.as_str(), e))
        .collect();
    for team in entries.iter().filter(|e| e.level == Level::Team as i8) {
        if let Some(owner) = org.get(team.name.as_str()) {
            return Err(Status::invalid_argument(format!(
                "blocks[{}] {:?}: the team sync refuses a name the org owns: blocks[{}] {:?} \
                 holds it",
                team.index, team.seed_key, owner.index, owner.seed_key
            )));
        }
    }
    Ok(())
}

/// ADR-1689 over the declared set, per `(level, owner_key)`, in request
/// order: the first entry that takes its owner past 10 blocks or 16,384 bytes
/// of `byte_cap` is named.
fn owner_budget(entries: &[Entry]) -> Result<(), Status> {
    let mut owners: HashMap<(i8, &str), (u32, u32)> = HashMap::new();
    for e in entries {
        let (count, bytes) = owners.entry((e.level, e.owner_key.as_str())).or_default();
        *count += 1;
        *bytes += e.byte_cap;
        if *count > MAX_BLOCKS || *bytes > MAX_CAP_BYTES {
            let owner = if e.owner_key.is_empty() {
                format!("the {} owner", level_word(e.level))
            } else {
                format!("the TEAM owner {:?}", e.owner_key)
            };
            return Err(Status::invalid_argument(format!(
                "blocks[{}] {:?}: over the owner budget (ADR-1689): {owner} would hold {count} \
                 blocks and {bytes} bytes of byte_cap; at most {MAX_BLOCKS} blocks and \
                 {MAX_CAP_BYTES} bytes per owner and origin. Nothing was written",
                e.index, e.seed_key
            )));
        }
    }
    Ok(())
}

fn level_word(level: i8) -> &'static str {
    match Level::try_from(i32::from(level)) {
        Ok(Level::System) => "SYSTEM",
        Ok(Level::Org) => "ORG",
        Ok(Level::Team) => "TEAM",
        _ => "USER",
    }
}

/// What the seed key says the row is.
struct Spelled<'a> {
    level: Level,
    team: Option<&'a str>,
    name: &'a str,
}

fn spelled(origin: Origin, key: &str) -> Result<Spelled<'_>, Status> {
    let invalid = |why: &str| Err(Status::invalid_argument(why.to_string()));
    if key.is_empty() || key.len() > SEED_KEY_MAX || !key.is_ascii() {
        return invalid("a seed key is 1 to 255 ASCII bytes");
    }
    let prefix = match origin {
        Origin::System => "system/",
        Origin::Starter => "starter/",
        _ => "governed/",
    };
    let Some(rest) = key.strip_prefix(prefix) else {
        return Err(Status::invalid_argument(format!(
            "the seed key does not start with {prefix:?}, the prefix of its origin"
        )));
    };
    let parts: Vec<&str> = rest.split('/').collect();
    match (origin, parts.as_slice()) {
        (Origin::Governed, [owner, name]) => {
            let (level, team) = match owner.strip_prefix("team:") {
                Some(t) => (Level::Team, Some(t)),
                None if *owner == "org" => (Level::Org, None),
                None => return invalid("a governed seed key names `org` or `team:<t>`"),
            };
            Ok(Spelled { level, team, name })
        }
        (Origin::System | Origin::Starter, [name]) => Ok(Spelled {
            level: Level::System,
            team: None,
            name,
        }),
        _ => invalid(
            "the seed key does not follow the plan's grammar (Identity): system/<name>, \
             starter/<name> or governed/<org|team:<t>>/<name>",
        ),
    }
}

/// `^[a-z][a-z0-9-]{0,62}$` (`iam.proto` `DeclaredTeam`).
fn valid_team(team: &str) -> bool {
    let b = team.as_bytes();
    !b.is_empty()
        && b.len() <= 63
        && b[0].is_ascii_lowercase()
        && b.iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'-')
}

fn entry(origin: Origin, index: usize, d: &DeclaredBlock) -> Result<Entry, Status> {
    let invalid = |why: String| Err(Status::invalid_argument(why));
    let level = match (origin, Level::try_from(d.level)) {
        (Origin::Governed, Ok(l @ (Level::Org | Level::Team))) => l,
        (Origin::Governed, _) => {
            return invalid("a GOVERNED entry is LEVEL_ORG or LEVEL_TEAM".into())
        }
        (_, Ok(Level::System)) => Level::System,
        _ => return invalid("a SYSTEM or STARTER entry is LEVEL_SYSTEM".into()),
    };
    if level == Level::Team && d.team_id.is_empty() {
        return invalid("a LEVEL_TEAM entry names its team_id".into());
    }
    if level != Level::Team && !d.team_id.is_empty() {
        return invalid("only a LEVEL_TEAM entry carries a team_id".into());
    }
    if !valid_name(&d.name) {
        return invalid(format!(
            "name {:?} does not match ^[a-z][a-z0-9_-]{{0,63}}$ (ADR-1640)",
            d.name
        ));
    }
    let key = spelled(origin, &d.seed_key)?;
    if key.level != level || key.name != d.name {
        return invalid(format!(
            "the seed key spells another row than its fields (level {}, name {:?})",
            level.as_str_name(),
            d.name
        ));
    }
    if let Some(team) = key.team {
        if !valid_team(team) || d.team_id != format!("yadgar:team:{team}") {
            return invalid(format!(
                "team_id {:?} is not \"yadgar:team:<t>\" for the seed key's team, with <t> \
                 matching ^[a-z][a-z0-9-]{{0,62}}$",
                d.team_id
            ));
        }
    }
    if d.byte_cap == 0 || d.byte_cap > MAX_CAP {
        return invalid(format!(
            "byte_cap {} is not 1 to {MAX_CAP} (ADR-1689); a declared block states its cap",
            d.byte_cap
        ));
    }
    if d.content.len() > d.byte_cap as usize {
        return invalid(format!(
            "content is {} bytes, over its byte_cap of {}",
            d.content.len(),
            d.byte_cap
        ));
    }
    let visibility = if level == Level::Team {
        Visibility::Team
    } else {
        Visibility::Org
    };
    Ok(Entry {
        index,
        seed_key: d.seed_key.clone(),
        id: seeded_id(&d.seed_key),
        level: level as i8,
        // RESOLVE READS `team_id` AS THE TEAM ID OF `ambiguous` (B3), and the
        // read reach reads `owner_key`: one value in both.
        owner_key: d.team_id.clone(),
        team_id: d.team_id.clone(),
        visibility: visibility as i8,
        name: d.name.clone(),
        byte_cap: d.byte_cap,
        content: d.content.clone(),
        sha256: Sha256::digest(d.content.as_bytes()).to_vec(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(seed_key: &str, level: Level, team_id: &str, name: &str, cap: u32) -> DeclaredBlock {
        DeclaredBlock {
            seed_key: seed_key.into(),
            level: level as i32,
            team_id: team_id.into(),
            name: name.into(),
            byte_cap: cap,
            content: String::new(),
        }
    }

    /// RFC 9562 UUIDv5 over `NS_BLOCK`, cross-checked with Python's
    /// `uuid.uuid5` (the plan's method for its known answers).
    #[test]
    fn the_namespace_is_the_plan_s_literal() {
        let url = uuid::Uuid::parse_str("6ba7b811-9dad-11d1-80b4-00c04fd430c8").unwrap();
        assert_eq!(
            uuid::Uuid::new_v5(&url, b"https://github.com/yadgarhq/seeds#block"),
            NS_BLOCK
        );
    }

    #[test]
    fn team_names() {
        assert!(valid_team("backend"));
        assert!(valid_team(&format!("a{}", "b".repeat(62))));
        for bad in [
            "",
            "Backend",
            "1team",
            "a_b",
            "a b",
            &format!("a{}", "b".repeat(63)),
        ] {
            assert!(!valid_team(bad), "{bad}");
        }
    }

    #[test]
    fn a_user_origin_is_refused() {
        for o in [Origin::Unspecified, Origin::User] {
            assert!(origin_of(o as i32).is_err());
        }
        assert!(origin_of(99).is_err());
    }

    #[test]
    fn a_key_with_a_space_or_a_trailing_slash_is_refused() {
        for key in [
            "governed/org/rules ",
            "governed/org/ru les",
            "governed/org/rules/",
            "governed/org//rules",
            "governed/team:/rules",
            "governed/team:Backend/rules",
            "governed/everyone/rules",
            "system/rules/x",
        ] {
            let (level, team) = if key.contains("team:") {
                (Level::Team, "yadgar:team:backend")
            } else if key.starts_with("system") {
                (Level::System, "")
            } else {
                (Level::Org, "")
            };
            let origin = if key.starts_with("system") {
                Origin::System
            } else {
                Origin::Governed
            };
            let err = validate(origin, &[d(key, level, team, "rules", 1)]).expect_err(key);
            assert_eq!(err.code(), tonic::Code::InvalidArgument, "{key}");
            assert!(
                err.message().contains("blocks[0]"),
                "{key}: {}",
                err.message()
            );
        }
    }

    #[test]
    fn the_budget_names_the_first_entry_over_it() {
        let ten: Vec<_> = (0..11)
            .map(|i| {
                d(
                    &format!("system/b{i}"),
                    Level::System,
                    "",
                    &format!("b{i}"),
                    1,
                )
            })
            .collect();
        assert!(validate(Origin::System, &ten[..10]).is_ok());
        let err = validate(Origin::System, &ten).expect_err("11");
        assert!(err.message().contains("blocks[10]"), "{}", err.message());
        assert!(err.message().contains("owner budget"), "{}", err.message());
        // Two teams each have their own budget.
        let teams: Vec<_> = (0..20)
            .map(|i| {
                let t = if i % 2 == 0 { "a" } else { "b" };
                d(
                    &format!("governed/team:{t}/b{i}"),
                    Level::Team,
                    &format!("yadgar:team:{t}"),
                    &format!("b{i}"),
                    1,
                )
            })
            .collect();
        assert!(validate(Origin::Governed, &teams).is_ok());
    }
}
