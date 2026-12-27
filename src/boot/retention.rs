//! `retention.tombstoneDays` and `retention.claimDays`: the two sweep windows
//! (stage B8, ADR-1719, ADR-1721, ADR-1841).
//!
//! Both are schema-required in the chart with no default, and the estate sets
//! them (ADR-1721 for the tombstone window, ADR-1841 for the claim window). No
//! compiled-in default either (ADR-0569). The bounds are the chart schema's,
//! and `tests/chart_retention.rs` pins the two copies together.
//!
//! - `retention.tombstoneDays`: 1 to 3650. The plan states `minimum` 1; the
//!   `maximum` 3650 (ten years) is this stage's choice, so that the binary and
//!   the schema bound the same range, as the claim window does.
//! - `retention.claimDays`: 2 to 3650, exactly as background B1 gives task-db
//!   and B2 gives project-db.

use crate::sweep::Retention;

use super::{env_parsed, BootError};

pub const TOMBSTONE_DAYS_KEY: &str = "RETENTION_TOMBSTONE_DAYS";
pub const TOMBSTONE_DAYS_CHART_KEY: &str = "retention.tombstoneDays";
/// The shortest tombstone window: a deleted block survives at least one day.
pub const TOMBSTONE_DAYS_MIN: u32 = 1;
/// The longest tombstone window, ten years.
pub const TOMBSTONE_DAYS_MAX: u32 = 3650;

pub const CLAIM_DAYS_KEY: &str = "RETENTION_CLAIM_DAYS";
pub const CLAIM_DAYS_CHART_KEY: &str = "retention.claimDays";
/// The shortest claim window: a same-day retry still replays.
pub const CLAIM_DAYS_MIN: u32 = 2;
/// The longest claim window, ten years. No value means forever (ADR-1841 (b)).
pub const CLAIM_DAYS_MAX: u32 = 3650;

/// Read both windows, refusing an absent, empty, unparsable or out-of-range
/// value with the variable and the chart key named. The tombstone window is
/// read first.
pub fn retention(env: impl Fn(&str) -> Option<String>) -> Result<Retention, BootError> {
    Ok(Retention {
        tombstone_days: bounded(
            &env,
            TOMBSTONE_DAYS_KEY,
            TOMBSTONE_DAYS_CHART_KEY,
            TOMBSTONE_DAYS_MIN,
            TOMBSTONE_DAYS_MAX,
        )?,
        claim_days: bounded(
            &env,
            CLAIM_DAYS_KEY,
            CLAIM_DAYS_CHART_KEY,
            CLAIM_DAYS_MIN,
            CLAIM_DAYS_MAX,
        )?,
    })
}

fn bounded(
    env: &impl Fn(&str) -> Option<String>,
    key: &'static str,
    chart_key: &'static str,
    min: u32,
    max: u32,
) -> Result<u32, BootError> {
    let days: u32 = env_parsed(env, key, chart_key)?;
    if (min..=max).contains(&days) {
        Ok(days)
    } else {
        Err(BootError::OutOfRange {
            key,
            chart_key,
            value: days,
            min,
            max,
        })
    }
}
