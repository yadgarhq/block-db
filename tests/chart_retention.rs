//! `retention.tombstoneDays` and `retention.claimDays` in the chart, pinned
//! against the binary's bounds (stage B8, ADR-1721, ADR-1841, criteria 1 and
//! 2).
//!
//! Both are in the R-b class, as task-db's rows in the ADR-0705 list (block-db
//! has no table there yet): an integer, in the `retention` block's schema
//! `required` list, and NO key in `chart/values.yaml`; the estate sets them.
//! `retention.claimDays` has background B1's bounds for task-db (2 to 3650).
//! `retention.tombstoneDays` has `minimum` 1, as the plan states, and
//! `maximum` 3650. This file reads the files;
//! `scripts/tests/test_retention.py` renders them, because CI's `cargo test`
//! job carries no helm.

use std::path::PathBuf;

use yadgar_block_db::boot::{
    CLAIM_DAYS_CHART_KEY, CLAIM_DAYS_KEY, CLAIM_DAYS_MAX, CLAIM_DAYS_MIN, TOMBSTONE_DAYS_CHART_KEY,
    TOMBSTONE_DAYS_KEY, TOMBSTONE_DAYS_MAX, TOMBSTONE_DAYS_MIN,
};

fn read(relative: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(relative);
    std::fs::read_to_string(&path)
        .unwrap_or_else(|why| panic!("{} must be readable: {why}", path.display()))
}

fn schema() -> serde_json::Value {
    serde_json::from_str(&read("chart/values.schema.json")).expect("schema is JSON")
}

#[test]
fn the_binary_names_the_chart_keys_and_the_variables() {
    assert_eq!(TOMBSTONE_DAYS_KEY, "RETENTION_TOMBSTONE_DAYS");
    assert_eq!(TOMBSTONE_DAYS_CHART_KEY, "retention.tombstoneDays");
    assert_eq!((TOMBSTONE_DAYS_MIN, TOMBSTONE_DAYS_MAX), (1, 3650));
    assert_eq!(CLAIM_DAYS_KEY, "RETENTION_CLAIM_DAYS");
    assert_eq!(CLAIM_DAYS_CHART_KEY, "retention.claimDays");
    assert_eq!((CLAIM_DAYS_MIN, CLAIM_DAYS_MAX), (2, 3650));
}

/// Both leaves are integers with the binary's bounds, both are in
/// `retention.required`, and the block is closed. The ROOT requires
/// `retention` (yaadgaar 1449, ADR-1851 step 3): a values set without the
/// block is refused by the schema before any template runs.
#[test]
fn the_schema_requires_both_windows_with_the_binarys_bounds() {
    let s = schema();
    let block = &s["properties"]["retention"];
    assert_eq!(block["type"], "object");
    assert_eq!(block["additionalProperties"], false);
    for (leaf, min, max) in [
        ("tombstoneDays", TOMBSTONE_DAYS_MIN, TOMBSTONE_DAYS_MAX),
        ("claimDays", CLAIM_DAYS_MIN, CLAIM_DAYS_MAX),
    ] {
        let l = &block["properties"][leaf];
        assert_eq!(l["type"], "integer", "{leaf}");
        assert_eq!(l["minimum"].as_u64(), Some(u64::from(min)), "{leaf}");
        assert_eq!(l["maximum"].as_u64(), Some(u64::from(max)), "{leaf}");
        assert!(l.get("default").is_none(), "{leaf} carries a default");
    }
    assert_eq!(block["properties"]["tombstoneDays"]["minimum"], 1);
    assert_eq!(block["properties"]["claimDays"]["minimum"], 2);
    let required: Vec<&str> = block["required"]
        .as_array()
        .expect("retention.required")
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert_eq!(required, ["tombstoneDays", "claimDays"]);
    let root: Vec<&str> = s["required"]
        .as_array()
        .expect("root required")
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(root.contains(&"retention"), "root required: {root:?}");
}

/// No key in `values.yaml`, neither `retention:` nor either leaf, as YAML: a
/// default would be the one compiled-in-like value these knobs have.
#[test]
fn values_yaml_ships_no_window() {
    let values = read("chart/values.yaml");
    for line in values.lines() {
        let code = line.split('#').next().unwrap_or("").trim_start();
        assert!(
            !code.starts_with("retention:")
                && !code.starts_with("tombstoneDays:")
                && !code.starts_with("claimDays:"),
            "chart/values.yaml sets a sweep window: {line}"
        );
    }
}

/// `chart/ci/values.yaml` sets both, to 30, so every offline render renders.
#[test]
fn the_ci_values_state_30_for_both() {
    let ci = read("chart/ci/values.yaml");
    let lines: Vec<&str> = ci
        .lines()
        .filter(|l| !l.trim_start().starts_with('#'))
        .collect();
    let at = lines
        .iter()
        .position(|l| *l == "retention:")
        .expect("chart/ci/values.yaml has a retention block");
    assert_eq!(lines[at + 1], "  tombstoneDays: 30");
    assert_eq!(lines[at + 2], "  claimDays: 30");
}

/// The Deployment renders each variable from its key, through `required`, so
/// a render without the key fails naming it.
#[test]
fn the_deployment_renders_each_variable_from_its_key() {
    let deployment = read("chart/templates/deployment.yaml");
    for (var, leaf) in [
        ("RETENTION_TOMBSTONE_DAYS", "tombstoneDays"),
        ("RETENTION_CLAIM_DAYS", "claimDays"),
    ] {
        let at = deployment
            .find(&format!("- name: {var}"))
            .unwrap_or_else(|| panic!("the Deployment renders {var}"));
        let value = deployment[at..].lines().nth(1).expect("its value line");
        assert!(value.contains("required"), "{value}");
        assert!(value.contains(&format!("retention.{leaf}")), "{value}");
    }
}
