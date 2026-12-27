//! Boot refuses a bad configuration by name (stage B2, criterion 6).
//!
//! - `DB_HOST`, `DB_NAME` and `DB_USER` are read with `env_required_named`
//!   (`src/boot.rs`). An unset one stops the binary, and the refusal names the
//!   variable AND its chart key, so the operator knows which value to set.
//! - `database.acquireTimeoutSeconds` is 12 in `chart/values.yaml` and bounded
//!   1 to 13 in `chart/values.schema.json` (ADR-1006): the pool wait stays
//!   below the lowest request timeout a caller can set (14s).
//!
//! No engine is needed: `pool_config` refuses before anything connects.

use std::process::Command;

/// Run the real binary with exactly `vars` and return its stderr. A refusal
/// must exit non-zero.
fn refusal(vars: &[(&str, &str)]) -> String {
    let out = Command::new(env!("CARGO_BIN_EXE_yadgar-block-db"))
        .env_clear()
        .envs(vars.iter().copied())
        .output()
        .expect("the test rig could not start the binary");
    assert!(
        !out.status.success(),
        "a refused boot must exit non-zero: {:?}",
        out.status
    );
    String::from_utf8_lossy(&out.stderr).into_owned()
}

/// The environment a case sets: (variable, value) pairs.
type Env = &'static [(&'static str, &'static str)];

/// `pool_config` reads `DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER` in that
/// order, so each case sets only the knobs read before the one it unsets.
const CASES: [(&str, &str, Env); 3] = [
    ("DB_HOST", "database.host", &[]),
    (
        "DB_NAME",
        "database.name",
        &[("DB_HOST", "engine.example.invalid"), ("DB_PORT", "3306")],
    ),
    (
        "DB_USER",
        "database.user",
        &[
            ("DB_HOST", "engine.example.invalid"),
            ("DB_PORT", "3306"),
            ("DB_NAME", "block"),
        ],
    ),
];

#[test]
fn an_unset_database_identity_knob_names_the_variable_and_the_chart_key() {
    for (key, chart_key, set) in CASES {
        let stderr = refusal(set);
        let line = stderr
            .lines()
            .rfind(|l| l.starts_with("Error: "))
            .unwrap_or_else(|| panic!("{key}: no `Error: ` line on stderr: {stderr}"));
        assert!(
            line.contains(key),
            "{key}: the refusal must name it: {line}"
        );
        assert!(
            line.contains(&format!("Set the chart value {chart_key}.")),
            "{key}: the refusal must name the chart key {chart_key}: {line}"
        );
    }
}

/// The value under `database:` named `key` in `chart/values.yaml`.
fn values_database(key: &str) -> String {
    let text = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/chart/values.yaml"))
        .expect("chart/values.yaml");
    let mut in_database = false;
    for line in text.lines() {
        if !line.starts_with(' ') && !line.starts_with('#') && !line.is_empty() {
            in_database = line.trim_end() == "database:";
            continue;
        }
        if in_database {
            if let Some(rest) = line.strip_prefix(&format!("  {key}:")) {
                return rest.trim().to_string();
            }
        }
    }
    panic!("database.{key} is not in chart/values.yaml")
}

#[test]
fn acquire_timeout_is_12_in_the_values_and_bounded_1_to_13_in_the_schema() {
    assert_eq!(values_database("acquireTimeoutSeconds"), "12");

    let schema = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/chart/values.schema.json"
    ))
    .expect("chart/values.schema.json");
    let at = schema
        .find("\"acquireTimeoutSeconds\": {")
        .expect("the schema declares database.acquireTimeoutSeconds");
    let body = &schema[at..at + schema[at..].find('}').expect("closing brace")];
    assert!(body.contains("\"type\": \"integer\""), "{body}");
    assert!(body.contains("\"minimum\": 1,"), "{body}");
    assert!(body.contains("\"maximum\": 13,"), "{body}");
}
