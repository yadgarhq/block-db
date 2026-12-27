//! Every migration block-db has shipped stays byte for byte as it shipped
//! (the rule task-db learned in yaadgaar #488 and #249).
//!
//! `yadgar-store` records a SHA-256 of each applied migration's exact bytes and
//! refuses to boot when a recorded digest differs from the binary's. So a
//! cosmetic edit to an applied migration (a re-indent, a move to another
//! module, a change to a `format!` constant its SQL is built from) reaches no
//! deployed store as new SQL and instead stops every one of them booting.
//!
//! The digests are of each migration's SQL as the PR that added it shipped it. They are literals, never derived at run time. The
//! comparison uses `Migration::checksum`, the same function the boot check
//! calls, so this test and the boot refusal cannot disagree about what a digest
//! is.

use yadgar_block_db::schema;

const FROZEN: [(u64, &str, &str); 5] = [
    (
        1,
        "create_block",
        "35dd8c3b5d885fea5eb986a11a2040e2f30a7e20c7e082397523abc9879ca947",
    ),
    (
        2,
        "create_block_owner",
        "12a70d6b1a103220607abbe8db84b7b9513d32d32ac59f34d531f28b14f81dea",
    ),
    (
        3,
        "block_write_claim",
        "ac068a1d30efb01c668f6ec2cf932d25561ca877660bb90124d6f99f4033aebc",
    ),
    // Stage B8: the two indexes the sweeps read, one `CREATE INDEX` each,
    // because argocd's E4 gate admits one statement per migration (ADR-1099).
    (
        4,
        "block_deleted_index",
        "1c0b3c2acb73664505155e4e0d98f690711a7243932d5e86ed6b1f39973ff991",
    ),
    (
        5,
        "block_write_created_index",
        "b8cebacd75fb8e03207e852ddbd1157e5c7fa93e865e20cd1c76ee232b90e187",
    ),
];

#[test]
fn every_shipped_migration_is_unchanged() {
    let set = schema::migrations().expect("set");
    let all: Vec<_> = set.pending_after(0).collect();
    for (version, name, digest) in FROZEN {
        let m = all
            .iter()
            .find(|m| m.version == version)
            .unwrap_or_else(|| panic!("migration {version} is gone"));
        assert_eq!(m.name, name, "migration {version} was renamed");
        assert_eq!(
            m.checksum(),
            digest,
            "migration {version} ({name}) was edited"
        );
    }
}

#[test]
fn the_set_holds_exactly_the_frozen_migrations() {
    // A new migration is added here deliberately, with its digest, in the PR
    // that adds it. Forgetting to is the failure this assertion names.
    let set = schema::migrations().expect("set");
    let expected: Vec<u64> = FROZEN.iter().map(|(v, _, _)| *v).collect();
    assert_eq!(set.versions(), expected);
}
