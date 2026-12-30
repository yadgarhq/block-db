//! Which client leaf may call `SyncBlocks` (seeds SD-B2).
//!
//! The seeds plan, "The caller": the `-db` admits its sync only from its
//! twin's leaf, as `project-db` admits `SyncProjects` only from
//! `project-caller` (ADR-0936) and agent-prompt-db admits `SyncAgentPrompts`
//! only from `agent-prompt-caller`. mTLS proves "one of ours"; this proves
//! "which one". The seeder's own certificate-plus-principal check is the logic
//! tier's (seeds SD-B3); the seeder never dials this store.
//!
//! The name is read with `yadgar_lifecycle::serve_tls::caller_common_name`, so
//! `block` and this store parse a client leaf one way. Every other RPC here
//! keeps `networkPolicy.clients` as its only admission rule.

use tonic::Status;
use yadgar_store::SYSTEM_USER_ID;

use crate::pb::yadgar::common::v1::Scope;

/// The ONE caller `SyncBlocks` admits: the common name on `block`'s client
/// leaf, as `platform` issues it.
pub const SYNC_CALLER: &str = "block-caller";

/// `PERMISSION_DENIED` unless `caller` is exactly [`SYNC_CALLER`] AND the
/// request's `Scope.user_id` is U0, `yadgar_store::SYSTEM_USER_ID` (ADR-1888,
/// proto v15.0.0). The `-db` admits only its own relay's leaf, and repeats the
/// U0 scope check so a relay bug cannot pass a real user's scope into a
/// seeded-content write. A missing scope is a scope with an empty `user_id`.
/// Checked before the request is read and before any connection is taken.
pub fn admit(caller: Option<&str>, scope: Option<&Scope>) -> Result<(), Status> {
    let user = scope.map_or("", |s| s.user_id.as_str());
    if caller == Some(SYNC_CALLER) && user == SYSTEM_USER_ID {
        return Ok(());
    }
    Err(Status::permission_denied(format!(
        "SyncBlocks is callable by `block` only, as U0 (ADR-1888): the client certificate \
         must name {SYNC_CALLER:?} and Scope.user_id must be {SYSTEM_USER_ID:?}. This call's \
         certificate names {} and its scope names {user:?}. Every module's leaf verifies \
         against the same authority, so verification alone admits nobody here",
        caller.map_or_else(|| "no caller".to_string(), |c| format!("{c:?}"))
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scope(user_id: &str) -> Scope {
        Scope {
            user_id: user_id.into(),
            ..Default::default()
        }
    }

    #[test]
    fn only_the_exact_name_with_u0_is_admitted() {
        assert!(admit(Some(SYNC_CALLER), Some(&scope(SYSTEM_USER_ID))).is_ok());
        for other in [
            None,
            Some(""),
            Some("seeder-caller"),
            Some("block-db-caller"),
            Some("Block-Caller"),
            Some("block-caller "),
        ] {
            let err = admit(other, Some(&scope(SYSTEM_USER_ID))).expect_err("refused");
            assert_eq!(err.code(), tonic::Code::PermissionDenied, "{other:?}");
        }
    }

    #[test]
    fn the_right_leaf_with_any_other_scope_is_refused() {
        let real = scope("yadgar:user:0192f0a0-0000-7000-8000-000000000042");
        let near = scope(&format!("{SYSTEM_USER_ID} "));
        let cases: [(&str, Option<&Scope>); 5] = [
            ("a real user", Some(&real)),
            (
                "the old seeder principal",
                Some(&scope("yadgar:system:seeder")),
            ),
            ("an empty user id", Some(&scope(""))),
            ("a near-miss of U0", Some(&near)),
            ("no scope", None),
        ];
        for (what, s) in cases {
            let err = admit(Some(SYNC_CALLER), s).expect_err(what);
            assert_eq!(err.code(), tonic::Code::PermissionDenied, "{what}");
            assert!(err.message().contains("ADR-1888"), "{what}");
        }
    }

    #[test]
    fn a_wrong_leaf_with_u0_is_refused() {
        let err = admit(Some("seeder-caller"), Some(&scope(SYSTEM_USER_ID))).expect_err("refused");
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
    }
}
