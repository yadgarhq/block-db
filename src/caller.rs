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

/// The ONE caller `SyncBlocks` admits: the common name on `block`'s client
/// leaf, as `platform` issues it.
pub const SYNC_CALLER: &str = "block-caller";

/// `PERMISSION_DENIED` unless `caller` is exactly [`SYNC_CALLER`]. Checked
/// before the request is read and before any connection is taken.
pub fn admit(caller: Option<&str>) -> Result<(), Status> {
    if caller == Some(SYNC_CALLER) {
        return Ok(());
    }
    Err(Status::permission_denied(format!(
        "SyncBlocks is callable by `block` only: the client certificate must name \
         {SYNC_CALLER:?}, and this one names {}. Every module's leaf verifies against the \
         same authority, so verification alone admits nobody here",
        caller.map_or_else(|| "no caller".to_string(), |c| format!("{c:?}"))
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_exact_name_is_admitted() {
        assert!(admit(Some(SYNC_CALLER)).is_ok());
        for other in [
            None,
            Some(""),
            Some("seeder-caller"),
            Some("block-db-caller"),
            Some("Block-Caller"),
            Some("block-caller "),
        ] {
            let err = admit(other).expect_err("refused");
            assert_eq!(err.code(), tonic::Code::PermissionDenied, "{other:?}");
        }
    }
}
