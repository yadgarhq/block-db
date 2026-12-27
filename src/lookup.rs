//! `LookupWrite` (B4, ADR-1051): a read of the claim ledger `block_write` by
//! idempotency key, with no write. As task-db's `src/idem/lookup.rs` and
//! agent-prompt-db's `src/lookup.rs`.
//!
//! **WHY IT EXISTS.** The logic tier reads a block before it edits or removes
//! it, so a same-key retry whose first attempt was applied can fail that read
//! (the block was removed) before this store sees the key. This RPC lets it
//! ask the ledger first, so the retry is replayed (D9), not refused.
//!
//! **A READ.** No transaction and no lock: one autocommit `SELECT` on the
//! primary key `(project_id, user_id, idem_key)`, which sees the latest
//! committed claim. No reach takes part: the claim is the caller's own record,
//! and the block it names may since be deleted. A claim inside an uncommitted
//! write is a miss, and the write that follows is decided at its own claim
//! (ADR-1051 rule 8). The replay lasts while the claim lives: B8's sweep
//! deletes claims after `retention.claimDays` (ADR-1722 BGQ11).
//!
//! **THE RULE IS `yadgar-store`'s `decide`, RESTATED** because the store keeps
//! it private: the rpc first, then the caller fingerprints. A stored NULL
//! (every create claim) is no difference, so it replays. A lookup carries no
//! store digest, so the caller fingerprint is the only comparison.
//!
//! **A MISS IS OK WITH THE ONEOF UNSET**, never an error status.

use prost::Message;
use sqlx::Row as _;
use tonic::Status;
use yadgar_dial::Deadline;
use yadgar_store::idem::{DIFFERENT_OPERATION, DIFFERENT_REQUEST};

use crate::pb::yadgar::block::v1::lookup_write_response::Outcome;
use crate::pb::yadgar::block::v1::*;
use crate::reach::scope_of;
use crate::service::BlockDb;
use crate::txn::{self, internal};
use crate::write::{CLAIM_TABLE, CREATE_BLOCK, DELETE_BLOCK, MAX_KEY_CHARS, UPDATE_BLOCK};

/// The width of a caller fingerprint: a SHA-256 (ADR-1051).
const FINGERPRINT_BYTES: usize = 32; // ADR-0569-EXCEPTION(CB): contract bound, block.proto.

/// A caller fingerprint as received (ADR-1051 rule 4). Empty means absent
/// (proto3 `bytes` has no presence); present, it is exactly 32 bytes.
pub fn caller_fingerprint(bytes: &[u8]) -> Result<Option<[u8; 32]>, Status> {
    if bytes.is_empty() {
        return Ok(None);
    }
    <[u8; FINGERPRINT_BYTES]>::try_from(bytes)
        .map(Some)
        .map_err(|_| {
            Status::invalid_argument(format!(
                "caller_fingerprint must be empty or exactly {FINGERPRINT_BYTES} bytes, not {}",
                bytes.len()
            ))
        })
}

/// The rpc name a claim records for `rpc`.
fn rpc_name(rpc: i32) -> Result<&'static str, Status> {
    match WriteRpc::try_from(rpc) {
        Ok(WriteRpc::CreateBlock) => Ok(CREATE_BLOCK),
        Ok(WriteRpc::UpdateBlock) => Ok(UPDATE_BLOCK),
        Ok(WriteRpc::DeleteBlock) => Ok(DELETE_BLOCK),
        Ok(WriteRpc::Unspecified) | Err(_) => Err(Status::invalid_argument(format!(
            "rpc {rpc} is not a WriteRpc this store records"
        ))),
    }
}

impl BlockDb {
    pub(crate) async fn lookup(
        &self,
        req: LookupWriteRequest,
        deadline: Deadline,
    ) -> Result<LookupWriteResponse, Status> {
        // Every refusal before the acquire: each is a malformed request.
        let scope = scope_of(&req.scope)?;
        let key = req.idempotency.as_ref().map_or("", |i| i.key.as_str());
        if key.is_empty() {
            // A write with no key records no claim, so a lookup could only
            // miss, and a silent miss would hide the caller's bug (ADR-1053).
            return Err(Status::invalid_argument(
                "idempotency.key is required on a lookup",
            ));
        }
        if key.chars().count() > MAX_KEY_CHARS {
            return Err(Status::invalid_argument(format!(
                "the idempotency key is over {MAX_KEY_CHARS} characters"
            )));
        }
        let rpc = rpc_name(req.rpc)?;
        // Required here: a lookup that cannot be compared would bypass D9's
        // refusal of a different request (ADR-1051).
        let caller = caller_fingerprint(&req.caller_fingerprint)?.ok_or_else(|| {
            Status::invalid_argument("caller_fingerprint is required on a lookup, exactly 32 bytes")
        })?;

        let mut held = txn::acquire(&self.pool, deadline).await?;
        // AUDIT: the table name is this crate's constant; every value is bound.
        let found = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT rpc, response, caller_fingerprint FROM {CLAIM_TABLE} \
             WHERE project_id = ? AND user_id = ? AND idem_key = ?"
        )))
        .bind(&scope.project_id)
        .bind(&scope.user_id)
        .bind(key)
        .fetch_optional(held.conn())
        .await
        .map_err(internal)?;
        let Some(row) = found else {
            return Ok(LookupWriteResponse { outcome: None });
        };
        let stored_rpc: String = row.try_get("rpc").map_err(internal)?;
        let response: Vec<u8> = row.try_get("response").map_err(internal)?;
        let stored_caller: Option<Vec<u8>> = row.try_get("caller_fingerprint").map_err(internal)?;

        if stored_rpc != rpc {
            return Err(Status::invalid_argument(DIFFERENT_OPERATION));
        }
        if stored_caller.is_some_and(|s| s.as_slice() != caller.as_slice()) {
            return Err(Status::invalid_argument(DIFFERENT_REQUEST));
        }
        let outcome = match rpc {
            CREATE_BLOCK => Outcome::Create(decode(&response)?),
            UPDATE_BLOCK => Outcome::Update(decode(&response)?),
            _ => Outcome::Delete(decode(&response)?),
        };
        Ok(LookupWriteResponse {
            outcome: Some(outcome),
        })
    }
}

fn decode<T: Message + Default>(bytes: &[u8]) -> Result<T, Status> {
    T::decode(bytes).map_err(|e| {
        tracing::error!(error = %e, "block-db stored an answer it cannot decode");
        Status::internal("storage error")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fingerprint_is_absent_or_32_bytes() {
        assert_eq!(caller_fingerprint(&[]).expect("empty"), None);
        assert_eq!(caller_fingerprint(&[3u8; 32]).expect("32"), Some([3u8; 32]));
        for n in [1, 31, 33, 64] {
            assert!(caller_fingerprint(&vec![0u8; n]).is_err(), "{n}");
        }
    }

    #[test]
    fn every_write_rpc_has_its_claim_name() {
        assert_eq!(rpc_name(1).expect("create"), CREATE_BLOCK);
        assert_eq!(rpc_name(2).expect("update"), UPDATE_BLOCK);
        assert_eq!(rpc_name(3).expect("delete"), DELETE_BLOCK);
        assert!(rpc_name(0).is_err());
        assert!(rpc_name(9).is_err());
    }
}
