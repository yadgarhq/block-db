//! `LookupWrite` (B4, ADR-1051): a read of the claim ledger `block_write` by
//! key, as task-db's. A miss is OK with the oneof unset.

mod support;

use support::*;
use tonic::Code;
use yadgar_block_db::pb::yadgar::block::v1::lookup_write_response::Outcome;
use yadgar_block_db::pb::yadgar::block::v1::{LookupWriteRequest, WriteRpc};

fn lookup_req(k: &str, rpc: WriteRpc, fp: &[u8]) -> LookupWriteRequest {
    LookupWriteRequest {
        scope: Some(s1()),
        idempotency: key(k),
        rpc: rpc as i32,
        caller_fingerprint: fp.to_vec(),
    }
}

/// Criterion 7: the recorded `meta` for a hit, `INVALID_ARGUMENT` for another
/// fingerprint, and a miss with OK for an unused key.
#[tokio::test]
async fn a_committed_update_is_found_by_key_and_fingerprint() {
    let w = World::fresh("block_db_lookup_update").await;
    let id = w.create(s1(), "gotchas", 0, "g1").await;
    let f1 = [1u8; 32];
    let mut req = update_req(&id, 1, "g2");
    req.idempotency = key("k1");
    req.caller_fingerprint = f1.to_vec();
    let meta = w.try_update(req).await.expect("update");

    let hit = w
        .lookup(lookup_req("k1", WriteRpc::UpdateBlock, &f1))
        .await
        .expect("hit");
    assert_eq!(
        hit.outcome,
        Some(Outcome::Update(
            yadgar_block_db::pb::yadgar::block::v1::UpdateBlockResponse { meta: Some(meta) }
        ))
    );

    let err = w
        .lookup(lookup_req("k1", WriteRpc::UpdateBlock, &[2u8; 32]))
        .await
        .expect_err("another fingerprint");
    assert_eq!(err.code(), Code::InvalidArgument, "{err:?}");

    let err = w
        .lookup(lookup_req("k1", WriteRpc::DeleteBlock, &f1))
        .await
        .expect_err("another rpc");
    assert_eq!(err.code(), Code::InvalidArgument, "{err:?}");

    let miss = w
        .lookup(lookup_req("unused", WriteRpc::UpdateBlock, &f1))
        .await
        .expect("a miss is OK");
    assert_eq!(miss.outcome, None);

    // Another user's ledger is another key space.
    let mut theirs = lookup_req("k1", WriteRpc::UpdateBlock, &f1);
    theirs.scope = Some(scope_of(U2, P_A, &[]));
    assert_eq!(w.lookup(theirs).await.expect("miss").outcome, None);
}

/// A create's claim stores no caller fingerprint, so any fingerprint replays
/// it (a stored NULL is no difference); a delete's claim is found as a delete.
#[tokio::test]
async fn create_and_delete_claims_are_found() {
    let w = World::fresh("block_db_lookup_create_delete").await;
    let mut create = create_req(s1(), "gotchas", 0, "g1");
    create.idempotency = key("kc");
    let made = w.try_create(create).await.expect("create");
    let hit = w
        .lookup(lookup_req("kc", WriteRpc::CreateBlock, &[7u8; 32]))
        .await
        .expect("hit");
    assert_eq!(hit.outcome, Some(Outcome::Create(made.clone())));

    let id = made.meta.expect("meta").id;
    let mut delete = delete_req(s1(), &id, 1);
    delete.idempotency = key("kd");
    delete.caller_fingerprint = vec![4u8; 32];
    w.try_delete(delete).await.expect("delete");
    let hit = w
        .lookup(lookup_req("kd", WriteRpc::DeleteBlock, &[4u8; 32]))
        .await
        .expect("hit");
    assert!(matches!(hit.outcome, Some(Outcome::Delete(_))), "{hit:?}");
}

/// A refused write records no claim: its key is a miss afterwards.
#[tokio::test]
async fn a_refused_write_leaves_a_miss() {
    let w = World::fresh("block_db_lookup_refused").await;
    let mut req = update_req("yadgar:block:00000000-0000-7000-8000-000000000000", 1, "x");
    req.idempotency = key("kr");
    req.caller_fingerprint = vec![5u8; 32];
    w.try_update(req).await.expect_err("no such row");
    let miss = w
        .lookup(lookup_req("kr", WriteRpc::UpdateBlock, &[5u8; 32]))
        .await
        .expect("miss");
    assert_eq!(miss.outcome, None);
}

/// An empty key (ADR-1053), an unspecified rpc, and an absent or short
/// fingerprint are `INVALID_ARGUMENT`, as is a missing scope.
#[tokio::test]
async fn malformed_lookups_are_invalid_argument() {
    let w = World::fresh("block_db_lookup_malformed").await;
    let f = [1u8; 32];
    for (label, req) in [
        ("empty key", lookup_req("", WriteRpc::UpdateBlock, &f)),
        ("unspecified", lookup_req("k", WriteRpc::Unspecified, &f)),
        (
            "no fingerprint",
            lookup_req("k", WriteRpc::UpdateBlock, &[]),
        ),
        ("short", lookup_req("k", WriteRpc::UpdateBlock, &[1u8; 31])),
        (
            "long key",
            lookup_req(&"k".repeat(256), WriteRpc::UpdateBlock, &f),
        ),
        (
            "no scope",
            LookupWriteRequest {
                scope: None,
                ..lookup_req("k", WriteRpc::UpdateBlock, &f)
            },
        ),
    ] {
        let err = w.lookup(req).await.expect_err(label);
        assert_eq!(err.code(), Code::InvalidArgument, "{label}: {err:?}");
    }
}
