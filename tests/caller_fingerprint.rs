//! The caller fingerprint on update and delete (ADR-1051 rules 4 and 8).

mod support;

use support::*;
use tonic::Code;

/// Criterion 7, last clause: equal caller fingerprints with a different store
/// payload replay the first outcome; without them the store digest refuses.
#[tokio::test]
async fn equal_caller_fingerprints_replay_over_a_different_payload() {
    let w = World::fresh("block_db_callerfp_replay").await;
    let id = w.create(s1(), "gotchas", 0, "g1").await;
    let mut first = update_req(&id, 1, "g2");
    first.idempotency = key("k1");
    first.caller_fingerprint = vec![9u8; 32];
    let meta = w.try_update(first.clone()).await.expect("first");

    let mut again = first.clone();
    again.content = "g3".into();
    assert_eq!(w.try_update(again).await.expect("replay"), meta);
    assert_eq!(w.block_row(&id).await.2, "g2", "nothing was written again");

    let mut bare = first;
    bare.content = "g3".into();
    bare.caller_fingerprint = vec![];
    let err = w.try_update(bare).await.expect_err("different payload");
    assert_eq!(err.code(), Code::InvalidArgument, "{err:?}");
}

/// A different caller fingerprint under one key is refused; the same call
/// replays.
#[tokio::test]
async fn different_caller_fingerprints_are_refused() {
    let w = World::fresh("block_db_callerfp_differ").await;
    let id = w.create(s1(), "gotchas", 0, "g1").await;
    let mut first = delete_req(s1(), &id, 1);
    first.idempotency = key("kd");
    first.caller_fingerprint = vec![1u8; 32];
    w.try_delete(first.clone()).await.expect("delete");
    w.try_delete(first.clone())
        .await
        .expect("the same call replays");
    assert_eq!(
        w.owner_row(USER, U1, P_A).await,
        Some((0, 0)),
        "released once"
    );
    let mut other = first;
    other.caller_fingerprint = vec![2u8; 32];
    let err = w.try_delete(other).await.expect_err("another request");
    assert_eq!(err.code(), Code::InvalidArgument, "{err:?}");
}

/// Empty is absent; 32 bytes is valid; any other length is refused.
#[tokio::test]
async fn a_fingerprint_is_empty_or_32_bytes() {
    let w = World::fresh("block_db_callerfp_len").await;
    let id = w.create(s1(), "gotchas", 0, "g1").await;
    let mut update = update_req(&id, 1, "g2");
    update.caller_fingerprint = vec![0u8; 31];
    assert_eq!(
        w.try_update(update).await.expect_err("31").code(),
        Code::InvalidArgument
    );
    let mut delete = delete_req(s1(), &id, 1);
    delete.caller_fingerprint = vec![0u8; 33];
    assert_eq!(
        w.try_delete(delete).await.expect_err("33").code(),
        Code::InvalidArgument
    );
    assert_eq!(w.block_row(&id).await.0, 1);
}

/// The mask is a set: two orders of one mask are one payload, and an unmasked
/// field takes no part in it.
#[tokio::test]
async fn mask_order_does_not_change_the_payload() {
    let w = World::fresh("block_db_callerfp_mask").await;
    let id = w.create(s1(), "gotchas", 2048, "g1").await;
    let mut first = update_req(&id, 1, "g2");
    first.idempotency = key("km");
    first.mask = mask(&["content", "byte_cap"]);
    first.byte_cap = 4096;
    let meta = w.try_update(first.clone()).await.expect("first");
    let mut again = first.clone();
    again.mask = mask(&["byte_cap", "content", "content"]);
    assert_eq!(w.try_update(again).await.expect("replay"), meta);

    let mut content_only = update_req(&id, 2, "g3");
    content_only.idempotency = key("kc");
    let meta = w.try_update(content_only.clone()).await.expect("content");
    content_only.byte_cap = 8000;
    assert_eq!(w.try_update(content_only).await.expect("replay"), meta);
    assert_eq!(w.owner_row(USER, U1, P_A).await, Some((1, 4096)));
}
