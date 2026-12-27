//! `CreateBlock`'s idempotency claim (D9, ADR-1620): a committed key replays
//! its first answer while the claim lives; the same key with another request
//! is refused.

mod support;

use support::*;
use tonic::Code;
use yadgar_block_db::pb::yadgar::block::v1::CreateBlockRequest;

fn with_key(k: &str, content: &str) -> CreateBlockRequest {
    CreateBlockRequest {
        idempotency: key(k),
        ..create_req(s1(), "gotchas", 0, content)
    }
}

#[tokio::test]
async fn a_repeated_key_replays_the_first_meta_and_writes_one_row() {
    let w = World::fresh("block_db_idem_replay").await;
    let first = w.try_create(with_key("k1", "g1")).await.expect("first");
    let again = w.try_create(with_key("k1", "g1")).await.expect("replay");
    assert_eq!(
        first, again,
        "the replay is the first answer, byte for byte"
    );
    assert_eq!(w.row_count().await, 1);
    assert_eq!(w.owner_row(USER, U1, P_A).await, Some((1, 2048)));
}

#[tokio::test]
async fn the_same_key_with_other_content_is_invalid_argument() {
    let w = World::fresh("block_db_idem_differs").await;
    w.try_create(with_key("k1", "g1")).await.expect("first");
    let err = w
        .try_create(with_key("k1", "other"))
        .await
        .expect_err("another request under k1");
    assert_eq!(err.code(), Code::InvalidArgument, "{err:?}");
    assert_eq!(w.row_count().await, 1);
}

#[tokio::test]
async fn a_refused_create_leaves_its_key_fresh() {
    let w = World::fresh("block_db_idem_refused").await;
    w.seed(ORG, "", "gotchas", "org").await;
    let err = w
        .try_create(with_key("k1", "g1"))
        .await
        .expect_err("ORG holds the name");
    assert_eq!(err.code(), Code::AlreadyExists);
    // The claim rolled back with the refusal, so k1 is a new write again.
    let err = w
        .try_create(with_key("k1", "g1"))
        .await
        .expect_err("still held");
    assert_eq!(err.code(), Code::AlreadyExists, "not a replay: {err:?}");
}

#[tokio::test]
async fn a_key_over_255_characters_is_invalid_argument() {
    let w = World::fresh("block_db_idem_long_key").await;
    let err = w
        .try_create(with_key(&"k".repeat(256), "g1"))
        .await
        .expect_err("256 characters");
    assert_eq!(err.code(), Code::InvalidArgument, "{err:?}");
    w.try_create(with_key(&"k".repeat(255), "g1"))
        .await
        .expect("255 characters");
}
