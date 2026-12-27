//! ADR-1019: the caller's deadline bounds the pool acquire. Modelled on
//! tag-db's `tests/deadline.rs`.

mod support;

use std::time::{Duration, Instant};

use support::*;
use tonic::{Code, Request, Status};
use yadgar_block_db::pb::yadgar::block::v1::block_db_service_server::BlockDbService as _;
use yadgar_block_db::pb::yadgar::block::v1::*;

/// An acquire ceiling of 10 seconds, a caller that sends `grpc-timeout`
/// 1 second, and an answer within 2 seconds.
const CEILING: Duration = Duration::from_secs(10);
const CALLER: Duration = Duration::from_secs(1);
const WITHIN: Duration = Duration::from_secs(2);

fn with_deadline<T>(message: T, timeout: Option<Duration>) -> Request<T> {
    let mut request = Request::new(message);
    if let Some(timeout) = timeout {
        request.set_timeout(timeout);
    }
    request
}

/// Every RPC B3 serves, so each acquire site is driven.
async fn every_rpc(w: &World, timeout: Option<Duration>) -> Vec<(&'static str, Status, Duration)> {
    let mut seen = Vec::new();
    macro_rules! run {
        ($name:literal, $call:expr) => {{
            let started = Instant::now();
            let status = $call
                .await
                .expect_err(concat!($name, " answered with the pool held"));
            seen.push(($name, status, started.elapsed()));
        }};
    }
    run!(
        "ResolveBlocks",
        w.db.resolve_blocks(with_deadline(
            ResolveBlocksRequest { scope: Some(s1()) },
            timeout
        ))
    );
    run!(
        "CreateBlock",
        w.db.create_block(with_deadline(create_req(s1(), "late", 0, "x"), timeout))
    );
    run!(
        "GetBlock",
        w.db.get_block(with_deadline(
            GetBlockRequest {
                scope: Some(s1()),
                id: "yadgar:block:00000000-0000-7000-8000-000000000000".into(),
            },
            timeout
        ))
    );
    run!(
        "ListBlocks",
        w.db.list_blocks(with_deadline(
            ListBlocksRequest {
                scope: Some(s1()),
                ..Default::default()
            },
            timeout
        ))
    );
    seen
}

#[tokio::test]
async fn a_held_pool_answers_deadline_exceeded_inside_the_callers_deadline() {
    let w = World::exhaustible("block_db_deadline_held", CEILING).await;
    let _only = w.pool.acquire().await.expect("hold the only connection");
    for (rpc, status, elapsed) in every_rpc(&w, Some(CALLER)).await {
        assert_eq!(
            status.code(),
            Code::DeadlineExceeded,
            "{rpc} answered {status:?} instead of DEADLINE_EXCEEDED"
        );
        assert!(
            elapsed < WITHIN,
            "{rpc} took {elapsed:?}: the acquire waited toward its {CEILING:?} ceiling"
        );
    }
}

#[tokio::test]
async fn without_a_deadline_the_acquire_fails_at_its_own_ceiling() {
    let ceiling = Duration::from_millis(400);
    let w = World::exhaustible("block_db_deadline_none", ceiling).await;
    let _only = w.pool.acquire().await.expect("hold the only connection");
    for (rpc, status, elapsed) in every_rpc(&w, None).await {
        assert_eq!(status.code(), Code::Unavailable, "{rpc}: {status:?}");
        assert!(elapsed >= ceiling, "{rpc} gave up after {elapsed:?}");
    }
}
