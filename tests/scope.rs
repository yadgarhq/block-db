//! The scope every RPC needs: attested by the gateway, never defaulted. A read
//! with no `owner_reads_own_record` is refused (ADR-0522, the enforcing
//! state).

mod support;

use support::*;
use tonic::Code;
use yadgar_block_db::pb::yadgar::common::v1::Scope;

fn without_setting() -> Scope {
    Scope {
        owner_reads_own_record: None,
        ..s1()
    }
}

#[tokio::test]
async fn reads_without_the_setting_are_invalid_argument_naming_it() {
    let w = World::fresh("block_db_scope_setting").await;
    let id = w.create(s1(), "gotchas", 0, "g1").await;

    let get = w.get(without_setting(), &id).await.expect_err("get");
    let list = w.list(without_setting(), 0, 0, "").await.expect_err("list");
    let resolve = w.resolve(without_setting()).await.expect_err("resolve");
    for (rpc, err) in [
        ("GetBlock", get),
        ("ListBlocks", list),
        ("ResolveBlocks", resolve),
    ] {
        assert_eq!(err.code(), Code::InvalidArgument, "{rpc}: {err:?}");
        assert!(
            err.message().contains("owner_reads_own_record"),
            "{rpc}: {}",
            err.message()
        );
    }
}

#[tokio::test]
async fn an_absent_scope_or_identity_is_invalid_argument() {
    let w = World::fresh("block_db_scope_absent").await;
    let mut req = create_req(s1(), "gotchas", 0, "g1");
    req.scope = None;
    let err = w.try_create(req).await.expect_err("no scope");
    assert_eq!(err.code(), Code::InvalidArgument);

    for scope in [scope_of("", P_A, &[]), scope_of(U1, "", &[])] {
        let err = w
            .try_create(create_req(scope.clone(), "gotchas", 0, "g1"))
            .await
            .expect_err("empty identity");
        assert_eq!(err.code(), Code::InvalidArgument, "{scope:?}");
        let err = w.resolve(scope.clone()).await.expect_err("resolve");
        assert_eq!(err.code(), Code::InvalidArgument, "{scope:?}");
    }
    assert_eq!(w.row_count().await, 0);
}
