//! Every RPC of `BlockDbService` is served from B4: B3 serves create, get,
//! list and resolve, and B4 serves update, delete and `LookupWrite`. Each
//! refuses a request with no scope before it takes a connection. Seeds SD-B2
//! serves `SyncBlocks`, which refuses a caller with no client certificate
//! before anything else.
//!
//! The server under test is the generated `BlockDbServiceServer` around
//! `BlockDb`, the same pair `main` serves, on a real socket. The client
//! names each method by its full gRPC path, so the test also holds the paths
//! to the vendored proto (`yadgar.block.v1`, PROTO_VERSION).
//!
//! The pool is lazy and never connects: no call here reaches the store.

use tokio_stream::wrappers::TcpListenerStream;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Code, Request};
use tonic_prost::ProstCodec;
use yadgar_block_db::pb::yadgar::block::v1::block_db_service_server::BlockDbServiceServer;
use yadgar_block_db::pb::yadgar::block::v1::*;
use yadgar_block_db::service::BlockDb;

const PACKAGE_SERVICE: &str = "/yadgar.block.v1.BlockDbService";

/// Serve the service on a fresh loopback port and return a channel to it.
async fn serve() -> Channel {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .connect_lazy("mysql://unused@127.0.0.1:1/unused")
        .expect("a lazy pool never connects");
    tokio::spawn(
        Server::builder()
            .add_service(BlockDbServiceServer::new(BlockDb::new(pool)))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    Endpoint::from_shared(format!("http://{addr}"))
        .expect("endpoint")
        .connect()
        .await
        .expect("connect")
}

/// Call `method` with `request` and return the status code it answered.
async fn call<Req, Resp>(channel: &Channel, method: &str, request: Req) -> (Code, String)
where
    Req: prost::Message + Send + Sync + 'static,
    Resp: prost::Message + Default + Send + Sync + 'static,
{
    let mut grpc = tonic::client::Grpc::new(channel.clone());
    grpc.ready().await.expect("ready");
    let path = PathAndQuery::try_from(format!("{PACKAGE_SERVICE}/{method}")).expect("path");
    let answer = grpc
        .unary::<Req, Resp, _>(Request::new(request), path, ProstCodec::default())
        .await;
    match answer {
        Ok(_) => (Code::Ok, String::new()),
        Err(status) => (status.code(), status.message().to_string()),
    }
}

/// Each declared RPC, the stage that serves it, and the code it answers.
async fn answers(ch: &Channel) -> Vec<(&'static str, &'static str, (Code, String))> {
    vec![
        (
            "CreateBlock",
            "B3",
            call::<_, CreateBlockResponse>(ch, "CreateBlock", CreateBlockRequest::default()).await,
        ),
        (
            "GetBlock",
            "B3",
            call::<_, GetBlockResponse>(ch, "GetBlock", GetBlockRequest::default()).await,
        ),
        (
            "ListBlocks",
            "B3",
            call::<_, ListBlocksResponse>(ch, "ListBlocks", ListBlocksRequest::default()).await,
        ),
        (
            "ResolveBlocks",
            "B3",
            call::<_, ResolveBlocksResponse>(ch, "ResolveBlocks", ResolveBlocksRequest::default())
                .await,
        ),
        (
            "UpdateBlock",
            "B4",
            call::<_, UpdateBlockResponse>(ch, "UpdateBlock", UpdateBlockRequest::default()).await,
        ),
        (
            "DeleteBlock",
            "B4",
            call::<_, DeleteBlockResponse>(ch, "DeleteBlock", DeleteBlockRequest::default()).await,
        ),
        (
            "LookupWrite",
            "B4",
            call::<_, LookupWriteResponse>(ch, "LookupWrite", LookupWriteRequest::default()).await,
        ),
    ]
}

/// `SyncBlocks` over a cleartext socket carries no client certificate, so the
/// caller gate refuses it before the request is read (seeds SD-B2).
#[tokio::test]
async fn sync_blocks_is_served_and_refuses_a_call_with_no_certificate() {
    let ch = serve().await;
    let (code, message) =
        call::<_, SyncBlocksResponse>(&ch, "SyncBlocks", SyncBlocksRequest::default()).await;
    assert_eq!(code, Code::PermissionDenied, "{message}");
    assert!(message.contains("block-caller"), "{message}");
}

#[tokio::test]
async fn every_rpc_is_served() {
    let ch = serve().await;
    let answers = answers(&ch).await;
    assert_eq!(
        answers.len(),
        7,
        "BlockDbService declares eight RPCs; SyncBlocks is tested on its own"
    );
    for (method, _stage, (code, message)) in answers {
        // A request with no scope is refused before any connection is taken,
        // so the lazy pool is never dialled.
        assert_eq!(code, Code::InvalidArgument, "{method}: {message}");
        assert!(message.contains("scope"), "{method}: {message}");
    }
}

/// A method the proto does not declare is refused by the generated router,
/// also as `UNIMPLEMENTED`: the seven above are the declared ones, and
/// the router knows no other.
#[tokio::test]
async fn an_undeclared_method_is_unimplemented_too() {
    let ch = serve().await;
    let (code, _) = call::<_, GetBlockResponse>(&ch, "Probe", GetBlockRequest::default()).await;
    assert_eq!(code, Code::Unimplemented);
}
