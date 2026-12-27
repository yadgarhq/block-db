//! `BlockDbService`: the RPC surface and its instrumentation.
//!
//! STAGE B3 (`plans/the-block-module.md`) serves `CreateBlock` (`write`),
//! `GetBlock` (`read`), `ListBlocks` (`list`) and `ResolveBlocks` (`resolve`).
//! What a handler does HERE is read the caller's deadline (ADR-1019), start a
//! `Call` (D67), hand off, and record what came back. B4 serves update, delete
//! and `LookupWrite`; until then each answers `UNIMPLEMENTED`, still observed.
//!
//! NO CALLER GATE YET. No criterion names one: `networkPolicy.clients`
//! (`[block]`) is the only admission rule.

use sqlx::MySqlPool;
use tonic::{Request, Response, Status};
use yadgar_dial::Deadline;
use yadgar_telemetry::estimator::Class;
use yadgar_telemetry::grpc::status_name;
use yadgar_telemetry::observe::{Call, Outcome};
use yadgar_telemetry::pb::yadgar::telemetry::v1::Kind;

use crate::pb::yadgar::block::v1::block_db_service_server::BlockDbService;
use crate::pb::yadgar::block::v1::*;
use crate::pb::yadgar::common::v1::Scope;

/// This service's name, on every telemetry record and on the rotation watcher's
/// gauges. ONE spelling, because a dashboard selects on it.
pub const SERVICE: &str = "block-db";

pub struct BlockDb {
    pub(crate) pool: MySqlPool,
}

impl BlockDb {
    pub fn new(pool: MySqlPool) -> Self {
        Self { pool }
    }

    /// The pool every RPC runs its one transaction on (D5).
    pub fn pool(&self) -> &MySqlPool {
        &self.pool
    }
}

/// Copy the scope fields a record needs, before the request is consumed.
///
/// Empty strings when the scope is absent: telemetry must never be the thing
/// that fails a request (D67).
fn tel_scope(scope: &Option<Scope>) -> yadgar_telemetry::observe::Scope {
    let field = |f: fn(&Scope) -> &String| scope.as_ref().map(f).cloned().unwrap_or_default();
    yadgar_telemetry::observe::Scope {
        request_id: field(|s| &s.request_id),
        instance_id: field(|s| &s.instance_id),
        user_id: field(|s| &s.user_id),
        project_id: field(|s| &s.project_id),
    }
}

/// What a handler records on success. `rows` is the one field that differs:
/// a list or a resolved set counts its rows.
fn envelope<T: prost::Message + std::fmt::Debug>(response: &T, rows: u32) -> Outcome {
    Outcome {
        status: "OK",
        payload: format!("{response:?}"),
        encoded_bytes: Some(prost::Message::encoded_len(response) as u64),
        class: Class::Envelope,
        rows,
        ..Default::default()
    }
}

/// The stub's answer: `UNIMPLEMENTED`, naming the RPC and the stage that
/// serves it.
pub fn not_yet<T>(rpc: &str, stage: &str) -> Result<T, Status> {
    Err(Status::unimplemented(format!(
        "{rpc} is not served yet: block-db serves it from stage {stage}"
    )))
}

#[tonic::async_trait]
impl BlockDbService for BlockDb {
    async fn create_block(
        &self,
        request: Request<CreateBlockRequest>,
    ) -> Result<Response<CreateBlockResponse>, Status> {
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(SERVICE, "CreateBlock", Kind::Write, tel_scope(&req.scope));
        call.run(
            async move { self.create(req, deadline).await },
            |r| envelope(r, 1),
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn get_block(
        &self,
        request: Request<GetBlockRequest>,
    ) -> Result<Response<GetBlockResponse>, Status> {
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(SERVICE, "GetBlock", Kind::Read, tel_scope(&req.scope));
        call.run(
            async move { self.get(req, deadline).await },
            |r| envelope(r, 1),
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn list_blocks(
        &self,
        request: Request<ListBlocksRequest>,
    ) -> Result<Response<ListBlocksResponse>, Status> {
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(SERVICE, "ListBlocks", Kind::Read, tel_scope(&req.scope));
        call.run(
            async move { self.list(req, deadline).await },
            |r| envelope(r, r.blocks.len() as u32),
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn resolve_blocks(
        &self,
        request: Request<ResolveBlocksRequest>,
    ) -> Result<Response<ResolveBlocksResponse>, Status> {
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(SERVICE, "ResolveBlocks", Kind::Read, tel_scope(&req.scope));
        call.run(
            async move { self.resolve(req, deadline).await },
            |r| envelope(r, r.blocks.len() as u32),
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn update_block(
        &self,
        request: Request<UpdateBlockRequest>,
    ) -> Result<Response<UpdateBlockResponse>, Status> {
        let req = request.into_inner();
        let call = Call::start(SERVICE, "UpdateBlock", Kind::Write, tel_scope(&req.scope));
        call.run(
            async move { not_yet("UpdateBlock", "B4") },
            |r| envelope(r, 1),
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn delete_block(
        &self,
        request: Request<DeleteBlockRequest>,
    ) -> Result<Response<DeleteBlockResponse>, Status> {
        let req = request.into_inner();
        let call = Call::start(SERVICE, "DeleteBlock", Kind::Write, tel_scope(&req.scope));
        call.run(
            async move { not_yet("DeleteBlock", "B4") },
            |r| envelope(r, 1),
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn lookup_write(
        &self,
        request: Request<LookupWriteRequest>,
    ) -> Result<Response<LookupWriteResponse>, Status> {
        let req = request.into_inner();
        let call = Call::start(SERVICE, "LookupWrite", Kind::Read, tel_scope(&req.scope));
        call.run(
            async move { not_yet("LookupWrite", "B4") },
            |r| envelope(r, 1),
            status_name,
        )
        .await
        .map(Response::new)
    }
}
