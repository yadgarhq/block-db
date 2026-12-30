//! `BlockDbService`: the RPC surface and its instrumentation.
//!
//! STAGE B3 (`plans/the-block-module.md`) serves `CreateBlock` (`write`),
//! `GetBlock` (`read`), `ListBlocks` (`list`) and `ResolveBlocks` (`resolve`).
//! STAGE B4 serves `UpdateBlock` and `DeleteBlock` (`write::edit`) and
//! `LookupWrite` (`lookup`). Seeds SD-B2 serves `SyncBlocks` (`sync`), the one
//! RPC proto v13.3.0 added. What a handler does HERE is read the caller's
//! deadline (ADR-1019), start a `Call` (D67), hand off, and record what came
//! back.
//!
//! ONE CALLER GATE, ON `SyncBlocks` ONLY (seeds SD-B2, [`crate::caller`]): it
//! admits `block`'s leaf with a U0 scope and nothing else (ADR-1888). Every other RPC keeps
//! `networkPolicy.clients` (`[block]`) as its only admission rule.

use sqlx::MySqlPool;
use tonic::{Request, Response, Status};
use yadgar_dial::Deadline;
use yadgar_lifecycle::serve_tls::caller_common_name;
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

/// The scope D67 records for a `SyncBlocks` call (the estate's answer to
/// ledger 1580 is project-db's `recorded_scope`, yaadgaar 630; agent-prompt-db
/// took it in yaadgaar 1412).
///
/// The handler starts its `Call` before [`crate::caller::admit`] runs, so a
/// refused call is recorded too. On a refused call every identity field of the
/// `Scope` is a claim nobody verified, and a record carrying it would
/// attribute the refusal to the principal the caller named. So a refused call
/// records `request_id` only: D67's join key, which is not an identity claim.
/// An admitted call records the whole scope.
///
/// ONE FUNCTION DECIDES BOTH: it calls `admit`, which `sync_as` refuses on.
fn recorded_scope(caller: Option<&str>, scope: &Option<Scope>) -> yadgar_telemetry::observe::Scope {
    let claimed = tel_scope(scope);
    if crate::caller::admit(caller, scope.as_ref()).is_ok() {
        return claimed;
    }
    yadgar_telemetry::observe::Scope {
        request_id: claimed.request_id,
        ..Default::default()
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
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(SERVICE, "UpdateBlock", Kind::Write, tel_scope(&req.scope));
        call.run(
            async move { self.update(req, deadline).await },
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
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(SERVICE, "DeleteBlock", Kind::Write, tel_scope(&req.scope));
        call.run(
            async move { self.delete(req, deadline).await },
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
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(SERVICE, "LookupWrite", Kind::Read, tel_scope(&req.scope));
        call.run(
            async move { self.lookup(req, deadline).await },
            |r| envelope(r, 1),
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn sync_blocks(
        &self,
        request: Request<SyncBlocksRequest>,
    ) -> Result<Response<SyncBlocksResponse>, Status> {
        // READ BEFORE THE REQUEST IS CONSUMED: the peer chain lives on the
        // request's extensions, and `into_inner` drops them.
        let caller = caller_common_name(&request);
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(
            SERVICE,
            "SyncBlocks",
            Kind::Write,
            // THE CLAIMED SCOPE ONLY WHEN THE CALL WOULD BE ADMITTED.
            recorded_scope(caller.as_deref(), &req.scope),
        );
        call.run(
            async move { self.sync_as(caller.as_deref(), req, deadline).await },
            |r| envelope(r, r.declared),
            status_name,
        )
        .await
        .map(Response::new)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::caller::SYNC_CALLER;

    /// A scope claiming every identity field, as a refused sync might.
    fn claimed() -> Option<Scope> {
        Some(Scope {
            request_id: "r-1".into(),
            instance_id: "i-1".into(),
            user_id: yadgar_store::SYSTEM_USER_ID.into(),
            project_id: "a/claimed".into(),
            ..Default::default()
        })
    }

    /// An admitted sync records its scope whole.
    #[test]
    fn an_admitted_sync_records_its_scope_whole() {
        let tel = recorded_scope(Some(SYNC_CALLER), &claimed());
        assert_eq!(
            (
                &*tel.request_id,
                &*tel.instance_id,
                &*tel.user_id,
                &*tel.project_id
            ),
            ("r-1", "i-1", yadgar_store::SYSTEM_USER_ID, "a/claimed")
        );
    }

    /// A refused sync records `request_id` and no identity claim.
    #[test]
    fn a_refused_sync_records_only_its_request_id() {
        for caller in [None, Some(""), Some("seeder-caller"), Some("Block-Caller")] {
            let tel = recorded_scope(caller, &claimed());
            assert_eq!(tel.request_id, "r-1", "{caller:?}");
            assert_eq!(tel.instance_id, "", "{caller:?}");
            assert_eq!(tel.user_id, "", "{caller:?}");
            assert_eq!(tel.project_id, "", "{caller:?}");
        }
        assert_eq!(recorded_scope(None, &None).request_id, "");
    }

    /// The right leaf with a scope that is not U0 is refused too, so it
    /// records `request_id` only (ADR-1888): the named user is a claim.
    #[test]
    fn a_right_leaf_with_a_non_u0_scope_records_only_its_request_id() {
        let mut scope = claimed();
        scope.as_mut().unwrap().user_id = "yadgar:user:0192f0a0-0000-7000-8000-000000000042".into();
        let tel = recorded_scope(Some(SYNC_CALLER), &scope);
        assert_eq!(tel.request_id, "r-1");
        assert_eq!(tel.instance_id, "");
        assert_eq!(tel.user_id, "");
        assert_eq!(tel.project_id, "");
    }
}
