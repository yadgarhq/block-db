//! `block-db` — the only writer of the block store (D4).
//!
//! It holds no business rules. Its job is the boundary: one call is one
//! transaction (D5), identity and scope are enforced here, and the logic service
//! `block` reaches this store only over gRPC — never by opening a
//! connection of its own.
//!
//! Stage B2 of `plans/the-block-module.md` built boot, TLS and the schema.
//! Stage B3 serves create, get, list and resolve, and the owner budget. B4
//! serves update, delete and `LookupWrite`. B8 erases tombstones and prunes
//! claims through the shared `yadgar-sweep` crate. Seeds SD-B2
//! (`plans/the-seeds-module.md`) adds `origin`, `seed_key`, the sync sentinel,
//! `SyncBlocks` with the owner budget, and the ADR-1618 ladder over seeded
//! rows.

#![forbid(unsafe_code)]

pub mod boot;
pub mod budget;
pub mod caller;
pub mod list;
pub mod lookup;
pub mod reach;
pub mod read;
pub mod resolve;
pub mod rotate;
pub mod schema;
pub mod service;
pub mod setting;
pub mod sweep;
pub mod sync;
pub mod txn;
pub mod write;

/// Generated from the vendored contract (D16, D70).
///
/// The module tree MIRRORS the protobuf package path, and has to: generated
/// cross-package references are emitted as `super::super::common::v1::Meta`, so
/// a flattened tree fails to compile with an error that points at generated code
/// rather than at this file.
pub mod pb {
    pub mod yadgar {
        pub mod common {
            pub mod v1 {
                tonic::include_proto!("yadgar.common.v1");
            }
        }
        pub mod block {
            pub mod v1 {
                tonic::include_proto!("yadgar.block.v1");
            }
        }
    }
}
