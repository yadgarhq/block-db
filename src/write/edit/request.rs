//! The request checks of `UpdateBlock` and `DeleteBlock`: every refusal a
//! request earns before a connection is taken, and D9's payload (the store
//! digest a claim compares when no caller fingerprint decides).

use prost::Message as _;
use prost_types::FieldMask;
use sha2::{Digest, Sha256};
use tonic::Status;

use crate::lookup::caller_fingerprint;
use crate::pb::yadgar::block::v1::{DeleteBlockRequest, UpdateBlockRequest};
use crate::pb::yadgar::common::v1::{Idempotency, Scope};
use crate::reach::scope_of;
use crate::write::{DEFAULT_CAP, MAX_CAP, MAX_KEY_CHARS};

/// The paths an update may name (ADR-1690; the name is immutable).
const CONTENT: &str = "content";
const BYTE_CAP: &str = "byte_cap";

/// One update, checked before a connection is taken.
pub(super) struct Update<'a> {
    pub(super) scope: &'a Scope,
    pub(super) key: &'a str,
    pub(super) caller: Option<[u8; 32]>,
    pub(super) id: &'a str,
    pub(super) expect_version: u64,
    /// The new content, its SHA-256, when the mask names it.
    pub(super) content: Option<(&'a str, [u8; 32])>,
    /// The new cap, 0 already read as [`DEFAULT_CAP`], when the mask names it.
    pub(super) cap: Option<u32>,
    pub(super) payload: Vec<u8>,
}

/// One delete, checked before a connection is taken.
pub(super) struct Delete<'a> {
    pub(super) scope: &'a Scope,
    pub(super) key: &'a str,
    pub(super) caller: Option<[u8; 32]>,
    pub(super) id: &'a str,
    pub(super) expect_version: u64,
    pub(super) payload: Vec<u8>,
}

/// The CAS row: the target id at the expected version, live, USER, the
/// caller's, in the caller's project.
pub(super) struct Target<'a> {
    pub(super) id: &'a str,
    pub(super) version: u64,
    pub(super) scope: &'a Scope,
}

/// The request key, or empty, at most [`MAX_KEY_CHARS`] characters.
fn key_of(idempotency: &Option<Idempotency>) -> Result<&str, Status> {
    let key = idempotency.as_ref().map_or("", |i| i.key.as_str());
    if key.chars().count() > MAX_KEY_CHARS {
        return Err(Status::invalid_argument(format!(
            "the idempotency key is over {MAX_KEY_CHARS} characters"
        )));
    }
    Ok(key)
}

/// The mask as a sorted set of `byte_cap` and `content`. Absent, empty or any
/// other path is `INVALID_ARGUMENT`.
fn paths_of(mask: Option<&FieldMask>) -> Result<Vec<String>, Status> {
    let mut paths = mask.map(|m| m.paths.clone()).unwrap_or_default();
    if paths.is_empty() {
        return Err(Status::invalid_argument(
            "mask is required: name content, byte_cap or both",
        ));
    }
    if let Some(bad) = paths
        .iter()
        .find(|p| ![CONTENT, BYTE_CAP].contains(&p.as_str()))
    {
        return Err(Status::invalid_argument(format!(
            "mask path {bad:?} is not content or byte_cap (the name is immutable)"
        )));
    }
    paths.sort();
    paths.dedup();
    Ok(paths)
}

/// `byte_cap` as an edit sends it: 0 is [`DEFAULT_CAP`] (ADR-1689, the plan's
/// "Fields and bounds": create and edit), over [`MAX_CAP`] is refused.
fn cap_of(sent: u32) -> Result<u32, Status> {
    match sent {
        0 => Ok(DEFAULT_CAP),
        n if n > MAX_CAP => Err(Status::invalid_argument(format!(
            "byte_cap {n} is over {MAX_CAP} (ADR-1689)"
        ))),
        n => Ok(n),
    }
}

pub(super) fn over_cap(bytes: usize, cap: u32) -> Status {
    Status::invalid_argument(format!(
        "content is {bytes} bytes, over its byte_cap of {cap}"
    ))
}

impl<'a> Update<'a> {
    pub(super) fn of(req: &'a UpdateBlockRequest) -> Result<Self, Status> {
        let scope = scope_of(&req.scope)?;
        let key = key_of(&req.idempotency)?;
        let caller = caller_fingerprint(&req.caller_fingerprint)?;
        let paths = paths_of(req.mask.as_ref())?;
        let has = |p: &str| paths.iter().any(|q| q == p);
        let cap = has(BYTE_CAP).then(|| cap_of(req.byte_cap)).transpose()?;
        if has(CONTENT) {
            // Over any cap there is, or over the cap this same request sets.
            let bound = cap.unwrap_or(MAX_CAP);
            if req.content.len() > bound as usize {
                return Err(over_cap(req.content.len(), bound));
            }
        }
        // D9's payload: id, expect_version, the sorted mask and each masked
        // field as sent. Not the scope, the key or the caller fingerprint.
        let payload = UpdateBlockRequest {
            id: req.id.clone(),
            expect_version: req.expect_version,
            mask: Some(FieldMask {
                paths: paths.clone(),
            }),
            content: if has(CONTENT) {
                req.content.clone()
            } else {
                String::new()
            },
            byte_cap: if has(BYTE_CAP) { req.byte_cap } else { 0 },
            ..Default::default()
        }
        .encode_to_vec();
        Ok(Self {
            scope,
            key,
            caller,
            id: &req.id,
            expect_version: req.expect_version,
            content: has(CONTENT).then(|| {
                let sha: [u8; 32] = Sha256::digest(req.content.as_bytes()).into();
                (req.content.as_str(), sha)
            }),
            cap,
            payload,
        })
    }

    pub(super) fn target(&self) -> Target<'a> {
        Target {
            id: self.id,
            version: self.expect_version,
            scope: self.scope,
        }
    }
}

impl<'a> Delete<'a> {
    pub(super) fn of(req: &'a DeleteBlockRequest) -> Result<Self, Status> {
        let scope = scope_of(&req.scope)?;
        let key = key_of(&req.idempotency)?;
        let caller = caller_fingerprint(&req.caller_fingerprint)?;
        // D9's payload: id and expect_version.
        let payload = DeleteBlockRequest {
            id: req.id.clone(),
            expect_version: req.expect_version,
            ..Default::default()
        }
        .encode_to_vec();
        Ok(Self {
            scope,
            key,
            caller,
            id: &req.id,
            expect_version: req.expect_version,
            payload,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mask(paths: &[&str]) -> FieldMask {
        FieldMask {
            paths: paths.iter().map(|p| p.to_string()).collect(),
        }
    }

    #[test]
    fn the_mask_is_a_sorted_set_of_two_paths() {
        assert_eq!(
            paths_of(Some(&mask(&["content", "byte_cap", "content"]))).expect("ok"),
            ["byte_cap", "content"]
        );
        for bad in [&["name"][..], &[][..], &["content", "level"][..]] {
            assert!(paths_of(Some(&mask(bad))).is_err(), "{bad:?}");
        }
        assert!(paths_of(None).is_err());
    }

    #[test]
    fn zero_is_the_default_cap_and_over_8192_is_refused() {
        assert_eq!(cap_of(0).expect("0"), DEFAULT_CAP);
        assert_eq!(cap_of(1).expect("1"), 1);
        assert_eq!(cap_of(MAX_CAP).expect("max"), MAX_CAP);
        assert!(cap_of(MAX_CAP + 1).is_err());
    }
}
