//! This module's migrations. `yadgar-store` runs them; it never holds them (D7).
//!
//! Migrations are APPENDED, never edited. A store that has applied version 1
//! never applies it again, and `yadgar-store` refuses to boot when an applied
//! migration's bytes changed, so `tests/migrations_frozen.rs` pins each digest.
//!
//! One function each rather than one list of literals: a migration is an
//! independent, immutable unit, and a name puts its reasoning next to its SQL.
//!
//! EACH MIGRATION IS ONE `CREATE TABLE`, a plain string literal: the argocd E4
//! pin audit admits it without a human only as class A (ADR-1099), and a second
//! statement, a `format!` or a table option other than ENGINE, CHARSET, COLLATE
//! and COMMENT is red there.
//!
//! EVERY TABLE IS `utf8mb4_nopad_bin` (#1107). Ids, keys, names and claim keys
//! compare byte for byte, with no case or accent folding and no trailing-space
//! padding. No column here is searched by a folded comparison, so the table
//! default carries it to every text column rather than one clause per column.
//!
//! NO `ROW_FORMAT=DYNAMIC` CLAUSE, although D56 names it: the E4 class A
//! grammar refuses the option. MariaDB's default row format is DYNAMIC, and
//! `tests/migration.rs` holds every table to it.
//!
//! LATER MIGRATIONS ARE APPENDED BY THEIR OWN STAGES (`plans/the-block-module.md`,
//! "Schema"): B8 adds the indexes its two sweeps read; the seeds plan's SD-B2
//! adds `origin`, `seed_key` and `block_sync_lock`. The migration order is the
//! merge order.

use yadgar_store::migrate::{Migration, MigrationError, MigrationSet};

pub fn migrations() -> Result<MigrationSet, MigrationError> {
    MigrationSet::new(vec![
        create_block(),
        create_block_owner(),
        block_write_claim(),
    ])
}

/// One row per block (ADR-1688, ADR-1689, ADR-1690).
///
/// - The `Meta` envelope columns are task-db's.
/// - `level` is `common.v1.Level`: SYSTEM 1, ORG 2, TEAM 3, USER 4. The
///   `CHECK` refuses any other number, whoever writes the row.
/// - `owner_key` is the owner within the level: the user id for USER, the team
///   id for TEAM, empty for ORG and SYSTEM.
/// - `project_key` is `Scope.project_id` for a USER row and empty for TEAM,
///   ORG and SYSTEM rows (ADR-1688: a USER block resolves only in its project).
/// - `live_name` is `name` while the row is live and NULL once `deleted_at` is
///   set, so the unique key `(level, owner_key, project_key, live_name)` frees
///   a deleted name. The key's `(level, owner_key)` prefix also serves B3's
///   reads; no other index is added here.
/// - `byte_cap` is 1 to 8,192 and `content_bytes` never exceeds it (ADR-1689).
///   `content` is `TEXT`: its 65,535 bytes hold the largest cap.
fn create_block() -> Migration {
    Migration {
        version: 1,
        name: "create_block".into(),
        sql: "CREATE TABLE block (
                  id             VARCHAR(96)  NOT NULL PRIMARY KEY,
                  version        BIGINT UNSIGNED NOT NULL DEFAULT 1,
                  project_id     VARCHAR(255) NOT NULL,
                  owner_user_id  VARCHAR(64)  NOT NULL,
                  team_id        VARCHAR(64)  NOT NULL DEFAULT '',
                  visibility     TINYINT      NOT NULL,
                  created_by     VARCHAR(64)  NOT NULL,
                  updated_by     VARCHAR(64)  NOT NULL,
                  created_at     TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  updated_at     TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP
                                              ON UPDATE CURRENT_TIMESTAMP,
                  deleted_at     TIMESTAMP    NULL DEFAULT NULL,
                  level          TINYINT      NOT NULL,
                  owner_key      VARCHAR(160) NOT NULL,
                  project_key    VARCHAR(255) NOT NULL,
                  name           VARCHAR(64)  NOT NULL,
                  live_name      VARCHAR(64)  AS (IF(deleted_at IS NULL, name, NULL)) STORED,
                  byte_cap       INT UNSIGNED NOT NULL,
                  content        TEXT         NOT NULL,
                  content_bytes  INT UNSIGNED NOT NULL,
                  content_sha256 BINARY(32)   NOT NULL,
                  UNIQUE KEY uq_block_live (level, owner_key, project_key, live_name),
                  CONSTRAINT ck_block_byte_cap CHECK (byte_cap BETWEEN 1 AND 8192),
                  CONSTRAINT ck_block_content_bytes CHECK (content_bytes <= byte_cap),
                  CONSTRAINT ck_block_level CHECK (level BETWEEN 1 AND 4)
              ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_nopad_bin"
            .into(),
    }
}

/// One row per owner that has ever written a block: the owner budget
/// (ADR-1689) and the lock that serialises an owner's budget changes.
///
/// - The key is the block's `(level, owner_key, project_key)`.
/// - `block_count` is at most 10 and `cap_bytes`, the sum of the live blocks'
///   `byte_cap`, at most 16,384. The `CHECK`s hold the budget whoever writes
///   the row; B3's conditional `UPDATE` refuses first, with `BLOCK_BUDGET:`.
fn create_block_owner() -> Migration {
    Migration {
        version: 2,
        name: "create_block_owner".into(),
        sql: "CREATE TABLE block_owner (
                  level          TINYINT      NOT NULL,
                  owner_key      VARCHAR(160) NOT NULL,
                  project_key    VARCHAR(255) NOT NULL,
                  block_count    INT UNSIGNED NOT NULL,
                  cap_bytes      INT UNSIGNED NOT NULL,
                  PRIMARY KEY (level, owner_key, project_key),
                  CONSTRAINT ck_block_owner_count CHECK (block_count <= 10),
                  CONSTRAINT ck_block_owner_bytes CHECK (cap_bytes <= 16384)
              ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_nopad_bin"
            .into(),
    }
}

/// The idempotency claim table, in the column contract of `yadgar-store`'s
/// claim unit (tag S1, ADR-1620: "Every new -db uses that unit and does not
/// copy it"), as agent-prompt-db's `agent_prompt_write`.
///
/// - `idem_key` is `VARCHAR(255)`, the bound the B2 criterion states.
/// - `response` is a `BLOB`: the stored answer the unit replays.
/// - `request_fingerprint` and `caller_fingerprint` exist from the first
///   migration (D9 as amended, ADR-1051).
fn block_write_claim() -> Migration {
    Migration {
        version: 3,
        name: "block_write_claim".into(),
        sql: "CREATE TABLE block_write (
                  project_id          VARCHAR(255) NOT NULL,
                  user_id             VARCHAR(64)  NOT NULL,
                  idem_key            VARCHAR(255) NOT NULL,
                  rpc                 VARCHAR(32)  NOT NULL,
                  response            BLOB         NOT NULL,
                  request_fingerprint BINARY(32)   NULL DEFAULT NULL,
                  caller_fingerprint  BINARY(32)   NULL DEFAULT NULL,
                  created_at          TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  PRIMARY KEY (project_id, user_id, idem_key)
              ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_nopad_bin"
            .into(),
    }
}
