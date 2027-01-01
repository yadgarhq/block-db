//! This module's migrations. `yadgar-store` runs them; it never holds them (D7).
//!
//! Migrations are APPENDED, never edited. A store that has applied version 1
//! never applies it again, and `yadgar-store` refuses to boot when an applied
//! migration's bytes changed, so `tests/migrations_frozen.rs` pins each digest.
//!
//! One function each rather than one list of literals: a migration is an
//! independent, immutable unit, and a name puts its reasoning next to its SQL.
//!
//! EACH MIGRATION IS ONE STATEMENT, a plain string literal: the argocd E4 pin
//! audit admits a `CREATE TABLE` without a human only as class A and a
//! non-unique `CREATE INDEX` as class B (ADR-1099), and a second statement, a
//! `format!` or a table option other than ENGINE, CHARSET, COLLATE and COMMENT
//! is red there. Seeds SD-B2's migrations: 6 and 8 are class C (`ADD COLUMN`
//! with a literal default or nullable) and 10 is class A. 7 (`CHECK`s and
//! unique keys on the shipped `block`) and 9 (`block_owner`'s primary key) are
//! in no class, so E4 holds the SD-B2 pin for a human (ADR-1882: a `CHECK` on a
//! shipped table is human-gated). There is no seed `INSERT`: the sync creates
//! the sentinel row itself (`crate::sync`), so no allowlist entry is needed.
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
//! "Schema"): B8 adds the indexes its two sweeps read (migrations 4 and 5); the
//! seeds plan's SD-B2 adds `origin`, `seed_key` and `block_sync_lock`
//! (migrations 6 to 10). The migration order is the merge order.

use yadgar_store::migrate::{Migration, MigrationError, MigrationSet};

pub fn migrations() -> Result<MigrationSet, MigrationError> {
    MigrationSet::new(vec![
        create_block(),
        create_block_owner(),
        block_write_claim(),
        block_deleted_index(),
        block_write_created_index(),
        block_origin_columns(),
        block_origin_constraints(),
        block_owner_origin_column(),
        block_owner_origin_key(),
        create_block_sync_lock(),
        exact_seed_key(),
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

/// The tombstone sweep's index (stage B8, ADR-1719 BGQ5).
///
/// The sweep erases `block` rows whose `deleted_at` is older than
/// `retention.tombstoneDays`, in batches of 1,000 ordered by `deleted_at`. No
/// other index starts with `deleted_at`, so without this one every batch scans
/// the table and locks every row it reads. A live row's `deleted_at` is NULL,
/// which no `deleted_at < ?` range reaches.
///
/// **TWO MIGRATIONS, NOT THE PLAN'S ONE.** The plan appends one migration with
/// both indexes. The two indexes are on two tables, and the argocd E4 gate
/// refuses a migration of more than one statement (ADR-1099), so each index is
/// its own migration: this one and [`block_write_created_index`].
///
/// **`CREATE INDEX`, NOT `ALTER TABLE … ADD INDEX`**, as project-db's migration
/// 9: E4 admits `ALTER TABLE` only for `ADD COLUMN`, and a non-unique
/// `CREATE INDEX` is class B. MariaDB 11.8 builds a secondary InnoDB index in
/// place and without a write lock by default.
///
/// **`IF NOT EXISTS`, BECAUSE DDL IS NOT TRANSACTIONAL:** if the index is built
/// and the ledger row is not written, the next boot applies this again instead
/// of failing on a duplicate index name.
fn block_deleted_index() -> Migration {
    Migration {
        version: 4,
        name: "block_deleted_index".into(),
        sql: "CREATE INDEX IF NOT EXISTS ix_block_deleted ON block (deleted_at)".into(),
    }
}

/// The claim sweep's index (stage B8, ADR-1841), the claim table's age index as
/// background B1 adds it to task-db.
///
/// The sweep deletes `block_write` claims older than `retention.claimDays`, in
/// batches of 1,000 ordered by `created_at`. The primary key
/// `(project_id, user_id, idem_key)` is not ordered by time. The reasons for
/// one statement, `CREATE INDEX` and `IF NOT EXISTS` are
/// [`block_deleted_index`]'s.
fn block_write_created_index() -> Migration {
    Migration {
        version: 5,
        name: "block_write_created_index".into(),
        sql: "CREATE INDEX IF NOT EXISTS ix_block_write_created ON block_write (created_at)".into(),
    }
}

/// Seeds SD-B2: where a row came from (ADR-1618) and its stable name in that
/// origin (`plans/the-seeds-module.md`, The lock 2 and Identity).
///
/// - `origin` is `common.v1.Origin`: USER 1, STARTER 2, GOVERNED 3, SYSTEM 4.
///   Every existing row is a runtime row, so the literal default 1 is true of
///   each one, and "origin <> 1" means "seeded".
/// - `seed_key` is NULL on a USER row. It is `utf8mb4_bin`, the collation the
///   plan states, not the table's `utf8mb4_nopad_bin`: the sync admits only
///   keys of the plan's grammar (`crate::sync::declared`), ASCII with no space,
///   so pad and no-pad compare them alike.
///   (Migration 11 moves it to `utf8mb4_nopad_bin`: ADR-1808 allows
///   `utf8mb4_bin` only where a CHECK forbids spaces.)
///
/// Class C for E4: two `ADD COLUMN`s, one `NOT NULL` with a literal default,
/// one nullable. `IF NOT EXISTS`, because DDL is not transactional: a re-run
/// after the columns were added and the ledger row was not is a no-op. No
/// `ALGORITHM` or `LOCK` clause, although the plan's schema section asks for
/// one: the class C grammar refuses both, and MariaDB 11.8 adds a column with
/// a constant default in place (instant) by default.
fn block_origin_columns() -> Migration {
    Migration {
        version: 6,
        name: "block_origin_columns".into(),
        sql: "ALTER TABLE block
                  ADD COLUMN IF NOT EXISTS origin   TINYINT NOT NULL DEFAULT 1,
                  ADD COLUMN IF NOT EXISTS seed_key VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL"
            .into(),
    }
}

/// Seeds SD-B2: what the engine holds every writer of `block` to.
///
/// LEVEL NUMBERS ARE `common.v1.Level` (SYSTEM 1, ORG 2, TEAM 3, USER 4), as
/// `create_block`'s. The seeds plan writes these `CHECK`s in the older order
/// (USER 1, SYSTEM 4); docs #1229 tracks that text. Translated:
///
/// - `ck_block_origin`: `origin` is 1 to 4.
/// - `ck_block_seed_key`: `seed_key` is NULL exactly on a USER row.
/// - `ck_block_origin_level`: a USER row exactly at level USER.
/// - `ck_block_governed_level`: GOVERNED only at ORG or TEAM.
/// - `ck_block_installation_level`: STARTER and SYSTEM only at level SYSTEM.
/// - `uq_block_seed_key`: one row per seed key, live or deleted, so a re-sync
///   addresses the same row.
/// - `uq_block_live` gains `origin`, so a SYSTEM row and a STARTER row of one
///   name (both level 1 with empty owner and project keys) both stand. It goes
///   after `project_key`, so the `(level, owner_key, project_key)` prefix B3's
///   reads use stays the key's left prefix. Dropped and re-added in this one
///   statement, so no moment has no unique key.
///
/// Every existing row is a USER row (`origin` 1, level 4, NULL key), so each
/// `CHECK` holds on the rows the engine validates as it adds it. In no E4
/// class: E4 holds the pin for a human (ADR-1882).
fn block_origin_constraints() -> Migration {
    Migration {
        version: 7,
        name: "block_origin_constraints".into(),
        sql: "ALTER TABLE block
                  ADD CONSTRAINT ck_block_origin CHECK (origin BETWEEN 1 AND 4),
                  ADD CONSTRAINT ck_block_seed_key CHECK ((origin = 1) = (seed_key IS NULL)),
                  ADD CONSTRAINT ck_block_origin_level CHECK ((origin = 1) = (level = 4)),
                  ADD CONSTRAINT ck_block_governed_level CHECK (origin <> 3 OR level IN (2, 3)),
                  ADD CONSTRAINT ck_block_installation_level CHECK (origin NOT IN (2, 4) OR level = 1),
                  ADD UNIQUE KEY uq_block_seed_key (seed_key),
                  DROP INDEX uq_block_live,
                  ADD UNIQUE KEY uq_block_live (level, owner_key, project_key, origin, live_name)"
            .into(),
    }
}

/// Seeds SD-B2: the owner budget is counted per origin (the seeds plan,
/// "Schema per module": `block_owner`'s key gains `origin`). Every existing
/// owner row is a USER owner, so the literal default 1 is true of each one.
/// Class C for E4; `IF NOT EXISTS` for the reason [`block_origin_columns`]
/// gives.
fn block_owner_origin_column() -> Migration {
    Migration {
        version: 8,
        name: "block_owner_origin_column".into(),
        sql: "ALTER TABLE block_owner ADD COLUMN IF NOT EXISTS origin TINYINT NOT NULL DEFAULT 1"
            .into(),
    }
}

/// Seeds SD-B2: `block_owner`'s primary key gains `origin`, so the SYSTEM and
/// STARTER owners, which share level 1 and the empty owner and project keys,
/// each have their own budget of 10 blocks and 16,384 bytes. `origin` goes
/// last, so `(level, owner_key, project_key)` stays the key's left prefix.
/// Dropped and re-added in one statement. In no E4 class: E4 holds the pin.
fn block_owner_origin_key() -> Migration {
    Migration {
        version: 9,
        name: "block_owner_origin_key".into(),
        sql: "ALTER TABLE block_owner
                  DROP PRIMARY KEY,
                  ADD PRIMARY KEY (level, owner_key, project_key, origin)"
            .into(),
    }
}

/// Seeds SD-B2: the sync sentinel (the plan, The sync verb 2).
///
/// **NO ROW IS SEEDED HERE.** `SyncBlocks` opens with
/// `INSERT INTO block_sync_lock (id) VALUES (1) ON DUPLICATE KEY UPDATE id = id`,
/// which takes the exclusive lock on row 1 whether it exists or not, as
/// `budget::lock_owner` takes an owner row. A seed `INSERT` migration would be
/// class D only once argocd's `migration_seed_allowlist.json` named it, and E4
/// would hold it until a human did. The `CHECK` pins the one row: a sync
/// locking row 1 would not exclude a writer that locked row 2. Class A.
fn create_block_sync_lock() -> Migration {
    Migration {
        version: 10,
        name: "create_block_sync_lock".into(),
        sql: "CREATE TABLE IF NOT EXISTS block_sync_lock (
                  id TINYINT UNSIGNED NOT NULL PRIMARY KEY,
                  CONSTRAINT ck_block_sync_lock_one CHECK (id = 1)
              ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_nopad_bin"
            .into(),
    }
}

/// **`seed_key` COMPARES BYTE FOR BYTE** (ADR-1808, yaadgaar #1493; the same
/// class as task-db's migration 12, project-db's migration 10 and iam-db's
/// migration 24).
///
/// Migration 6 put `seed_key` on `utf8mb4_bin`, which is PAD SPACE in
/// MariaDB: `'system/x '` equals `'system/x'`, so `uq_block_seed_key` held
/// them as one key and `WHERE seed_key = 'system/x '` found the `system/x`
/// row. ADR-1808 allows `utf8mb4_bin` only where a CHECK forbids spaces; the
/// sync's grammar (`crate::sync::declared`) is application code, so the
/// column takes the table's `utf8mb4_nopad_bin` like every other key here.
/// (The task's other option, a CHECK that forbids spaces, would copy the table
/// to validate it and keep a second collation for one column.) Type,
/// nullability and default are kept.
///
/// **NO ROW CAN FAIL IT.** `block` has no foreign key, and the new collation
/// holds apart everything the old one held apart, so `uq_block_seed_key` stays
/// unique. No CHECK compares `seed_key`'s text: `ck_block_seed_key` tests only
/// whether it is NULL. MariaDB 11.8.9 makes the change without copying the
/// table (`NOCOPY`: the unique index is rebuilt).
///
/// **SAFE TO RE-RUN, SO NO GUARD.** A MODIFY to the definition the column
/// already has succeeds again.
///
/// In no E4 class (`ALTER TABLE ... MODIFY`): E4 holds the pin for a human.
fn exact_seed_key() -> Migration {
    Migration {
        version: 11,
        name: "exact_seed_key".into(),
        sql:
            "ALTER TABLE block
                  MODIFY seed_key VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_nopad_bin NULL"
                .into(),
    }
}
