# block-db

The `-db` twin of `block` (ADR-1617, ADR-1628). block-db is the only writer
of the block store: named, bounded context at the four levels SYSTEM, ORG,
TEAM and USER (ADR-1618, ADR-1688, ADR-1689). Only `block` calls it
(ADR-0610, ADR-0613).

Decisions in [`yadgarhq/docs`](https://github.com/yadgarhq/docs): stage B2 of
`plans/the-block-module.md`; D4 (the twin as connection concentrator), D5 (one
call, one transaction), D7 (capabilities, not SQL dialects), D69 (the probe),
D70 (how the protos get here).

## The service

`yadgar.block.v1.BlockDbService`, vendored from `yadgarhq/proto` at the tag in
`PROTO_VERSION`. It declares eight RPCs: `CreateBlock`, `GetBlock`,
`ListBlocks`, `ResolveBlocks`, `UpdateBlock`, `DeleteBlock`, `LookupWrite` and
`SyncBlocks`.

**Stage B3 serves `CreateBlock`, `GetBlock`, `ListBlocks` and `ResolveBlocks`,**
and the owner budget. **Stage B4 serves `UpdateBlock`, `DeleteBlock` and
`LookupWrite`.** An update or a delete takes its claim and a row lock before
any plain read (ADR-1852), and a cap change or a delete moves the owner budget
in the same transaction. **Stage B8 runs two sweeps** through the shared
`yadgar-sweep` crate on every replica: a block soft-deleted more than
`retention.tombstoneDays` ago is erased, and a claim older than
`retention.claimDays` is deleted (ADR-1719, ADR-1721, ADR-1841). **Seeds SD-B2
serves `SyncBlocks`**, the seeder's whole-set sync of one origin (SYSTEM,
GOVERNED or STARTER), callable by `block`'s client leaf only, and reads seeded
rows on the ADR-1618 ladder: SYSTEM, ORG, TEAM, the caller's USER row, then
STARTER.

## The schema

Four tables, appended and never edited (`src/schema.rs`;
`tests/migrations_frozen.rs` holds each digest). Migrations 4 and 5 (B8) add
the sweeps' indexes, `ix_block_deleted` on `block (deleted_at)` and
`ix_block_write_created` on `block_write (created_at)`. Migrations 6 to 10
(seeds SD-B2) add `origin` and `seed_key` with their `CHECK`s, put `origin`
into the live-name key and the owner key, and create `block_sync_lock`:

| table             | holds                                                                                           |
| ----------------- | ----------------------------------------------------------------------------------------------- |
| `block`           | one row per block; a name is unique within `(level, owner_key, project_key, origin)` while live |
| `block_owner`     | the owner budget: at most 10 blocks and 16,384 capped bytes per owner, project and origin       |
| `block_write`     | the idempotency claims, in the column contract of `yadgar-store`'s `idem` unit                  |
| `block_sync_lock` | the `SyncBlocks` sentinel: row 1, created and locked by the first sync                          |

## Boot order is a decision, not wiring

Probe → migrate → serve, and the process does not listen until all three succeed.

A capability gap is a boot failure (D7), and the probe runs before the pool is
declared ready (D69) so a failure is a crash-loop rather than a pod that accepts
traffic and fails queries. Under D68 the second shape is worse than useless: a pod
that starts and then errors is one the autoscaler adds replicas around.

This module requires `transactions` and `row-locking` — **not** vector or
full-text. It is an addressed module (D10); requiring either would make it refuse
to boot on an engine that serves it perfectly well.

## Installing

Install block-db from the published OCI chart: `helm install block-db oci://ghcr.io/yadgarhq/charts/block-db --version <version>`. The release pins that chart to the image digest.

A checkout of `chart/` renders `image.tag: latest`, a moving tag. Use a checkout for development only.

## Local development

```bash
podman run -d --name td -e MARIADB_ROOT_PASSWORD=probe -e MARIADB_DATABASE=probe \
  -p 3306:3306 mariadb:11.8
export YADGAR_TEST_DSN='mysql://root:probe@127.0.0.1:3306/probe'
cargo test
```

`protoc` must be on `PATH` — types are generated from the contract, never
hand-written (D16). The `rust-build` base image carries it; on NixOS,
`nix-shell -p protobuf`.

The tests **panic** rather than skip without `YADGAR_TEST_DSN`. A contract suite
that quietly passes with no engine behind it proves nothing, which is the state
this repository's dependency was in before D69.

## Configuration

| variable                                                        | required? — and what the chart renders                                                        |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| --------------------------------------------------------------- | --------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `DB_HOST` / `DB_PORT` / `DB_NAME` / `DB_USER`                   | required — from `database.host` / `.port` / `.name` / `.user`                                 |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `DB_PASSWORD_FILE`                                              | required — `/var/run/secrets/block-db/password`                                               | a mounted Secret the operator issued (D58) — never an env var                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `DB_MAX_CONNECTIONS` / `REPLICAS` / `DB_ENGINE_MAX_CONNECTIONS` | required — from `database.maxConnections`, the replica count, `database.engineMaxConnections` | the product is checked at boot and refused if it would exhaust the engine (D4)                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `DB_MIGRATION_LOCK_TIMEOUT_SECONDS`                             | required — from `database.migrationLockTimeoutSeconds`                                        | seconds a replica waits for another replica's migration lock; range 1..590 (`chart/values.schema.json`). Absent, empty, not a whole number or below 1 refuses the boot, naming the variable and the chart key (ADR-0569, ADR-0837)                                                                                                                                                                                                                                                                           |
| `RETENTION_TOMBSTONE_DAYS`                                      | required — from `retention.tombstoneDays`                                                     | days a soft-deleted block is kept before the tombstone sweep erases it; range 1..3650, no default (ADR-1721). Absent, empty, not a whole number or out of range refuses the boot, naming the variable and the chart key                                                                                                                                                                                                                                                                                      |
| `RETENTION_CLAIM_DAYS`                                          | required — from `retention.claimDays`                                                         | days a D9 claim replays before the claim sweep deletes it; range 2..3650, no default (ADR-1841). Refused as `RETENTION_TOMBSTONE_DAYS` is                                                                                                                                                                                                                                                                                                                                                                    |
| `DB_ACQUIRE_TIMEOUT_SECONDS`                                    | required — from `database.acquireTimeoutSeconds`                                              | seconds the pool waits for a free connection; range 1..13, kept below the caller's 14s request timeout (ADR-1006). Absent, empty or not a whole number refuses the boot, naming the variable and the chart key (ADR-0569, ADR-0837)                                                                                                                                                                                                                                                                          |
| `DB_IDLE_TIMEOUT_SECONDS`                                       | required — from `database.idleTimeoutSeconds`                                                 | seconds an idle connection is kept before the pool closes it; minimum 1 (`chart/values.schema.json`). Absent, empty or not a whole number refuses the boot, naming the variable and the chart key (ADR-0569, ADR-0837)                                                                                                                                                                                                                                                                                       |
| `DB_MAX_LIFETIME_SECONDS`                                       | required — from `database.maxLifetimeSeconds`                                                 | seconds before the pool retires a connection however busy it is; minimum 1 (`chart/values.schema.json`). Absent, empty or not a whole number refuses the boot, naming the variable and the chart key (ADR-0569, ADR-0837)                                                                                                                                                                                                                                                                                    |
| `DB_ENGINE_OPERATOR_RESERVE`                                    | required — from `database.engineOperatorReserve`                                              | connections kept back for an operator in the headroom check of D4; minimum 1, and `store` refuses zero at boot (ADR-0849). Absent, empty or not a whole number refuses the boot, naming the variable and the chart key (ADR-0569, ADR-0837)                                                                                                                                                                                                                                                                  |
| `DB_SSL_CA_FILE`                                                | optional — rendered only when `database.sslCaSecret` names a Secret                           | the certificate authority `verify_identity` checks the engine's certificate against. Unset means sqlx's own trust store — the PUBLIC web roots, which sign no operator-issued, RDS or Aurora certificate — so `verify_identity` against a privately-signed engine is refused without this. Setting it WIDENS the trust set rather than replacing it: sqlx seeds the public roots first and appends this file, which is why a CA alone never made `verify_ca` safe. Inert under the three non-verifying modes |
| `DB_SSL_MODE`                                                   | required — from `database.sslMode`                                                            | how TLS is negotiated to the engine, for BOTH D7's boot probe and the serving pool: `disabled`, `preferred`, `required`, `verify_identity`. An unrecognised value refuses the boot, and so does a `DB_REQUIRE_TLS` left over from before this key replaced it. `verify_ca` still PARSES — the refusal above lists it — but no connection can be built with it: it named a check sqlx does not perform, so `store` refuses it at boot and the process exits naming `verify_identity`                          |
| `LISTEN`                                                        | required — `0.0.0.0:50051`, matching the chart's `containerPort`                              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `LISTEN_MAX_CONCURRENT_STREAMS`                                 | required — `server.limits.maxConcurrentStreams` (256)                                         | HTTP/2 streams per connection; range 1..10000 (ADR-1006)                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `LISTEN_KEEPALIVE_INTERVAL_SECS`                                | required — `server.limits.keepaliveIntervalSeconds` (30)                                      | range 2..3600                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `LISTEN_KEEPALIVE_TIMEOUT_SECS`                                 | required — `server.limits.keepaliveTimeoutSeconds` (10)                                       | range 1..600, and below the interval; the chart refuses a pair that is not                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `LISTEN_MAX_HEADER_LIST_BYTES`                                  | required — `server.limits.maxHeaderListBytes` (16384)                                         | range 1024..1048576                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `LISTEN_MAX_CONNECTION_AGE_SECS`                                | required — `server.limits.maxConnectionAgeSeconds` (1800)                                     | range 1..86400; seconds a connection lives before GOAWAY. Read by yadgar-lifecycle from v0.4.0 on, ignored by older releases                                                                                                                                                                                                                                                                                                                                                                                 |

## The Service is headless, deliberately

A normal Service balances at L4, and a gRPC client holds one long-lived HTTP/2
connection — so it would pin to a single pod and leave the rest idle.
`clusterIP: None` publishes every pod address and the client balances across them
(D23).
