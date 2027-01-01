# Migration notes

Commands for a human to run, and orderings a human must decide. Nothing here is
applied automatically.

## Migration 11: `block.seed_key` moves to `utf8mb4_nopad_bin` (yaadgaar #1493)

**The argocd gate holds this release.** E4 (ADR-1099) admits no `ALTER TABLE
... MODIFY`. Max pins it by hand, with a NEEDS-HUMAN ack. Nothing in this pull
request touches argocd.

**What it does.** Migration 11 (`exact_seed_key`, `src/schema.rs`) is one
`ALTER TABLE block MODIFY seed_key VARCHAR(255) CHARACTER SET utf8mb4 COLLATE
utf8mb4_nopad_bin NULL` (ADR-1808). Type, nullability and default are kept.
Every other character column has been `utf8mb4_nopad_bin`, the table default,
since migration 1.

**No release gate.** No row can make migration 11 fail:

- `block` has no foreign key.
- The new collation holds apart every pair of keys the old one held apart, so
  `uq_block_seed_key` stays unique.
- No CHECK compares the text of `seed_key`: `ck_block_seed_key` tests only
  whether it is NULL.
- MariaDB 11.8.9 makes the change with `ALGORITHM=NOCOPY` (the unique index is
  rebuilt; `INSTANT` is refused, "ADD INDEX"). The table is not copied.

**Informational check. Expected 0; it does not stop boot.** Seed keys outside
the sync's grammar, which only a hand-written row can hold. After migration
11 such a key matches only its own spelling, so a sync that declares the
grammatical spelling inserts a new row beside it.

```sql
SELECT COUNT(*) FROM block
 WHERE seed_key IS NOT NULL
   AND (seed_key LIKE BINARY '% ' OR seed_key REGEXP BINARY '[A-Z ]');
```

**Cost.** Measured on a 2-CPU, 2 GiB container on the CI image (digest
`2439dcd7…`) with 100,000 seeded `block` rows: 0.06 s. Not measured on the
estate.

**No undo.** `yadgar-store` refuses to boot an older image against a store at
11, and there is no down migration. Going back means restoring a backup taken
before the pin.
