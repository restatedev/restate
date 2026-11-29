# restate-partition-store

## What the partition store is

Restate splits its work into partitions. The **partition store** is one
partition's local state: a RocksDB column family holding everything the
partition processor applies from the log, such as invocation status, journals,
user state, promises, locks, timers, and the virtual queues with their entries.
It also holds the partition's own bookkeeping, like which storage features and
migrations have been applied. Every key starts with a key kind, and keys of
partition-keyed tables continue with the partition key, so, within each key
kind, one partition's data is one contiguous range of keys.

This crate also owns the store's **derived data**: secondary indexes and
statistics computed from the stored tables, and the machinery that builds them
while the partition keeps running. The same machinery runs **one-time
migrations** of stored data online. Read the rest before adding an index, a
statistic, a data migration or a backfill here or in the worker; to write a
migration, start with the guide in `src/migrations/online.rs`.

## The concepts, in the order you need them

**Source tables.** Derived data is computed from a *source table*: one of the
store's tables whose rows are read by the mechanisms below. Today the only
source of indexes is the virtual queues' `entry_status` table: the walk records
name it, and the definitions apply to its rows. One-time migrations may walk
other tables (`walk::Source`). This document uses `entry_status` as its running
example.
Its rows describe each queued unit of work (an *entry*, for example an
invocation): its stage (inbox, running, suspended, finished, …), its status, its
timing statistics, and more. Where this document says "entry", read "a row of
the source table"; where it names a stage or a service, it is speaking about
that example.

**Index definition.** A piece of code with a stable, versioned name, such as
`"entry_by_stage_service/1"`, that says which entries belong to the index and
what to store for each of them. There are two kinds:
- a **secondary index** stores one key per member row, ordered by chosen
  fields, so that queries can scan, for example, "entries of service X in stage
  Y, newest first" without reading every row;
- an **aggregate index**, also called a statistic, stores counters, such as the
  number of entries per service and stage. Counters are updated by sending
  RocksDB a signed delta, which RocksDB adds to the stored value later; this
  avoids reading the counter on every write.

A secondary index's key, field by field, and the views tables read it through
are declared with `define_secondary_index!`: its rustdoc (`src/index/macros.rs`)
and the `index::binding` module docs explain the declaration and what the build
and the generated tests check. How the V2 planner chooses among indexes is in
the `access` module docs of `restate-distributed-datafusion`.

**Index.** One concrete build of a definition inside one partition store. The
store gives it an **index ID**, a number that prefixes all of its keys, so a
build's keys are one key range. Rebuilding a definition creates a new index with
a new ID; IDs are never reused.

**Keeping an index up to date.** Two mechanisms do this.
- **Writes.** Whenever the processor changes a row of the source table, it also
  updates every **maintained** index over that table, the ones being built or
  Complete: remove what the row's old state
  contributed, add what the new state contributes. If the index doesn't contain
  the old state yet, because the index is newer than the row, the write only
  adds. We call that *adopting* the row.
- **A backfill walk.** A new index doesn't yet contain the rows that existed
  before it. A **walk** visits those rows in key order, adds each one and records
  the index's token on it (below). It runs in small **slices**, each inside one
  of the processor's own transactions, between the processor's regular work, and
  remembers how far it got in a **cursor** so it can resume after a restart. The
  cursor is only a bookmark: no write consults it.

**Status.** An index is `Backfilling` until a walk finds it complete: writes keep
it up to date, but it is incomplete, so queries must not read it. It becomes
`Complete` once a full pass of a walk finds every row covered; queries may read it.
A definition that can't fill rows from the row alone (a *passive* one) relies on
writes and deletions to cover them: between passes it stays `Backfilling`
without a walk, and its job waits for the next pass. It is `Dropped` when its
keys have been deleted; its ID stays reserved forever, and its registry entry is
listed for the same retention as a finished job (below), then removed.

**Token.** For a write to know whether an index already contains a row's old
state, the source row keeps a small list, `touched_by`: the IDs of the indexes
still being built that already contain this row. (The list names the index's
*build job*, which for now has the same ID as the index.) Writes and walks are
the only ways a row gets a token, and the token is the only proof that an index
being built contains the row. A row carries a token until that index is Complete or
dropped; the next write, or the next fill by another build, then drops it. Each
source table stores its tokens in its own rows; for the example, that is the
`entry_status` header.

**Registry.** The per-store record of which indexes exist, with their
definition name, ID and status, and of the one-time migrations the store runs
or ran (`src/registry.rs`). An index being built, or a migration in progress,
points to its **walk**, recorded next to the registry (`src/walk.rs`): the walk
has its own ID and holds the traversal's progress, and several indexes built
together share one walk. Both records are local to the store, not replicated: two
replicas of one partition can be at different points, which is normal. The
registry, each walk and each migration job have a key of their own, under one
key kind (`src/registry/records.rs`), so a slice writes only the records it
changes.

**Definition families.** Definitions released together are grouped in a
*family*, switched on by the same configuration options. A family over the
virtual queues' entries registers only once the partition has fully migrated
to vqueues: the `vqueues` state-machine feature, applied by the processor at a
log position; a migration that skipped completed invocations is not enough.
Until then the entries don't hold every invocation, so no walk starts and no
index exists to read. The store registers such a family at the open after the
migration, or when the processor applies the migration: the version barrier
asks for it (`PartitionDb::request_vqueue_indexes`), which wakes the walk
driver, and the driver's next step, after the barrier's batch is committed,
registers the family and starts its walk.

**Migration job.** The general unit of maintenance work: building an index or
running a one-time migration. Each index and each migration in progress has a
job with the same ID, recorded next to the registry (`src/job.rs`): its
status, when it started and finished, and what its slices did, and when a
waiting job may start its next pass. The registry decides whether an index or a
migration is Complete, and the walk holds where its work resumes and
the evidence for completing it; a job record can be rebuilt from the registry.
Finished jobs are kept for `worker.storage.finished-migration-jobs-retention`,
24 hours by default, then hidden and removed by compaction. A dropped index's
registry entry is kept for the same time after the drop, then hidden and
removed by the next open, which rewrites the registry anyway; the registry's
counter keeps its ID reserved. Completed migrations are never removed.

## The rules

Breaking one corrupts data silently; the symptom appears much later as a wrong
count or a stale key. The rules state the contract that index maintenance on
writes, background slices and query admission follow; the records in this crate
are their foundation.

1. **A definition's meaning never changes under its name.** Different membership,
   key fields, value encoding or key derivation means a new versioned name. At
   open, a store retires indexes whose definition the binary doesn't know.
2. **Index IDs are never reused**, not even once a dropped index's entry has
   left the registry, so a stale token or a not-yet-deleted key can never be
   mistaken for a new build.
3. **One decision per index per row change.** The index contains the row's old
   state if the index is Complete or the row holds the index's token. Then remove
   old and add new; otherwise only add. Never apply a change twice; never skip an
   index that is being maintained.
4. **Read the stored row in the same transaction before changing it.** A row
   remembered from an earlier transaction can be stale: a later write may have
   changed its state and tokens, or a later slice may have filled it and added a
   token, so rule 3 would decide wrongly and add the row twice or skip it. For
   the `entry_status` example, `StoredEntryRef` carries the stored tokens
   together with the row's old state for this reason; it does not prove the row
   is current.
5. **A slice commits its index writes, the tokens it adds to the rows it
   filled, its cursor and, at the end, `Complete` together.** A crash loses them
   together, which is why the store needs no write-ahead log for this. The same
   holds for a write: the row change, its index effects and its token change are
   one commit. A fill keeps the row's tokens of indexes still Backfilling, as a
   write does, and drops only the others: a Complete or dropped index never
   reads a token again (rule 3), and its ID never returns (rule 2). Dropping the
   token of an index still Backfilling would make its walk fill the row twice.
6. **Only a full pass with no gap makes an index Complete.** A walk's indexes join
   it when it starts, at the beginning of its source, and every definition today
   can fill a row, so each row the walk passes holds the token or gets it before
   the cursor moves on. An index that joins a walk late, or a definition that
   can't fill, needs its own full pass before it is Complete.
7. **Queries read only Complete indexes, resolved in their own snapshot.** A read
   finds the Complete index of a definition in the registry as it was when the read
   was admitted, or fails with `IndexNotComplete`.
8. **Persisted formats are append-only.** Bilrost tags and enum numbers never
   change meaning. The registry, walks and jobs are stored under `rg` keys
   (`src/registry/records.rs`); their key layout and record kinds are
   append-only too. Rename in code freely; never renumber.
9. **The `registry` storage feature fences older binaries.** It is set at
   open whenever indexes are enabled, even before any family registers, or with
   the first index registration, and records a minimum Restate version, so an
   older binary, which doesn't know tokens and index keys, refuses to open the
   store because of that version floor rather than ignoring them. A fenced store
   always has a registry record. Migrations register only on a store that has
   it, and never set it.
10. **Every definition declares the Restate version that introduced it**
    (`introduced:` next to `definition:`). A node of an older version can't
    maintain or read the definition's indexes, so a query coordinator must
    choose an index only where every node serving its partitions runs at least
    that version. The V2 planner checks this, against the versions the worker
    nodes recorded, before it reads an index in place of its primary. The version is code,
    not stored data: it is never persisted.
11. **A migration's name is never reused.** A store registers each `name/N` once and
    keeps its entry forever, so a migration that changes in any way is a new
    version, `name/N+1`, which runs again on every store. From the release that
    adds it, foreground writes must already produce the migrated form: the walk
    never visits rows written behind its cursor or after its end. Each replica
    migrates at its own pace, so what a command does must never depend on
    whether a row is migrated yet.
12. **Indexes over the vqueue entries wait for the full vqueues migration.**
    Their families register only on a partition whose `vqueues` feature is
    applied, and a read of invocations through them also checks it in its own
    snapshot (`ReadSnapshot::fully_migrated_to_vqueues`): before the migration,
    an invocation has no entry, and an index would silently miss it.

## Don'ts

Don't read a Backfilling index, or a newer registry than your snapshot. Don't
reuse a row read in an earlier transaction as an old state. Don't renumber tags,
enums or storage keys. Don't reuse an ID, or change a definition or a
migration without renaming it. Don't add an option, feature or definition without a
`Since vX.Y.Z` note.
