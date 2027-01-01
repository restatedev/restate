# Emergency snapshot recovery

`restate-doctor recover` prepares a **fresh single-node cluster** from existing
partition snapshots. It does not require a cluster backup manifest or a running
source cluster, and it adds no server APIs. Start the ordinary `restate-server`
with the generated configuration once preparation has finished.

This is salvage, **not point-in-time recovery**. A successful recovery means the
server can open the recovered state and accept new writes; it does not mean
invocations or external systems are mutually consistent.

## What `--accept-data-loss` accepts

Snapshots are taken independently per partition and lag the partition logs.
Recovering from them can lose or alter:

- Invocations and state mutations acknowledged after each partition's snapshot.
- Idempotency records and workflow completions, so retried requests may
  re-execute.
- Journaled side effects, which can replay when in-flight invocations resume.
- Awakeable, promise, and signal completions acknowledged after the snapshot.
- Cross-partition calls or responses already truncated from a sender's outbox
  but absent from a receiver's older snapshot, leaving callers stuck.
- Overdue timers and delayed calls, which fire together once the server starts.
- Kafka records whose consumer offsets were already committed, which are not
  redelivered.
- Limiter rules when source metadata is lost (rules are reset to empty).
- All state in partitions recovered empty (`--allow-missing-partitions` or
  `--skip-partition`).

During preparation, `restate-doctor recover` raises each partition's outbox
sequence counter above all foreign-partition deduplication marks recorded in
other imported partitions (re-indexing any undelivered outbox entries), so **new**
cross-partition messages sent after recovery are not silently dropped as
duplicates.

## Before starting

- Keep the original nodes stopped or fenced off, especially when preserving the
  original cluster identity. Do not run the original and recovered cluster
  together. **Never start a node with an original data directory against the
  recovered cluster.** Preserving identity is not a server-enforced fence
  against old disks: original membership and log identifiers may still collide.
  Added nodes must use empty directories, even when replacing the original
  infrastructure.
- Use a new output directory and, for external metadata, a **new isolated
  destination**. The tool refuses existing directories and populated
  destinations.
- Use a tool/server build compatible with the snapshots. Preparation checks
  snapshot compatibility metadata during planning and runs storage compatibility
  and migration checks on every imported partition.
- Isolate deployment endpoints and external ingress/connectors until you are
  ready for recovered work to run.
- Use read-only credentials for the source snapshots and source metadata, and
  start the recovered server without write access to the source snapshot bucket.
  The recovery tool never creates snapshots, retention pins, or writes to either
  source.

## Recover without source metadata

First inspect the plan. If the selected snapshots cover the complete keyspace,
their partition IDs, ranges, and log IDs supply the topology:

```sh
restate-doctor recover s3://my-bucket/snapshots \
  --output /recovery/attempt-1 \
  --controlled-idempotent-sharding true \
  --evenly-spaced-service-buckets false \
  --dry-run
```

Both routing feature flags (`--controlled-idempotent-sharding` and
`--evenly-spaced-service-buckets`) must match the **original** cluster. They are
required without source nodes metadata: a mismatch routes idempotent requests to
different partitions and bypasses recovered deduplication. `--dry-run` verifies
that every selected snapshot's SST files exist with their declared sizes and
prints the recovery plan JSON (`target_cluster_fingerprint` is `null` when a new
fingerprint will be generated on execution).

To execute, replace `--dry-run` with `--accept-data-loss`. Preparation writes:

- `recovery.json`: selected immutable snapshot metadata, source/target
  identities, topology, empty partitions, actual imported log positions, any
  bumped outbox sequence numbers, and completion status (plus `error` on
  failure).
- `restate.toml`: startup configuration, written **only after successful
  preparation**.
- `data/recovery/`: partition stores and, by default, built-in metadata storage.

Review the report, then start:

```sh
restate-server --config-file /recovery/attempt-1/restate.toml
```

### Environment overrides

`restate-server` applies `RESTATE_*` environment variables on top of
`restate.toml`. `restate-doctor recover` inspects the current environment and
refuses to run if `RESTATE_WORKER__SNAPSHOTS__DESTINATION` overlaps the source
repository, and warns on other conflicting overrides. Still check the target
host's environment before starting `restate-server`:

| Environment variable | Risk if left set at server startup |
|---|---|
| `RESTATE_WORKER__SNAPSHOTS__DESTINATION` | With `--preserve-cluster-id` (or missing `latest.json`), the server can write snapshots into the source bucket and retention can delete recovery generations. |
| `RESTATE_BASE_DIR` | Can start the server against an old data directory instead of `<output>/data`. |
| `RESTATE_METADATA_CLIENT__*` | Can connect the recovered server to the original metadata store. |
| `RESTATE_NODE_NAME` | Changing the seed node's name conflicts with its pre-registered node ID (`force-node-id = 1`) and aborts startup. |
| `RESTATE_CLUSTER_NAME`, `RESTATE_ROLES`, `RESTATE_FORCE_NODE_ID` | Can break seed node registration or cluster identity checks. |

With Unix listeners, choose a short output path to fit the platform's socket
path limit.

The initial cluster has one worker/log node with replication factor one. Its
logs have no original history: they start immediately above each imported
partition's actual applied position, not at LSN 1. The generated configuration
also clears a custom log-server WAL directory, so a copied config cannot reuse
the source WAL mount.

Automatic snapshots are disabled so the recovered cluster cannot overwrite the
recovery source. Before expanding or moving partitions off the recovered node,
configure a **separate snapshot destination and snapshot every recovered
partition**. Fresh workers cannot reconstruct the salvaged prefix from
empty-history logs alone. Then use normal cluster operations to expand and
increase replication.

## Missing snapshots, multiple incarnations, and explicit selections

The default is the newest discovered immutable metadata record per partition,
ordered by its minimum applied log position, timestamp, and snapshot ID.
Discovery does not depend on `latest.json`. It is not an atomic read of the
bucket; source retention can still delete selected SSTs before they are
downloaded. Such a failure aborts preparation rather than silently changing the
selection.

- Misplaced `metadata.json` files outside `<partition>/<generation>/metadata.json`
  are skipped with a warning.
- Invalid or unreadable `metadata.json` files from generations provably older
  than the newest valid snapshot are skipped with a warning; unreadable metadata
  at or newer than the newest valid snapshot (or with no valid fallback) aborts
  discovery so corrupt latest snapshots are never silently replaced.
- If a bucket contains snapshots from more than one cluster incarnation, pass
  `--source-fingerprint <base62-or-u64>` to filter discovery to one cluster
  (when `--source-metadata-config` is supplied, its fingerprint is used
  automatically).

To recover missing partitions empty, supply the original topology. For a
standard equally sized layout this can be a partition count:

```sh
restate-doctor recover s3://my-bucket/snapshots \
  --output /recovery/attempt-2 \
  --num-partitions 64 --allow-missing-partitions \
  --controlled-idempotent-sharding true \
  --evenly-spaced-service-buckets false \
  --accept-data-loss
```

Every available snapshot must agree with that topology. An under-counted
partition count, overlapping ranges, gaps, conflicting log IDs, or mixed cluster
identities are rejected. For a custom topology use
`--partition-table original-table.json`, or read the table from surviving source
metadata.

An incomplete/corrupt newest snapshot is **not** silently replaced by another
generation. Choose an older snapshot explicitly, or discard the partition:

```sh
# Paths are relative to the snapshot repository URL.
--snapshot '3=3/lsn_00000000000001234567-<snapshot-id>/metadata.json'

# Requires known topology; this partition becomes empty even if snapshots exist.
--skip-partition 3
```

Repeat `--snapshot` for several partitions. `--skip-partition` accepts a
comma-separated list. A selected partition cannot also be skipped.

## Deployment registrations are optional

Without a schema option the recovered registry is empty. State is accessible
through the query API, and deployments can be re-registered for new work.
However, in-flight invocations can be pinned to old deployment IDs.
Re-registering the same URL does **not** guarantee those IDs are restored or
that old work resumes.

If source metadata is lost, a selected partition snapshot may still contain a
cached deployment registry:

```sh
--schema-from-partition 0
```

This chooses one cached schema as the authority; it does not merge divergent
registries or establish consistency with other partitions. Because partition
stores cache the lite schema representation, salvaging a schema from a snapshot
omits handler JSON input/output schemas until deployments are re-registered. The
tool normalizes every imported schema cache to that authority so future
registrations work.

If source metadata survives, provide its normal connection configuration:

```sh
--source-metadata-config original-metadata-connection.toml --restore-schema
```

The tool reads nodes configuration, topology, optional schema, and limiter
rules. It rebuilds membership, log chains, and leadership rather than copying
obsolete operational metadata. Limiter rules are recovered when source metadata
exists; otherwise they are reset, including partition-local cached copies.

## External metadata, object stores, and cluster identity

Use `--config-file target.toml` to select the destination backend and server
settings. Source and target configurations are separate. For example:

```toml
[metadata-client]
type = "object-store"
path = "s3://my-bucket/new-recovery-metadata-prefix"
```

The existing clients support object-store, DynamoDB, and etcd destinations.
DynamoDB must use a new table/key prefix; etcd must use a dedicated empty store
(the existing client does not expose a namespace prefix). Built-in metadata is
initialized locally; configured remote built-in metadata addresses are rejected.
This tool does **not** migrate or overwrite an existing metadata backend.

By default recovery generates a new fingerprint and a name ending in
`-recovered` (refusing `--cluster-name` equal to the source name). To take over
the original logical identity after infrastructure loss:

```sh
--preserve-cluster-id --original-cluster-stopped
```

This preserves both name and fingerprint, but still creates fresh membership/log
metadata. It does not require reusing the original metadata keyspace. If neither
snapshots nor surviving metadata record the fingerprint, preservation is
refused.

Standard AWS credentials are supported. For an S3-compatible endpoint or
explicit options, supply `--object-store-config options.json` using the existing
`ObjectStoreOptions` fields (`aws-region`, `aws-endpoint-url`, `aws-allow-http`,
etc.). The source options are not copied into the generated server
configuration. Server-side encryption with customer-provided keys (SSE-C) is not
supported directly by `ObjectStoreOptions`; copy the snapshot repository to a
local directory first (for example with `rclone` or `aws s3 cp`) and pass a
`file://` URL.

## Failure handling and validation

Failure leaves the new directory available for inspection and updates
`recovery.json` with `complete: false`, `error`, and any `applied_lsns` imported
so far; there is no startup configuration. There is intentionally no
retry-in-place or rollback of a partially provisioned external keyspace. Use
another fresh directory and fresh metadata destination for the next attempt. No
original data is deleted. Downloads have no overall wall-clock deadline; large
recoveries can take hours. Individual object-store requests still use the
client's retry policy.

The ordinary integration test exercises lost metadata, deliberately conservative
snapshot log positions, misaligned snapshots, cross-partition calls across
misaligned and empty partitions, new registrations/writes, restart, identity
preservation, an empty partition, dry-run, discovery error handling, environment
override guards, and source immutability:

```sh
# Enable the repository's EXISTING test-only file snapshot fixture on the server.
cargo build -p restate-server --features restate-node/test-util
cargo nextest run -p restate-doctor --test recover \
  -E 'test(recovery_without_metadata)'
```

The separate S3/external-metadata test uses a normal server build and a locally
spawned MinIO instance. Install `minio` (or set `MINIO_BIN`); it requires no
existing bucket or cloud credentials:

```sh
cargo build -p restate-server
cargo nextest run -p restate-doctor --test recover --run-ignored all \
  -E 'test(recovery_from_s3)'
```

For the three-node disaster simulation and all four metadata/identity
combinations, see [the local test design](tests/recovery-multinode-design.md).
It deletes the source fixture's entire storage after staggered snapshots,
verifies all recovered counter values, performs concurrent writes, and
crash-restarts each recovery:

```sh
cargo nextest run -p restate-doctor --test recover --run-ignored all \
  -E 'test(multinode_s3_disaster_recovery_matrix)'
```
