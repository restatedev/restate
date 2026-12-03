# Byte offsets of partitions (experimental)

## New Feature

Partitions can track how much data they have applied, in bytes, next to their applied LSN. Byte
offsets tell how much data lies between two positions of a partition, for example how far one
replica is behind another, which LSNs alone don't.

Like the applied LSN, byte offsets are positions: they count from `byte_offsets_base_lsn`, the log
position at which the partition turned them on.

- `log_byte_offset` is how far a partition has applied its log, in bytes as the log stores its
  records. Offsets with the same `byte_offsets_base_lsn` can be compared between replicas to
  estimate how far apart they are. Replicas at the same applied LSN normally have the same
  offset, but it can differ slightly, for example while they run different versions.
- `partition_store_byte_offset` is how much data a replica has written to its partition store,
  before compression. It's local to each replica, since replicas group their writes differently.
  A replica that restarts after a crash writes what it hadn't flushed again, in different
  batches, and a replica restored from a snapshot continues from the snapshot's, so at the same
  applied LSN its offset can differ from what it showed before.

The `partition_state` table shows them in the columns `byte_offsets_base_lsn`, `log_byte_offset`
and `partition_store_byte_offset`, which are NULL while a partition doesn't track byte offsets.
Partition snapshots record them, as of the snapshot's applied LSN, in the same fields of their
`metadata.json`, and the snapshot repository's `latest.json` records `byte_offsets_base_lsn` and
`log_byte_offset` for its latest snapshot and for each one it retains. A snapshot's `log_byte_offset` can be compared with a replica's when their
`byte_offsets_base_lsn` is the same, for example to estimate how much of the log lies between
the snapshot and the replica.

At leader election, a partition turns them on automatically when its existing or proposed minimum
Restate version is v1.8.2 or newer, for example because its elected leader has indexes enabled.
The minimum then applies to every replica of the partition, so turning byte offsets on costs no
further rollback. To turn them on everywhere, upgrade all nodes to v1.8.2 or newer, then enable:

```toml
experimental-enable-byte-offsets = true
```

A partition turns them on the next time a leader is elected on a node that has the option, for
example when its current leader's node restarts with it.

- Once a partition has turned byte offsets on, they stay on, even if the option is removed.
- Once enabled, you **cannot** roll back to a Restate-server version older than v1.8.2.
