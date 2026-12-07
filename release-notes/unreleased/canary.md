# Partition latency canaries

## New Feature

### What Changed

Every node now sends a synthetic canary to the leader of each partition, every 15 seconds by default.
The leader writes the canary to the partition's log, applies it, and replies with how long each step
took. The node exports the results as Prometheus metrics, labeled by `partition_id`. You can graph and
alert on them without running an external monitor.

Gauges hold the latencies of the last successful canary, in microseconds:

| Metric                          | Measures                                                                                     |
|---------------------------------|----------------------------------------------------------------------------------------------|
| `restate_canary_round_trip_us`  | The whole canary, as the sending node sees it: from sending it to receiving the reply.       |
| `restate_canary_total_us`       | From the leader receiving the canary to its reply.                                           |
| `restate_canary_rpc_dequeue_us` | From the leader receiving the canary to its partition processor taking it off its queue, including waiting for memory. |
| `restate_canary_write_to_read_us` | From the partition processor proposing the canary to applying it: writing it to the log and reading it back. |
| `restate_canary_commit_us`      | From the canary being applied to the reply, mostly committing its batch to the partition store. |

To get the time a canary spent getting to the leader and back, subtract `total` from `round_trip`:
`restate_canary_round_trip_us - restate_canary_total_us`. This covers the network in both directions
and the work of sending and receiving the canary on both nodes, so it is an upper bound on the network
time.

The leader's latencies, and so this difference, are only accurate to about 1ms. They are meant for spotting
slow partitions, not for timing fast ones.

The counter `restate_canary_errors_total` counts failed canaries per partition, with an `error_kind` label:

- `not_leader`: the canary didn't reach the partition's leader, for example during a leader change.
- `timeout`: no reply arrived within one interval.
- `disabled`: the partition doesn't accept canaries yet (see below).
- `internal`: any other failure.

A canary that fails isn't retried; the next one goes out at the next interval.

### Impact on Users

Each canary writes a small record to the partition's log. With the default interval, every node writes
one record per partition every 15 seconds. To change the interval, or set it to `0` to stop this node from
sending canaries:

```toml
canary-interval = "30s"
```

Changing it requires a restart.

A partition accepts canaries once it no longer limits rollbacks to versions older than v1.8.2. That
is when it already requires v1.8.2, for example because its leader has indexes enabled or you
turned byte offsets on, or when it turns on another feature that does. Until then, its canaries count as
`disabled` errors.

To accept canaries earlier, upgrade all nodes to v1.8.2 or newer, then enable:

```toml
experimental-enable-canary = true
```

A partition turns it on the next time a leader is elected on a node that has the option, for
example when its current leader's node restarts with it.

- Once a partition has turned it on, it stays on, even if the option is removed.
- Once enabled, you **cannot** roll back to a Restate-server version older than v1.8.2.
