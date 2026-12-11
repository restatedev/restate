# Partition latency canaries

## New Feature

### What Changed

Every partition leader now sends itself a synthetic canary every 15 seconds by default. It writes the
canary to the partition's log, applies it, and records how long each step took. The node exports the
results as Prometheus metrics, labeled by `partition_id`. You can graph and alert on them without running
an external monitor.

Each partition gets one canary per interval, from the node that leads it, so the metrics describe the
health of that node's partitions. When leadership moves, the new leader's node takes over.

The latencies are summaries, in microseconds:

| Metric                            | Measures                                                                                     |
|-----------------------------------|----------------------------------------------------------------------------------------------|
| `restate_canary_total_us`         | From the partition processor's node receiving the canary to its reply.                       |
| `restate_canary_rpc_dequeue_us`   | From the node receiving the canary to its partition processor taking it off its queue, including waiting for memory. |
| `restate_canary_write_to_read_us` | From the partition processor proposing the canary to applying it: writing it to the log and reading it back. |
| `restate_canary_commit_us`        | From the canary being applied to the reply, mostly committing its batch to the partition store. |

Use their `_sum` and `_count` series. For example, the mean latency of each partition, wherever it is
led:

```promql
sum by (partition_id) (rate(restate_canary_total_us_sum[5m]))
  / sum by (partition_id) (rate(restate_canary_total_us_count[5m]))
```

Group by your node label instead of `partition_id` to compare nodes. A partition without a leader sends
no canaries, so its rate drops to zero:

```promql
sum by (partition_id) (rate(restate_canary_total_us_count[2m])) == 0
```

The latencies measured by the partition processor are only accurate to about 1ms. They are meant for
spotting slow partitions, not for timing fast ones.

The counter `restate_canary_errors_total` counts failed canaries per partition, with an `error_kind` label:

- `not_leader`: the node lost leadership of the partition just before the canary was sent.
- `timeout`: no reply arrived within one interval.
- `disabled`: the partition doesn't accept canaries yet (see below).
- `internal`: any other failure.

A canary that fails isn't retried; the next one goes out at the next interval.

### Impact on Users

Each canary writes a small record to the partition's log: one record per partition every 15 seconds with
the default interval. To change the interval, or set it to `0` to stop the partitions this node leads
from sending canaries:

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
