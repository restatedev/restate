# Partition leaders limit the commands they keep in flight

## Behavioral Change

### What Changed

A partition leader now keeps at most 500 commands in flight, i.e. written to the log but not yet
applied. Previously there was no limit. The limit is shared between the leader's flows, the
sources of the commands it writes:

| Flow                    | Commands                                                                                       | Default class |
|-------------------------|------------------------------------------------------------------------------------------------|---------------|
| `network-service`       | Requests sent to the partition, such as new invocations from ingress, Admin API operations and messages from other partitions | latency       |
| `invoker`               | Progress reported by running invocations, such as journal entries and results                 | regular       |
| `scheduler`             | Decisions of the invocation scheduler to start or yield queued invocations                    | regular       |
| `timer`                 | Timers that fire, such as sleeps                                                               | regular       |
| `shuffle`               | Truncations of the outbox, once its messages were delivered to other partitions                | regular       |
| `upsert-schema`         | Updates of the registered services and deployments                                             | regular       |
| `upsert-rule-book`      | Updates of the rules that limit invocations                                                    | regular       |
| `partition-maintenance` | Updates of the point up to which the partition's log can be trimmed                            | regular       |
| `cleaner`               | Purges of completed invocations and journals whose retention expired                           | background    |

Each flow belongs to a class, which sets how much of the limit it may use:

- **Latency** flows may use the whole limit, and `latency-share` of it (20%, i.e. 100 commands)
  is kept free for them, so they don't wait behind a backlog of other work.
- **Regular** flows, the ones in neither list, may use what the latency share leaves (400
  commands), together with the background flows.
- **Background** flows may use up to `background-share` of the limit (7%, i.e. 35 commands).
  Within that cap, they are automatically paced by how long they take to apply and how busy the
  partition is—keeping only a few milliseconds of work in flight at once, slowing down under
  foreground load to protect latency while still making steady progress, and speeding up when the
  partition has spare capacity.

The cleanup of completed invocations is now paced this way, and
`worker.cleanup-max-in-flight-purges` is deprecated and ignored. Nodes log a warning when they load
a configuration that sets it.

### Why This Matters

When the log slows down, a leader with no limit keeps writing commands faster than it can apply
them, and the requests that arrive meanwhile queue behind them. The limit bounds that backlog and
keeps room for requests sent to the partition. This lowers the tail latency of the latency flows,
such as the time it takes to send a new invocation to Restate, while the partition is busy with
other work, for example while cleanup purges a large backlog of completed invocations.

### Impact on Users

- Regular and latency flows are only held back while the limit is reached; otherwise their behavior
  is unchanged.
- Deployments with high log latency, such as clusters spanning regions, may see lower peak
  throughput per partition: with 100 ms between writing a command and applying it, the regular and
  background flows of a partition apply at most about 4,000 commands per second together. These
  deployments will want to raise the limit, as explained under "Throughput" in the next section.
- Cleanup keeps at most 35 purges in flight per partition (up from 32), and fewer when purges are
  slow to apply or the partition is busy. Cleaning up a large backlog of completed invocations may
  take longer than before, in exchange for lower latency on active traffic. Deployments that raised
  `worker.cleanup-max-in-flight-purges` fall back to a cap of 35 until they set `background-share`
  (see below).

### Migration Guidance

All options are under `[worker.self-proposer-congestion-control]`, and take effect when a
partition gets a new leader, e.g. after restarting its node.

**Cleanup.** If you set `worker.cleanup-max-in-flight-purges`, remove it and set `background-share`
to raise the upper bound on in-flight background commands instead. For example, up to 64 purges in
flight with the default limit of 500:

```toml
[worker.self-proposer-congestion-control]
background-share = 0.128
```

Watch `restate.partition.cleaner_purge_delay.seconds` to check that cleanup keeps up.

**Changing the priority of a flow.** Move it into `latency-flows` to prioritize it, or into
`background-flows` to defer it. Each list replaces its default, so keep `network-service` and
`cleaner` in them unless you mean to move them, and a flow can't be in both lists. Most of the
time, the flows worth tuning are `invoker` and `network-service`. For example, to prioritize the
progress of running invocations as well:

```toml
[worker.self-proposer-congestion-control]
latency-flows = ["network-service", "invoker"]
```

**Throughput.** If throughput per partition drops, raise the limit:

```toml
[worker.self-proposer-congestion-control]
limit = 2000
```

or disable the congestion control altogether, to remove the limit as before v1.8.2:

```toml
[worker.self-proposer-congestion-control]
mode = "disabled"
```

Watch `restate.partition.self_proposer.congestion_control_gated_micros.total`, per flow, to see
how long each flow waits for room under the limit.
