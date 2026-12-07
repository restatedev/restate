# Release Notes for Issue #5789: Metrics for partition-to-partition message delivery

## New Feature

### What Changed
When an invocation calls or sends a message to a service on another partition, the source partition
hands the message to the target partition. Nodes now report metrics that show how this delivery is
running and whether it is stuck. These metrics carry the label `client="shuffler"`.

The same metrics also cover requests that reach partitions through a node's ingress, such as the
ingestion API, Kafka subscriptions and the admin API. Those carry the label `client="ingress"`.

Per client:
- `restate_ingestion_client_memory_budget_bytes`: the in-flight memory budget.
- `restate_ingestion_client_permit_waiters`: messages currently waiting for in-flight memory budget
  before they can be accepted for delivery.
- `restate_ingestion_client_permit_wait_millis_total`: total time messages have spent waiting for
  in-flight memory budget, in milliseconds.

Per client and target `partition_id`:
- `restate_ingestion_client_memory_budget_in_use_bytes`: how much of the budget is held by messages
  the partition hasn't accepted yet. Sum by `client` for the total.
- `restate_ingestion_client_acked_records_total`: messages the partition has accepted.
- `restate_ingestion_client_rpcs_total` and `restate_ingestion_client_rpc_millis_total`: number and
  total duration, in milliseconds, of the requests sent to the partition. Divide the rate of the
  second by the rate of the first for the average response time. Both are labeled with `outcome`:
  `ack` if the partition accepted the messages, `error` otherwise (for example while leadership
  moves or the connection fails); failed requests are retried.

### Why This Matters
A slow or stalled partition leader can use up a node's delivery budget. Messages between partitions
on that node then stop moving, and until now this only showed up indirectly. Suggested alerts, each
with a `for:` duration of about a minute so that they ignore short blips:

- **Delivery stalled**: `permit_waiters > 0` while the rate of `acked_records_total`, summed per
  `client`, is about zero.
- **Delivery saturated** (warning): budget in use summed per `client` is above 90% of the budget, or
  the rate of `permit_wait_millis_total` stays above zero.
- **Partition stuck**: a partition has budget in use but its `acked_records_total` hasn't increased.
  A partition that is merely idle holds no budget, so it doesn't trigger the alert.

### Impact on Users
- New metrics only. Existing behavior is unchanged.
- The per-partition metrics are reported once for each target partition this node has sent messages
  to, with two `outcome` values for the request metrics.

### Migration Guidance
No action is needed.

### Related Issues
- Issue #5789: Expose IngestionClient budget usage and permit wait time metrics
