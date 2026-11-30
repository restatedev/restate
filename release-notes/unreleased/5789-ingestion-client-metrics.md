# Release Notes for Issue #5789: Metrics for partition-to-partition message delivery

## New Feature

### What Changed
When an invocation calls or sends a message to a service on another partition, the source partition
hands the message to the target partition. Nodes now report histograms that show how this delivery
is running. These metrics carry the label `client="shuffler"`.

The same metrics also cover requests that reach partitions through a node's ingress, such as the
ingestion API, Kafka subscriptions and the admin API. Those carry the label `client="ingress"`.

- `restate_ingestion_client_permit_wait_duration_seconds`: how long messages waited for in-flight
  memory budget before they were accepted for delivery.
- `restate_ingestion_client_response_latency_seconds`: how long the target partition took to
  respond to a batch of messages. It's labeled with the target `partition_id` and the `outcome`:
  - `ack`: the target partition accepted the batch.
  - `not_leader`: the batch reached a node that doesn't lead the target partition, so it's retried
    against the new leader.
  - `internal`: the target partition hit an error.
  - `rpc_error`: the connection failed.
  - `unknown`: the target partition sent back a response this node didn't recognize.
- `restate_ingestion_client_batch_size_bytes` and `restate_ingestion_client_batch_records_count`:
  the size and number of messages of each batch sent to a partition.
- `restate_ingestion_client_memory_budget_bytes`: the in-flight memory budget.
- `restate_ingestion_client_memory_budget_in_use_bytes`: how much of the budget is held by messages
  that haven't been accepted yet, per target `partition_id`. Sum by `client` for the total.
- `restate_ingestion_client_last_caught_up_timestamp_seconds`: per target `partition_id`, the Unix
  time at which the partition had last accepted everything sent to it. `time() - value` is roughly
  how long the oldest message still waiting for that partition has been waiting.

### Why This Matters
A slow or stalled partition leader can use up a node's delivery budget. Messages between partitions
on that node then stop moving, and until now this only showed up indirectly. Budget in use
approaching the budget is an early warning that delivery is about to be held back. If permit wait times
stay well above zero for more than a few seconds, delivery is being held back.

A partition that stops responding produces no latency samples, so the histograms go quiet exactly
when it matters. The per-partition gauges still point at it: its budget in use keeps growing and its
last caught-up time keeps getting older. This also covers a node that can't reach the partition at
all. Alerting when a partition holds budget and hasn't caught up for more than a few seconds
identifies the stuck partition directly. A partition that is merely idle holds no budget, so it
doesn't trigger the alert. As with any alert on gauges, give it a `for:` duration of at least a few
scrape intervals so that it ignores short blips.

### Impact on Users
- New metrics only. Existing behavior is unchanged.
- The budget-in-use and last-caught-up gauges are reported once per target partition this node has sent
  messages to.
- For response latency, each node reports an `ack` series for every partition it sends messages to,
  plus a series for each other outcome only once that outcome has happened for the partition.

### Migration Guidance
No action is needed.

### Related Issues
- Issue #5789: Expose IngestionClient budget usage and permit wait time metrics
