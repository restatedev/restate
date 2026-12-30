# New metric: why invocation attempts suspend

## New Feature

### What Changed

A new counter, `restate_invoker_task_suspensions_total`, counts invocation attempts that ended
suspended, labelled by `partition_id` and `reason`:

| `reason` | The attempt suspended because |
| --- | --- |
| `inactivity_timeout` | nothing was exchanged with the deployment for the inactivity timeout, after Restate had confirmed that everything the attempt wrote was stored. This is the normal case for a handler waiting for a call, a sleep or an awakeable. |
| `request_response` | the deployment runs in request/response mode (for example AWS Lambda), where a handler suspends at the first result it has to wait for. |
| `eager_suspension` | Restate suspended a waiting invocation to free its concurrency slot for a queued invocation. |
| `pause` | Restate closed the request stream to pause the invocation. A pause that arrives after the inactivity timeout, or on a request/response deployment, keeps that reason instead, so this is not a count of all pauses. |
| `sdk` | the SDK suspended on its own. |

### Why This Matters

The existing `restate_invoker_invocation_tasks_total{status="suspended"}` series counts suspended
attempts but doesn't say why they suspended. The new counter separates handlers that wait for a
result, which is harmless, from attempts that Restate suspended to free a concurrency slot or to
pause the invocation.

### Impact on Users

- No existing metric changes. `restate_invoker_invocation_tasks_total` keeps its labels and values;
  the new counter sums up to its `status="suspended"` series.

### Migration Guidance

None. To see how the suspensions split by reason:

```promql
sum by (reason) (rate(restate_invoker_task_suspensions_total[5m]))
```
