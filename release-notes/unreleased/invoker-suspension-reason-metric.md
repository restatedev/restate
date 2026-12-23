# New metric: why invocation attempts suspend

## New Feature

### What Changed

A new counter, `restate_invoker_task_suspensions_total`, counts invocation attempts that ended
suspended, labelled by `partition_id` and `reason`:

| `reason` | The attempt suspended because |
| --- | --- |
| `inactivity_timeout` | nothing was exchanged with the deployment for the inactivity timeout, after Restate had confirmed that everything the attempt wrote was stored. This is the normal case for a handler waiting for a call, a sleep or an awakeable. |
| `inactivity_timeout_unacked` | the inactivity timeout fired before Restate had confirmed that everything the attempt wrote was stored. |
| `request_response` | the deployment runs in request/response mode (for example AWS Lambda), where a handler suspends at the first result it has to wait for. |
| `eager_suspension` | Restate suspended a waiting invocation to free its concurrency slot for a queued invocation. |
| `pause` | Restate closed the request stream to pause the invocation. A pause that arrives after the inactivity timeout, or on a request/response deployment, keeps that reason instead, so this is not a count of all pauses. |
| `sdk` | the SDK suspended on its own. |

### Why This Matters

A rising share of suspended attempts can mean two very different things: many handlers waiting for
results, which is harmless, or attempts that keep suspending before their work is stored, which
under load turns into a loop of suspend, replay and suspend again with little progress. The
existing `restate_invoker_invocation_tasks_total{status="suspended"}` series cannot tell them
apart. A growing rate of `inactivity_timeout_unacked` points at the second case: storing the attempts'
work, or confirming it to the invoker, is not keeping up. `restate_invoker_input_queue_wait_seconds`
tells whether the confirmations wait in the invoker's own queue. Raising the inactivity timeout or
reducing the load helps.

### Impact on Users

- No existing metric changes. `restate_invoker_invocation_tasks_total` keeps its labels and values;
  the new counter sums up to its `status="suspended"` series.

### Migration Guidance

None. To see which share of suspensions comes from attempts that timed out before their work was
stored:

```promql
(sum(rate(restate_invoker_task_suspensions_total{reason="inactivity_timeout_unacked"}[5m])) or vector(0))
  / sum(rate(restate_invoker_task_suspensions_total[5m]))
```
