# Connection pool metrics: fewer histograms, stall-friendly wait metrics

## Behavioral Change

### What Changed

Two histogram metrics of the connection pool to service deployments have been removed:

| Removed metric | Replacement |
| --- | --- |
| `restate_connection_pool_connection_utilization` | None; see Migration Guidance |
| `restate_connection_pool_acquire_stream_duration_seconds` | `restate_connection_pool_acquire_stream_waiters`, `restate_connection_pool_acquire_stream_waits_total` and `restate_connection_pool_acquire_stream_wait_millis_total` |

The new metrics are:

- `restate_connection_pool_acquire_stream_waiters` (gauge): requests currently blocked waiting
  for a free HTTP/2 stream to a deployment.
- `restate_connection_pool_acquire_stream_waits_total` (counter): requests that had to wait,
  counted when their wait ends.
- `restate_connection_pool_acquire_stream_wait_millis_total` (counter): accumulated time requests
  spent blocked, in milliseconds.

### Why This Matters

- The utilization metric was sampled on every request to a deployment, once for each open
  connection, which added overhead to every invocation. It was also skewed: it was only recorded
  when a request arrived, so it overrepresented busy moments.
- The acquire duration histogram was only recorded once a request got its stream, so it went
  quiet while requests were stuck waiting, which is exactly when it is needed. It also missed
  requests that gave up waiting, and did not track how many requests had to wait.
- The new gauge moves as soon as requests start waiting, and the counters include waits that end
  in an error or a cancellation.

### Impact on Users

- Dashboards and alerts that query either removed metric will stop receiving data.
- The bundled `restate-internals` Grafana dashboard no longer has the "Connection Utilisation"
  panel. Its "Blocked on free stream" panel now shows the current and the average number of
  blocked requests per node, and a new "Avg wait for a free stream" panel shows how long blocked
  requests wait on average.

### Migration Guidance

- To see whether requests are waiting on the connection pool, use
  `restate_connection_pool_acquire_stream_waiters`. A value that stays above zero means
  requests are queuing for streams to a deployment, or waiting for new connections to it to be
  established.
- `rate(restate_connection_pool_acquire_stream_waits_total[5m])` shows how often requests have to
  wait at all.
- To track pool load in place of the utilization metric, use the existing counters:
  - Active streams: `restate_connection_pool_stream_opened_total - restate_connection_pool_stream_closed_total`
  - Active connections: `restate_connection_pool_connection_opened_total - restate_connection_pool_connection_closed_total`

#### Calculating the average wait time

Divide the accumulated wait by the number of waits over the same window. This gives the average
wait, in milliseconds, of the requests that had to wait for a free stream:

```promql
rate(restate_connection_pool_acquire_stream_wait_millis_total[5m])
  / rate(restate_connection_pool_acquire_stream_waits_total[5m])
```

Add `sum by (node_name) (...)` around both sides to see it per node. Requests that got a stream
straight away are not counted, so this shows how long requests wait once they have to wait. Both
counters only move when a wait ends, so during a stall this average lags behind: watch
`restate_connection_pool_acquire_stream_waiters` to catch requests that are still waiting.
