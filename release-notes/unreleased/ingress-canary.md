# Measure partition latencies with canaries through the ingress

## New Feature

### What Changed

The ingress has a new endpoint, `POST /restate/canary`. It sends a synthetic canary to the leader of a
partition. The leader writes the canary to the partition's log and applies it. It then replies with the latency
of each step.

```shell
curl -X POST localhost:8080/restate/canary \
  -H 'content-type: application/json' \
  -d '{"partition": 0, "maxRetries": 3, "timeout": "5s"}'
```

| Field         | Required | Description                                                                      |
|---------------|----------|----------------------------------------------------------------------------------|
| `partition`   | yes      | The partition to send the canary to.                                             |
| `maxRetries`  | no       | How many times the ingress retries a failed canary, for example after a leader change. Default `3`. |
| `timeout`     | no       | The deadline for all attempts together, such as `"5s"`.                          |

The response names the leader that answered (`leader`, `leaderEpoch`), the log position of the canary
(`lsn`), and how many attempts it took (`attempts`). All latencies are in microseconds:

- `ingress.totalUs`: the whole canary, as the ingress measures it, retries included.
- `ingress.transportUs`: the time the last attempt spent getting to the leader and back. This is the
  attempt's duration as the ingress measures it, minus `processor.totalUs`. It covers the network in
  both directions and the work of sending and receiving the canary on both nodes, so it is an upper
  bound on the network time. Neither duration crosses clocks, so it isn't affected by clock skew
  between the nodes. `transportUs` plus `processor.totalUs` can come short of
  `ingress.totalUs`: the difference is the ingress's own work before and after sending the canary,
  such as parsing the request, plus any earlier failed attempts.
- `processor.rpcDequeueUs`: from the leader receiving the canary to its partition processor taking
  it off its queue. This includes waiting while the leader is short on memory for incoming requests.
- `processor.writeToReadUs`: from the partition processor proposing the canary to applying it:
  writing it to the log and reading it back.
- `processor.commitUs`: from the canary being applied to the reply. This is mostly committing the
  batch the canary was applied in to the partition store, together with any other work in it.
- `processor.totalUs`: from the leader receiving the canary to its reply.

The latencies are in microseconds, but the processor latencies, and so `ingress.transportUs`, are
only accurate to about 1ms. They are meant for spotting slow partitions, not for timing fast ones.

Errors:

- `404`: the partition doesn't exist.
- `503`: the canary failed after all retries; the message gives the number of attempts. Also returned
  when the partition doesn't accept canaries yet.
- `504`: the timeout passed.

### Impact on Users

A partition accepts canaries once it no longer limits rollbacks to versions older than v1.8.2. That
is when it already requires v1.8.2, for example because its leader has indexes enabled or you
turned byte offsets on, or when it turns on another feature that does. Until then, canaries return
`503`.

To accept canaries earlier, upgrade all nodes to v1.8.2 or newer, then enable:

```toml
experimental-enable-canary = true
```

A partition turns it on the next time a leader is elected on a node that has the option, for
example when its current leader's node restarts with it.

- Once a partition has turned it on, it stays on, even if the option is removed.
- Once enabled, you **cannot** roll back to a Restate-server version older than v1.8.2.

Each canary writes a small record to the partition's log. Anyone who can reach the ingress can send canaries.
