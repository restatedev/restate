# Probe partition latencies through the ingress

## New Feature

### What Changed

The ingress has a new endpoint, `POST /restate/probe`. It sends a synthetic probe to the leader of a
partition. The leader writes the probe to the partition's log, applies it, and stores a payload in
its partition store. It then replies with the latency of each step.

```shell
curl -X POST localhost:8080/restate/probe \
  -H 'content-type: application/json' \
  -d '{"partition": 0, "payloadSize": 1024, "maxRetries": 3, "timeout": "5s"}'
```

| Field         | Required | Description                                                                      |
|---------------|----------|----------------------------------------------------------------------------------|
| `partition`   | yes      | The partition to probe.                                                          |
| `payloadSize` | no       | Bytes the leader writes to its partition store. Default `0`, at most 65536 (64 KiB). |
| `maxRetries`  | no       | How many times the ingress retries a failed probe, for example after a leader change. Default `3`. |
| `timeout`     | no       | The deadline for all attempts together, such as `"5s"`.                          |

The response names the leader that answered (`leader`, `leaderEpoch`), the log position of the probe
(`lsn`), and how many attempts it took (`attempts`). All latencies are in microseconds:

- `ingress.totalUs`: the whole probe, as the ingress measures it, retries included.
- `processor.rpcTransitUs`: from the ingress sending the probe to the leader receiving it. It is
  measured across two clocks, so it includes their skew.
- `processor.rpcDequeueUs`: from the leader receiving the probe to its partition processor taking
  it off its queue. This includes waiting while the leader is short on memory for incoming requests.
- `processor.proposeUs`: from the partition processor handling the probe to the probe being
  written to the log.
- `processor.writeToReadUs`: from the probe being written to the log to it being applied. This
  covers appending it to the log and reading it back. It has a resolution of about 1ms.
- `processor.commitUs`: from the probe being applied to the reply. This is mostly committing its
  payload to the partition store, together with any other work in the same batch.
- `processor.totalUs`: from the leader receiving the probe to its reply.

Errors:

- `400`: the payload is too large.
- `404`: the partition doesn't exist.
- `503`: the probe failed after all retries; the message gives the number of attempts. Also returned
  when the partition doesn't accept probes yet.
- `504`: the timeout passed.

### Impact on Users

A partition accepts probes once it no longer limits rollbacks to versions older than v1.8.2. That
is when it already requires v1.8.2, for example because it turned byte offsets on, or when it turns
on another feature that does. Until then, probes return `503`.

To accept probes earlier, upgrade all nodes to v1.8.2 or newer, then enable:

```toml
experimental-enable-probe = true
```

A partition turns it on the next time a leader is elected on a node that has the option, for
example when its current leader's node restarts with it.

- Once a partition has turned it on, it stays on, even if the option is removed.
- Once enabled, you **cannot** roll back to a Restate-server version older than v1.8.2.

Each probe writes to the partition's log and partition store. The payload replaces the previous
probe's, so probes don't grow the partition store. Anyone who can reach the ingress can send probes.
