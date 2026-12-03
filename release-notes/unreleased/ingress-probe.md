# Probe partition latencies through the ingress

## New Feature

### What Changed

The ingress has a new endpoint, `POST /restate/probe`. It sends a synthetic probe to the leader of a
partition. The leader writes the probe to the partition's log and applies it. It then replies with the latency
of each step.

```shell
curl -X POST localhost:8080/restate/probe \
  -H 'content-type: application/json' \
  -d '{"partition": 0, "maxRetries": 3, "timeout": "5s"}'
```

| Field         | Required | Description                                                                      |
|---------------|----------|----------------------------------------------------------------------------------|
| `partition`   | yes      | The partition to probe.                                                          |
| `maxRetries`  | no       | How many times the ingress retries a failed probe, for example after a leader change. Default `3`. |
| `timeout`     | no       | The deadline for all attempts together, such as `"5s"`.                          |

The response names the leader that answered (`leader`, `leaderEpoch`), the log position of the probe
(`lsn`), and how many attempts it took (`attempts`). All latencies are in microseconds:

- `ingress.totalUs`: the whole probe, as the ingress measures it, retries included.
- `processor.rpcTransitUs`: from the ingress sending the probe to the leader receiving it. It is
  measured across two clocks, so it includes their skew, and reads 0 if the leader's clock is
  behind.
- `processor.rpcDequeueUs`: from the leader receiving the probe to its partition processor taking
  it off its queue. This includes waiting while the leader is short on memory for incoming requests.
- `processor.writeToReadUs`: from the partition processor proposing the probe to applying it:
  writing it to the log and reading it back.
- `processor.commitUs`: from the probe being applied to the reply. This is mostly committing the
  batch the probe was applied in to the partition store, together with any other work in it.
- `processor.totalUs`: from the leader receiving the probe to its reply.

Errors:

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

Each probe writes a small record to the partition's log. Anyone who can reach the ingress can send probes.
