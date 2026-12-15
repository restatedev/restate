# Release Notes: Explicit recovery protocol (experimental)

## New Feature

### What Changed
Restate can run handlers on a second service protocol, the explicit recovery protocol. A handler
on it has no journal: every attempt runs it from its first line, and the handler finds out how far
an earlier attempt got by reading state. Besides the object's state, each invocation has its own
invocation state, and signals it receives by name.

State comes in four scopes: the object's and the invocation's, each split into user state and
system state. User state is what handler code reads and writes. System state is kept by the SDK
for itself, for example an embedded database. The admin API, the `state` table and `restate kv`
show and change only the object's user state. The new `sys_object_state` SQL table shows the
system state of objects, with the columns of the `state` table.

Deployments declare which handlers use it in endpoint manifest version 6, which needs HTTP/2 and
the `BIDI_STREAM` protocol mode.

A new option, `worker.invoker.explicit-recovery-shutdown-timeout` (5 seconds by default), bounds
how long Restate waits for an SDK to answer a shutdown of an attempt on this protocol.

### Impact on Users
- Nothing changes for handlers on the durable execution protocol.
- Handlers on this protocol are never suspended early to free concurrency for other invocations,
  whatever their `preemptable` setting.
- The protocol is experimental: its messages, and what it stores, may change in incompatible ways.
  Do not use it in production, and do not roll back to an older Restate version once invocations
  on it exist.
