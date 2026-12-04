# Retrying an invocation with large journal entries no longer hangs

## Bug Fix

An attempt that replays a journal with several large entries could stop sending the journal to the
deployment and wait forever, without an error and without its inactivity or abort timeout firing.
It happened when an entry was larger than the memory left in the invocation's budget after earlier
large entries, even though the entry was within `worker.invoker.per-invocation-memory-limit`. The
invocation stayed `running` until its partition changed leader, and every new attempt stopped at the
same entry.

Such attempts now replay normally. Invocations stuck this way recover on the next attempt after
upgrading; no action is needed.
