# Release Notes: `restate invocations list` orders by when invocations entered their stage

## Behavioral Change

### What Changed
Against a Restate server at version 1.8.2 or later, `restate invocations list` orders invocations by
when they entered their current stage (`transitioned_at`), such as when they were suspended or
finished, instead of when their status was last modified (`modified_at`). This is still the
default `--order-by modified`, "last status change".

`restate services status <service>` lists the service's recent invocations by when they were
created (`created_at`), instead of by when their status was last modified.

When several invocations changed, or were created, at the same millisecond, which of them fill the
last places of a list can differ between runs. The list itself is still shown in a fixed order.

### Why This Matters
With indexes enabled (`experimental-enable-indexes`) and query engine V2 as the default
(`experimental-enable-query-engine-v2-default`), the server reads the page the CLI asks for from an
index instead of reading every invocation of every partition: the default
list, `--order-by created`, `--completion-result`, and the recent invocations of `restate services
status`. `--all` ordered by the default still reads every invocation.

### Impact on Users
- The order can differ slightly from before: a retrying invocation, for example, moves up each
  time it starts an attempt or backs off, not only when its status changes.
- The `modified` time the list shows is unchanged; it can differ from the time the list is ordered
  by.
- Against servers older than 1.8.2, the CLI orders by `modified_at` as before.
