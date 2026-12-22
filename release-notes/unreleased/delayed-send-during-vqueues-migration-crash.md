# Delayed sends no longer crash partitions while upgrading from v1.7

## Bug Fix

### What Changed

When a partition switched to vqueues during an upgrade from v1.7.x to v1.8.x, a delayed send
submitted at the moment a v1.8 node took over leadership of the partition could be started twice.
The second start crashed the node with `internal error: entered unreachable code: Invocation have
started`. Every replica of the partition crashed the same way, also after a restart.

The new leader now ignores work that was planned before it took over the partition, as it already
did when taking over a partition that needs no migration. Partitions that already crash this way
recover: once on vqueues, a partition ignores the leftover timer of such a delayed send, and the
invocation starts once.

### Impact on Users

- Affects upgrades from v1.7.x to v1.8.0, v1.8.1 and v1.8.2 while delayed sends are being
  submitted. Partitions that already run on vqueues, such as after an upgrade from v1.8.x, were
  not affected.
- Upgrade from v1.7.x directly to this release to avoid the crash.
- If a partition already crashes with this error, upgrade all nodes that run it to this release.
  It then starts again without manual steps.

### Migration Guidance

None.
