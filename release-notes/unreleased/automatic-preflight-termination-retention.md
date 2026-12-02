# Automatic Retention for Terminated Pre-flight Invocations

## Behavioral Change

### What Changed

When a partition already requires Restate v1.7.8 or newer, or another feature raises its minimum to that version, its leader automatically enables completion and journal retention for invocations killed or cancelled before they start running. This includes partitions where indexes have been enabled. Setting `RESTATE_EXPERIMENTAL_ENABLE_PREFLIGHT_INVOCATION_TERMINATION_RETENTION` is no longer necessary in these cases.

### Impact on Users

- Terminated queued or scheduled invocations retain their results and journals according to their configured retention periods.
- Re-submitting an idempotent invocation during completion retention returns the retained `KILLED` or `CANCELED` result. A terminated Workflow retains its key during that period.
- Once enabled, this behavior remains enabled even if the experimental option is removed.

### Migration Guidance

If your application relies on immediately reusing an idempotency key or Workflow key after terminating an invocation that has not started, account for the configured completion-retention period before reusing it.
