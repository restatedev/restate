# Automatic Retention for Terminated Pre-flight Invocations

## Behavioral Change

### What Changed

When a partition already requires Restate v1.7.8 or newer, or another feature raises its minimum to that version, its leader automatically enables completion and journal retention for invocations killed or cancelled before they start running. This includes partitions where indexes have been enabled. Setting `RESTATE_EXPERIMENTAL_ENABLE_PREFLIGHT_INVOCATION_TERMINATION_RETENTION` is no longer necessary in these cases.

Automatic enablement happens during leader election and depends on the elected replica's storage history:

- **New partitions initialized on v1.8.0 or newer** already qualify because their empty stores adopt scoped state and promise storage by default. An existing partition also qualifies when a replica rebuilt from an empty store on v1.8.0 or newer becomes its leader.
- **Existing partitions** qualify when their elected replica has enabled indexes or scoped state or promise storage, or when the partition enables another feature with a compatible minimum, such as byte offsets.
- **Upgrading the binaries alone does not guarantee enablement for existing partitions.** Partitions keeping their older storage layout and minimum can retain the previous behavior until one of these changes occurs or the retention option is explicitly enabled.

### Impact on Users

- Terminated queued or scheduled invocations retain their results and journals according to their configured retention periods.
- Re-submitting an idempotent invocation during completion retention returns the retained `KILLED` or `CANCELED` result. A terminated Workflow retains its key during that period.
- Until every partition enables retention, terminating an invocation can release its idempotency or Workflow key immediately on one partition and retain it on another.
- Once enabled, this behavior remains enabled even if the experimental option is removed.

### Migration Guidance

For a uniform rollout, ensure every worker runs v1.7.8 or newer, set
`RESTATE_EXPERIMENTAL_ENABLE_PREFLIGHT_INVOCATION_TERMINATION_RETENTION=true` on every worker,
and restart the workers so each partition elects a leader with the option enabled.

If your application relies on immediately reusing an idempotency key or Workflow key after terminating an invocation that has not started, account for the configured completion-retention period before reusing it.
