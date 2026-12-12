# Release Testing Guide

Use this checklist to prepare testing for a major/minor release. Tailor the tasks to the release's changes and reuse existing automation.

## Getting Started

- Prepare tasks before the release freeze; run final validation on the frozen candidate. Well-isolated features can be tested earlier.
- Test the prepared release commit or candidate image, following the [release process](release.md).
- Check the release notes for supported upgrade/rollback versions, required configuration, and one-way feature changes.

## Automated Suites

| Suite | What to check |
| --- | --- |
| [CI](../../.github/workflows/ci.yml) | Build, unit/integration tests, SDK integration tests, and E2E tests pass for the candidate. Review relevant non-blocking failures and exclusions too. |
| [Jepsen](https://github.com/restatedev/jepsen/actions) | Consistency and fault-tolerance tests pass. Scheduled runs are paused; dispatch the [workflow](https://github.com/restatedev/jepsen/blob/main/.github/workflows/jepsen.yml) manually from `main`. It has no inputs and tests `ghcr.io/restatedev/restate:main`, so run it while `main` is close to the candidate and note the difference in the testing issue. |
| [E2E verification runner](https://github.com/restatedev/e2e-verification-runner/actions) | Correctness and upgrade/downgrade tests pass with the intended candidate, baseline versions, and configuration. |
| Long-running load tests | The long-running environment runs on Restate Cloud's runtime-testing BYOC offering, in Restate's shared internal Cloud account; the umbrella issue has its account and environment ids. It follows `main` by default: pin it to the candidate, check for degradation over time, and compare performance and resource use with the previous release. |

For compatibility tests, use the latest supported patch of the previous minor release and any additional versions needed to exercise compatibility boundaries. Check both `RESTATE_RELEASED_CONTAINER_IMAGE` in the [runner script](https://github.com/restatedev/e2e-verification-runner/blob/main/scripts/run-verification.sh) and overrides in the [workflow matrices](https://github.com/restatedev/e2e-verification-runner/tree/main/.github/workflows).

## Testing Checklist

Use automated results where they cover the scenario; test the remaining gaps. Extend [E2E tests](https://github.com/restatedev/e2e) or [local cluster tests](../../server/tests) where practical, and track release-specific automation work in the testing issue.

### Upgrade, Mixed Versions, and Rollback

- Upgrade single-node and cluster deployments from supported versions with persisted data and in-flight invocations.
- Roll cluster nodes one at a time under load; check progress and correct results during mixed-version operation and after upgrade.
- Where supported, roll back under load and re-upgrade. Verify persisted state and invocation results, using the required rollback configuration and respecting one-way feature changes.

### SDK and Deployment Compatibility

- Check older supported SDKs and existing service deployments against the candidate, including protocol negotiation and resuming in-flight work.
- Check documented errors and migration guidance for compatibility that the release removes.

### Cluster Operations

- Exercise single-node expansion, adding/removing nodes, and failover/recovery under load. Check progress and correct results after each operation.
- Exercise snapshot and restore, verifying restored state and resumed work.

### Features and Documentation

- Test new or changed features, promoted experimental features, configuration, UI, and CLI/restatectl workflows.
- Follow the documentation while testing; fix missing or confusing steps. Check upgrade guidance, configuration changes, and breaking-change notices.
- Collect documentation gaps in a separate release documentation umbrella issue and stage fixes on the docs `release/X.Y` branch, following the [documentation staging process](release.md#staging-release-documentation).

### Public APIs

- Validate newly introduced or promoted non-experimental public APIs, including new request/response fields. Exercise successful requests and representative invalid inputs; check response bodies, status codes, and compatibility.

### Cloud and Kubernetes

- In Restate Cloud, test the candidate with the UI, load, and introspection queries, and [restore a Cloud control plane snapshot](https://github.com/restatedev/restate-cloud/blob/main/scripts/restate-upgrade-test/README.md).
- With the [Kubernetes operator](https://github.com/restatedev/restate-operator), check deployment, upgrade, scaling, and recovery.
- Check probes, dashboards, alerts, operational queries, and Restate Cloud's tooling and automation against the candidate's breaking changes and changed defaults. Prepare the changes they need before the release.
- Work out the configuration Restate Cloud runs the release with: changes per cluster profile, which experimental features to enable, and how existing environments move to it. Decide on features that prevent a rollback at the end of testing.
- List the new features Restate Cloud should use once the release is rolled out, such as new operational commands, metrics and alerts. This is follow-up work for the Cloud team, not a test.

The [Restate Cloud runbook for adopting a Restate release](https://github.com/restatedev/restate-cloud/blob/main/docs/runbooks/adopting-a-restate-release.md) describes these three tasks.

### Time-boxed Claude/Codex Exploration

- Give Claude/Codex a time budget to deploy a disposable cluster, run workloads with checkable results, and try to break Restate through cluster operations and injected failures.
- Check correctness and recovery; judge availability against the deployment's configured fault tolerance.

## Tracking the Release Tests

1. Create an umbrella issue titled **Testing Restate X.Y** in `restatedev/internal` and add it to the release project. Keep internal details out of the tasks in public repositories, and link the tasks in this repository to the release milestone.
2. Use the suites and checklist above to create tasks, adding release-specific feature and automation tasks. Assign an owner to each; group related checks where useful.
3. Report the scenario, environment/version, and outcome in a short comment. An automated run link is enough if it contains that information. Link bugs and include reproduction details for failures.
4. Before release, check that applicable tests passed and release-blocking findings are resolved. Note any skipped checks or deferred automation in the issue.

### Umbrella Issue Template

```markdown
Testing Restate vX.Y, following https://github.com/restatedev/restate/blob/main/docs/dev/release-testing.md.

### Tasks

<!-- Link owned tasks for the applicable suites, checklist items, and release-specific work. -->
- [ ] <task link> — <owner>
```
