# CLI batch results for issue #6349

## Bug Fix

### What Changed

In `--json` output, batch invocation commands and `restate deployments remove` now report `"applied": false` when no item succeeded. Deployment removal reports `"result": "failed"` in that case.

### Impact on Users

A mixed batch still reports `"applied": true` and exits with code 1. Scripts that need every item to succeed should check the exit code. Use `results` to inspect individual failures, including any removal whose outcome is unknown.
