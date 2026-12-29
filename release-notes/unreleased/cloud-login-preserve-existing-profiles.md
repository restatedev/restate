# Preserve existing CLI profiles on Cloud login

## Bug Fix

### What Changed

`restate cloud login` picks an unused name when importing a Cloud environment
whose generated profile names are already taken.

### Impact on Users

Existing profiles retain their settings. Later logins refresh the imported profile
under the same name. No configuration changes are required.
