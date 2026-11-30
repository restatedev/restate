# Release Notes: `lsn` column in `sys_journal_events`

## New Feature

### What Changed
`sys_journal_events` has a new `lsn` column: the log position of the record that wrote the event.
It is set for every event, including events written by earlier versions.

### Impact on Users
- `appended_at` has millisecond precision, so several events of one invocation often share it.
  To list an invocation's events in the order they happened, use `ORDER BY lsn`.
- Existing queries are unaffected.
