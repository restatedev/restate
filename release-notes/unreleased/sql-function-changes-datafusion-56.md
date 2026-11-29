# Release Notes: Changes to a few SQL functions and operators

## Behavioral Change

### What Changed

Restate's SQL engine, Apache DataFusion, was upgraded to version 56. The SQL
functions and operators below now return different results, result types or
errors. This applies to every query you send through the admin API's `/query`
endpoint or `restate sql`, with both query engines:

- **`map_extract(map, key)` and `element_at(map, key)`** return an empty list
  when the key isn't in the map, instead of a list with one `NULL`. A `NULL` map
  returns `NULL`, and a `NULL` key returns an empty list. A key that is present
  with a `NULL` value still returns `[NULL]`, so you can now tell the two apart.

  ```sql
  SELECT map_extract(MAP {'a': 1}, 'missing');  -- before: [NULL], now: []
  ```

- **`date_bin(stride, source[, origin])`** fails when the stride is zero or
  negative. Before, a negative stride was accepted but didn't produce well-defined
  bins.

- **`log(base, value)`** computes in the wider of its arguments' float types.
  For example, `log(2, x)` where `x` is a `Float32` now returns a `Float64`.
  An integer or decimal `base` counts as `Float64`.

- **`floor(x)` and `ceil(x)` of a decimal** return a decimal without fractional
  digits, instead of the input's type. The values don't change.

  ```sql
  SELECT floor(CAST(12.34 AS DECIMAL(7, 2)));  -- 12, before: DECIMAL(7, 2), now: DECIMAL(6, 0)
  ```

- **Subtracting a timestamp without a time zone from one with a time zone**
  reads the one without a time zone in the other's time zone, as comparing them
  with `=` already did. Before, it was read as UTC.

  ```sql
  -- ts_tz is 2024-11-01T00:00:00-04:00, ts is 2024-11-01T00:00:00 (no time zone)
  SELECT ts_tz - ts;  -- before: 4 hours, now: 0
  ```

- **If you set a session time zone**, with `datafusion.execution.time_zone` in
  the `datafusion-options` of `[admin.query-engine]`, a timestamp without a time
  zone that is compared with one that has a time zone is read in the session's
  time zone. This applies to comparison operators, `IN`, `BETWEEN`,
  `CASE x WHEN`, `ANY` and `ALL`, and to subtraction. Restate's timestamp
  columns, such as `created_at`, have a time zone (UTC), while a literal such as
  `TIMESTAMP '2026-01-01 00:00:00'` doesn't:

  ```sql
  -- with datafusion.execution.time_zone = '+02:00'
  SELECT id FROM sys_invocation_status
  WHERE created_at >= TIMESTAMP '2026-01-01 00:00:00';
  -- now: invocations created from 2025-12-31T22:00:00Z, midnight at +02:00
  ```

  Before, such comparisons didn't consistently use the session's time zone. The
  option is unset by default, and without it nothing changes.

- **A `RANGE` window frame with an offset**, such as
  `RANGE BETWEEN 1 PRECEDING AND CURRENT ROW`, fails when the query is planned
  if the window's `ORDER BY` is a string, binary, boolean or list column. Before,
  such a query over strings, booleans or lists ran but computed its result over
  the wrong rows.

### Impact on Users

Queries and scripts that use these functions, operators or window frames may
see different results, result types or errors after the upgrade. DataFusion's
[upgrade guide](https://datafusion.apache.org/library-user-guide/upgrading/56.0.0.html)
lists every breaking change of version 56, most of which only affect programs
built on DataFusion; this note lists those that affect queries on Restate's
tables.

### Migration Guidance

- Where you compared the result of `map_extract` or `element_at` with `[NULL]`,
  or relied on it having exactly one element, treat an empty list as "key not
  present".
- Use a positive stride with `date_bin`, for example the absolute value of the
  one you used.
- Wrap `log(...)`, `floor(...)` or `ceil(...)` in a `CAST` if you need the
  previous result type.
- Give both timestamps a time zone before subtracting them if you relied on
  the old result.
- If you set a session time zone, write timestamps without a time zone in that
  time zone, or give them one, for example
  `arrow_cast('2026-01-01T00:00:00', 'Timestamp(ms, "+00:00")')` for midnight
  UTC.
- Order a `RANGE` frame with an offset by a numeric, date or timestamp column,
  or use a `ROWS` frame.
