# Release Notes: Changes to a few SQL functions

## Behavioral Change

### What Changed

Restate's SQL engine, Apache DataFusion, was upgraded to version 56. Four SQL
functions and operators now return different results. This applies to every
query you send through the admin API's `/query` endpoint or `restate sql`, with
both query engines:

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

- **Subtracting a timestamp without a time zone from one with a time zone**
  reads the one without a time zone in the other's time zone, as comparing them
  with `=` already did. Before, it was read as UTC.

  ```sql
  -- ts_tz is 2024-11-01T00:00:00-04:00, ts is 2024-11-01T00:00:00 (no time zone)
  SELECT ts_tz - ts;  -- before: 4 hours, now: 0
  ```

### Impact on Users

Queries and scripts that use these functions may see different results or
errors after the upgrade. Other queries are not affected.

### Migration Guidance

- Where you compared the result of `map_extract` or `element_at` with `[NULL]`,
  or relied on it having exactly one element, treat an empty list as "key not
  present".
- Use a positive stride with `date_bin`, for example the absolute value of the
  one you used.
- Wrap `log(...)` in a `CAST` if you need the previous result type.
- Give both timestamps a time zone before subtracting them if you relied on
  the old result.
