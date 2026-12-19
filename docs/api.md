# API reference

Everything is a Python function you call from a notebook or a job. There is no
server and there are no HTTP endpoints.

```python
import dfparity as dp
```

| Function | Use it to | Returns |
|---|---|---|
| [`dp.compare(a, b, keys)`](#compare) | Compare two DataFrames value by value | `ParityResult` |
| [`dp.compare_tables(a, b, keys)`](#compare_tables) | Same, but pass table names, time-travel specs or SQL | `ParityResult` |
| [`dp.compare_queries(sql_a, sql_b, keys)`](#compare_queries) | Check two SQL queries against each other | `ParityResult` |
| [`dp.fingerprint(df, keys)`](#fingerprint) | Summarize a DataFrame into a small JSON checksum | `Fingerprint` |
| [`dp.fingerprint_table(spec, keys)`](#fingerprint) | Same, for a table name, time-travel spec or SQL | `Fingerprint` |
| [`dp.compare_fingerprints(fa, fb)`](#compare_fingerprints) | Compare two fingerprints (from anywhere) | `FingerprintDiff` |
| [`dp.check_migration(src, tgt)`](#check_migration) | Check every table in one schema against another | `MigrationReport` |
| [`dp.infer_keys(df)`](#infer_keys) | Find a unique key column set | `list[str]` or `None` |
| [`dp.read(spec)`](#read) | Resolve a name, time-travel spec or SQL to a DataFrame | `(DataFrame, label)` |
| [`dp.table_metadata(name)`](#table_metadata) | `DESCRIBE DETAIL` as a dict | `dict` |
| `dp.Tolerance(abs=, rel=)` | Per-column numeric tolerance | |

---

## compare

```python
dp.compare(df_a, df_b, keys=None, *, name_a="a", name_b="b", ...) -> ParityResult
```

Checks that every row in `df_a` has a matching row in `df_b` with the same values.

**Matching rows**

| Param | Default | Meaning |
|---|---|---|
| `keys` | `None` | Column or list of columns that identify a row. `"auto"` infers one. `None` compares rows as multisets (exact match, no per-column detail). |
| `column_map` | `None` | `{name_in_a: name_in_b}` for renamed columns. |
| `ignore_columns` | `()` | Columns to skip, such as load timestamps or audit columns. |
| `case_sensitive_names` | `False` | By default `ID` matches `id`. |

**When two values count as equal**

| Param | Default | Meaning |
|---|---|---|
| `abs_tol` / `rel_tol` | `0` | Numeric tolerance for all numeric columns. Equal if `abs(a-b) <= abs_tol + rel_tol * max(abs(a), abs(b))`. |
| `tolerances` | `None` | Per column: `{"amount": 0.01, "rate": dp.Tolerance(rel=1e-9)}`. |
| `timestamp_tol_seconds` | `0` | Timestamps within N seconds are equal. |
| `as_strings` | `False` | Compare values as canonical text, so `"42"`, `42`, `42.0` and `42.00` are equal. Only columns whose types differ are converted. See [how it works](how-it-works.md#string-mode). |
| `trim_strings` | `False` | Ignore leading and trailing whitespace. |
| `case_insensitive_values` | `False` | `"ABC" == "abc"`. |
| `empty_string_as_null` | `False` | `"" == NULL`. |
| `ignore_array_order` | `False` | `[1,2] == [2,1]`. |
| `round_floats` | `None` | Round float/double to N decimals before comparing. |
| `strict_schema` | `False` | Fail on type changes. By default they are warnings and values are compared after casting. |

**Speed**

| Param | Default | Meaning |
|---|---|---|
| `hash_values` | `True` | String, binary and nested columns travel through the join as 8-byte hashes. Real values are fetched only for rows that differ. `False` shuffles full values. |
| `sample_keys` | `None` | e.g. `0.01` checks the **same** 1% of keys on both sides. Good for a fast smoke test on huge tables. |
| `check_duplicates` | `True` | Count duplicate keys per side. Runs concurrently with the main job. |
| `sample_size` | `20` | Example rows collected into the report. `0` collects none. |
| `persist` | `True` | Cache the joined data while you inspect diffs. Released automatically on PASS. Ignored where caching isn't allowed (serverless). |

**Example**

```python
r = dp.compare(old, new, keys=["order_id"], name_a="hive", name_b="uc",
               tolerances={"amount": 0.005}, ignore_columns=["_loaded_at"])
```

### ParityResult

| Attribute / method | What you get |
|---|---|
| `passed`, `status` | `True`/`False`, `"PASS"`/`"FAIL"` |
| `issues` | List of reasons it failed |
| `warnings` | Non-failing notes: type changes, nullability, mapped columns, metadata differences |
| `rows_a`, `rows_b` | Row counts |
| `matched_rows` | Rows present on both sides |
| `only_in_a_count`, `only_in_b_count` | Rows on one side only |
| `mismatched_rows` | Rows matched by key with at least one differing column |
| `match_rate` | Fraction of rows that match exactly |
| `column_mismatches` | `{column: rows_that_differ}` |
| `column_examples` | `{column: {"key", "a", "b"}}`, one real example per differing column |
| `duplicate_keys_a` / `_b` | Number of keys that appear more than once |
| `schema` | `SchemaDiff`: `only_in_a`, `only_in_b`, `type_changes`, `nullability_changes`, `renamed`, `order_changed` |
| `hashed_columns` | Columns compared by hash (see `hash_values`) |
| `mismatches` | **DataFrame**, one row per differing cell: `key cols, column, a_value, b_value` |
| `side_by_side` | **DataFrame**, differing rows with `col__a` and `col__b` for every column |
| `only_in_a` / `only_in_b` | **DataFrame**, rows on one side only (keyless: plus `extra_copies`) |
| `summary()` | Plain-text report |
| `to_html()` / `display()` | HTML report. Writing `r` as the last line of a notebook cell renders it. |
| `to_dict()` / `to_json()` | Machine-readable result for CI |
| `assert_ok()` | Raises `AssertionError` with the summary if it failed |
| `save("cat.schema.table")` | Appends one row (with the full JSON) to a history table |
| `unpersist()` | Frees the cache. Automatic on PASS; on FAIL it's kept for fast drilling. Detail frames still work after. |
| `with dp.compare(...) as r:` | Same as calling `unpersist()` at the end of the block |

---

## compare_tables

```python
dp.compare_tables(a, b, keys=None, *, spark=None, check_metadata=True, **compare_kwargs) -> ParityResult
```

`a` and `b` can each be any of:

| Spec | Reads |
|---|---|
| `"main.sales.orders"` | The table |
| `"main.sales.orders@v12"` | Delta `VERSION AS OF 12` |
| `"main.sales.orders@2025-01-31"` / `"...@2025-01-31 12:00:00"` | Delta `TIMESTAMP AS OF` |
| `"SELECT ... "` / `"WITH ..."` | The query result |
| a DataFrame | Itself |

For two real tables it also compares `DESCRIBE DETAIL`: format, partition
columns, clustering columns and table properties. Differences go in
`result.warnings`. All `compare` options work here.

```python
dp.compare_tables("hive_metastore.sales.orders", "main.sales.orders", keys="order_id")
dp.compare_tables("main.gold.revenue@v118", "main.gold.revenue", keys=["day", "region"])
```

---

## compare_queries

```python
dp.compare_queries(sql_a, sql_b, keys=None, *, spark=None, **compare_kwargs) -> ParityResult
```

Runs two SQL queries (`SELECT ...` or `WITH ...`) and compares their results
exactly like `compare`. Use it to check a rewritten query against the original
before switching a view, dashboard or pipeline over to it.

| Argument | Meaning |
|---|---|
| `sql_a`, `sql_b` | The two queries. Both must return the same column names (aliases count; order doesn't matter). |
| `keys` | A column (or columns) present in **both** results, or `"auto"` to infer one from query A. Without keys the results are compared as row multisets: exact rows, but no per-column detail. |
| `**compare_kwargs` | Every `compare` option: tolerances, `as_strings`, `ignore_columns`, `sample_keys`, ... |

The returned `ParityResult` is the same object `compare` returns. Delta metadata
checks don't apply, since there's no table. Defaults `name_a` / `name_b` to the
queries so the report is readable.

```python
dp.compare_queries(
    "SELECT order_id, amount FROM sales.orders_old WHERE ds = '2025-01-01'",
    "SELECT order_id, total AS amount FROM sales.orders_v2 WHERE ds = '2025-01-01'",
    keys="order_id", tolerances={"amount": 0.01},
).display()
```

To compare a query against a table, or the table before and after a rewrite,
use `compare_tables(query, "cat.schema.table", keys=...)`.

---

## fingerprint

```python
dp.fingerprint(df, keys=None, *, name="df", n_buckets=256, ignore_columns=(), **normalization) -> Fingerprint
dp.fingerprint_table(spec, keys=None, *, spark=None, **same_kwargs) -> Fingerprint
```

Reads the data once and produces a few KB describing it: row count, per-column
null counts and checksums, a whole-row checksum, and (when `keys` are given)
`n_buckets` per-bucket checksums used to locate differences.

`**normalization` accepts the value options from `compare` (`as_strings`,
`trim_strings`, `round_floats`, ...). Tolerances can't apply to hashes, so
use `round_floats` for float noise.

| `Fingerprint` member | |
|---|---|
| `rows`, `row_checksum`, `columns`, `buckets` | The data |
| `save(path)` / `Fingerprint.load(path)` | JSON file on a Volume, DBFS or a local path |
| `to_json()` / `Fingerprint.from_json(s)` | String form |

## compare_fingerprints

```python
dp.compare_fingerprints(fa, fb) -> FingerprintDiff
```

| `FingerprintDiff` member | |
|---|---|
| `passed`, `status`, `issues`, `warnings` | Verdict |
| `columns_differ` | Columns whose content checksum differs |
| `only_in_a`, `only_in_b`, `type_changes`, `null_count_changes` | Schema-level differences |
| `buckets_differ`, `bucket_rows_differ` | Which key buckets differ, and how many rows that covers |
| `drill_down(df_a, df_b, **compare_kwargs)` | Runs `compare` on **only** the differing buckets and returns a `ParityResult` |
| `summary()`, `to_html()`, `display()`, `to_dict()`, `assert_ok()` | Output |

```python
# old cluster / workspace
dp.fingerprint_table("hive_metastore.s.t", keys=["id"]).save("/Volumes/main/qa/fp/t.json")
# new cluster / workspace
diff = dp.compare_fingerprints(dp.Fingerprint.load("/Volumes/main/qa/fp/t.json"),
                               dp.fingerprint_table("main.s.t", keys=["id"]))
```

---

## check_migration

```python
dp.check_migration(source, target, tables=None, *, exclude=(), keys=None, mode="fingerprint",
                   drill_down=True, name_map=None, check_metadata=True, max_workers=4,
                   spark=None, **compare_kwargs) -> MigrationReport
```

| Param | Meaning |
|---|---|
| `source`, `target` | Schemas, such as `"hive_metastore.sales"` and `"main.sales"` |
| `tables` | Only these tables. The default is every table in `source`. |
| `exclude` | Tables to skip |
| `keys` | One list for all tables, or `{table: [cols]}` |
| `mode` | `"fingerprint"` (fast; drills into failures when keys are known) or `"compare"` (full compare for every table) |
| `name_map` | `{source_table: target_table}` or a function, for renamed tables |
| `max_workers` | Tables checked in parallel |
| `**compare_kwargs` | Any `compare` option (tolerances, `as_strings`, ...) |

| `MigrationReport` member | |
|---|---|
| `passed`, `failed`, `counts()` | Verdict. Statuses are `PASS`, `FAIL`, `MISSING` (no target table) and `ERROR` (exception, message kept). |
| `checks` | List of `TableCheck(source, target, status, rows_a, rows_b, issues, warnings, error, result)` |
| `report["orders"]` | One table's `TableCheck`. `.result` is the full `ParityResult` or `FingerprintDiff`. |
| `extra_in_target` | Tables in the target that aren't in the source |
| `summary()`, `to_html()`, `display()`, `assert_ok()` | Output |
| `to_df()` / `save("cat.schema.table")` | One row per table, appended to a history table |

---

## infer_keys

```python
dp.infer_keys(df, max_columns=2, candidates=6) -> list[str] | None
```

One approximate pass ranks columns by distinctness (names like `id` and `*_key`
win ties), then exact `groupBy` checks confirm uniqueness. It tries single
columns first, then pairs. Floats and nested types are never chosen.

## read

```python
dp.read(spec, spark=None) -> (DataFrame, label)
```

Accepts the same spec forms as `compare_tables`.

## table_metadata

```python
dp.table_metadata("main.sales.orders") -> dict   # {} for non-Delta tables or views
```
