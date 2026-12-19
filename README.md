# dfparity

Prove two DataFrames, tables or whole schemas hold **the same data**, value by value.
Built for Databricks migrations: `hive_metastore` → Unity Catalog, old DBR → new DBR,
pipeline rewrites, and Delta version vs. now.

```python
import dfparity as dp

r = dp.compare(old_df, new_df, keys="order_id")
r                 # HTML report in a notebook
r.mismatches      # DataFrame: order_id | column | a_value | b_value
r.assert_ok()     # raise in a job / CI
```

Example text report (`print(r)`):

```
[FAIL] hive vs uc  (keyed, keys=['order_id'], 41.2s)
  rows: 1,204,331 vs 1,204,330 | matched 1,204,330 | only hive 1 | only uc 0 | value diffs 212
  ✗ 1 row(s) only in hive
  ✗ 212 matched row(s) with different values: amount (210), status (2)
  ! type changes (values compared after cast): amount decimal(10,2)→decimal(18,4)
    e.g. amount @ {"order_id":88123}: '19.99' vs '20.00'
```

## What you can call

| Function | Use it to |
|---|---|
| `dp.compare(a, b, keys)` | Compare two DataFrames value by value |
| `dp.compare_tables(a, b, keys)` | Same, with table names, `table@v12` time travel, or SQL |
| `dp.compare_queries(sql_a, sql_b, keys)` | Check a rewritten query against the original |
| `dp.check_migration("hive_metastore.s", "main.s")` | Check every table in a schema, in parallel |
| `dp.fingerprint(df, keys)` / `dp.fingerprint_table(name)` | Make a small, portable checksum of a table |
| `dp.compare_fingerprints(fa, fb)` | Compare checksums made on different clusters, runtimes or workspaces |
| `dp.infer_keys(df)` | Find a unique key |

Every option, return field and method is in **[docs/api.md](docs/api.md)**.

## How it decides "same"

- Columns are matched by name (case-insensitive, `column_map` for renames). Types are cast to a common type, so `int→bigint` or `decimal(10,2)→decimal(18,4)` don't fail the check. They show up as warnings.
- `NULL == NULL`, `NaN == NaN`, `-0.0 == 0.0`, and map entry order doesn't matter.
- Options: numeric and timestamp tolerances, trim, case-insensitive, empty-string-as-NULL, array order, float rounding.
- **`as_strings=True`** compares every value as canonical text, so `"42"`, `42`, `42.0` and `42.00` are equal.

## Why it's fast

- **One join, one aggregation** produces every number in the report. If the data matches, that's all that runs.
- **Hash-first shuffle:** strings and nested columns cross the network as 8-byte hashes. Real values are fetched only for rows that differ.
- **Keyless mode** shuffles a 16-byte row hash, never the rows.
- **`sample_keys=0.01`** checks the *same* 1% of keys on both sides, for a smoke test in minutes.
- **Fingerprints** read the data once with no join, and **drill-down** joins only the key buckets that differ.

Details, diagrams and cost per call: **[docs/how-it-works.md](docs/how-it-works.md)**.
Install and recipes: **[docs/databricks.md](docs/databricks.md)**.

## Install

```bash
pip install dfparity            # from PyPI (not published yet, see below)
```
```python
# Databricks notebook, before the public release or for a pinned build:
%pip install /Volumes/<cat>/<schema>/<vol>/dfparity-0.1.0-py3-none-any.whl
```

pyspark is intentionally not a dependency, because Databricks provides it.
Works on classic, UC shared and serverless compute (Spark Connect).

Apache-2.0 licensed. Security policy: [SECURITY.md](SECURITY.md).
Release notes: [CHANGELOG.md](CHANGELOG.md).

## Develop

```bash
uv sync
uv run pytest                        # local Spark
DFPARITY_CONNECT=1 uv run pytest     # same tests over Spark Connect
uv run python scripts/bench.py       # timing on a string-heavy table
```

```
src/dfparity/
  normalize.py    type alignment, value normalization, string mode, hashing
  compare.py      compare() and ParityResult
  fingerprint.py  fingerprint(), compare_fingerprints(), drill-down
  tables.py       table specs, time travel, Delta metadata
  migrate.py      check_migration()
  keys.py         infer_keys()
  report.py       HTML/text rendering
```
