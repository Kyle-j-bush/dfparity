# Using it on Databricks

## Install

pyspark is **not** a dependency, on purpose: Databricks ships its own, and a second copy breaks the cluster.

```bash
uv build                                   # -> dist/dfparity-0.1.0-py3-none-any.whl
databricks fs cp dist/dfparity-0.1.0-py3-none-any.whl dbfs:/Volumes/main/tools/wheels/
```

```python
%pip install /Volumes/main/tools/wheels/dfparity-0.1.0-py3-none-any.whl
import dfparity as dp
```

Or attach the wheel as a cluster or job library. Requires Python 3.9+ and Spark 3.4+.

## Compute types

| Compute | Works | Notes |
|---|---|---|
| Classic (single user / no isolation) | yes | Fastest when diffs exist: failure detail is cached. |
| UC shared access mode | yes | Spark Connect. The test suite runs against Spark Connect too. |
| Serverless | yes | No caching, so failure detail recomputes. Results are identical. |

The library uses only DataFrame APIs (no RDDs, `sparkContext` or `_jvm`), which is what keeps it Connect-compatible.

## Recipes

### hive_metastore → Unity Catalog, whole schema

```python
report = dp.check_migration(
    "hive_metastore.sales", "main.sales",
    keys={"orders": ["order_id"], "order_lines": ["order_id", "line_no"]},
    ignore_columns=["_ingested_at"],
    max_workers=8,
)
report                                   # HTML: failures first
report.save("main.qa.migration_checks")  # one row per table, appended
report.assert_ok()                       # fail the job if anything is off
```

Tables without keys still get a fingerprint check. They just can't drill down to a row.

### DBR upgrade (old runtime vs. new runtime)

Two runtimes can't share a session, so compare fingerprints instead.

```python
# job/cluster on the OLD runtime
dp.fingerprint_table("main.gold.revenue", keys=["day", "region"]).save("/Volumes/main/qa/fp/revenue_old.json")

# job/cluster on the NEW runtime, after the pipeline ran
old = dp.Fingerprint.load("/Volumes/main/qa/fp/revenue_old.json")
new = dp.fingerprint_table("main.gold.revenue_newdbr", keys=["day", "region"])
diff = dp.compare_fingerprints(old, new)
diff
```

To see rows, write the new runtime's output to a table, then
`diff.drill_down(spark.table(old_table), spark.table(new_table))` on one cluster.

### Pipeline rewrite: before vs. after

```python
dp.compare_tables("main.gold.revenue@v118", "main.gold.revenue", keys="auto").display()
```

### Rewritten query vs. original query

```python
dp.compare_queries(
    "SELECT order_id, amount FROM sales.orders_old WHERE ds = '2025-01-01'",
    "SELECT order_id, total AS amount FROM sales.orders_v2 WHERE ds = '2025-01-01'",
    keys="order_id", tolerances={"amount": 0.01},
).display()
```

Both queries must return the same column names; use `keys="auto"` if there's no
obvious key. Without keys, rows are compared as an exact multiset.

### Types changed during migration (string ↔ int, etc.)

```python
dp.compare_tables("hive_metastore.crm.accounts", "main.crm.accounts", keys="account_id", as_strings=True)
```

### Huge table: smoke test, then full run

```python
quick = dp.compare_tables(a, b, keys="id", sample_keys=0.01)   # same 1% of keys both sides
if quick.passed:
    dp.compare_tables(a, b, keys="id").assert_ok()
```

### As a job / CI gate

```python
r = dp.compare_tables(src, tgt, keys=["id"])
r.save("main.qa.parity_history")
dbutils.jobs.taskValues.set("parity", r.to_dict()["status"])
r.assert_ok()   # non-zero exit -> job fails -> alert fires
```

## Reading the report

- **Issues** cause a FAIL: missing or extra columns, row count differences, rows on one side only, value differences, duplicate keys.
- **Warnings** don't: type changes, nullability, renamed columns, Delta property and partitioning differences.
- **Columns with differences** shows how many rows differ per column and one real example (`key`, `a`, `b`). Start there.
- A difference of **exactly N hours** in timestamps almost always means a time zone setting (`timestamp` vs `timestamp_ntz`, or `spark.sql.session.timeZone`), not bad data.
