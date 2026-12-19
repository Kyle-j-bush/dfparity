# Databricks notebook source
# MAGIC %md
# MAGIC # dfparity demo
# MAGIC Prove a migration didn't change your data: DataFrames, tables, time travel, whole schemas.
# MAGIC
# MAGIC Install the wheel first (built with `uv build`), e.g. upload to a Volume:
# MAGIC `%pip install /Volumes/<catalog>/<schema>/<volume>/dfparity-0.1.0-py3-none-any.whl`

# COMMAND ----------

# %pip install /Volumes/main/tools/wheels/dfparity-0.1.0-py3-none-any.whl
import dfparity as dp

# COMMAND ----------

# MAGIC %md ## 1. Two DataFrames

# COMMAND ----------

old = spark.createDataFrame([(1, "a", 1.0), (2, "b", 2.0), (3, "c", 3.0)], "id int, v string, x double")
new = spark.createDataFrame([(1, "a", 1.0), (2, "B", 2.0000001), (4, "d", 4.0)], "id bigint, v string, x double")

r = dp.compare(old, new, keys="id", name_a="old", name_b="new", abs_tol=1e-6)
r  # renders as HTML

# COMMAND ----------

display(r.mismatches)      # one row per (key, column) that differs
display(r.side_by_side)    # differing rows, a/b value per column
display(r.only_in_a)

# COMMAND ----------

# MAGIC %md ## 1b. Types changed? Compare as text. Huge table? Sample the same keys on both sides.

# COMMAND ----------

typed = spark.createDataFrame([(1, "42", 3.10)], "id int, code string, price double")
texty = spark.createDataFrame([("1", 42, "3.1")], "id string, code int, price string")
dp.compare(typed, texty, keys="id", as_strings=True)

# dp.compare(big_old, big_new, keys="id", sample_keys=0.01)   # same 1% of keys on both sides

# COMMAND ----------

# MAGIC %md ## 2. Tables: hive_metastore -> Unity Catalog, or a Delta version vs now

# COMMAND ----------

# dp.compare_tables("hive_metastore.sales.orders", "main.sales.orders", keys=["order_id"])
# dp.compare_tables("main.sales.orders@v41", "main.sales.orders", keys="auto")   # before/after a pipeline change
# dp.compare_tables("main.sales.orders", "SELECT * FROM main.sales.orders_rewrite", keys=["order_id"])

# COMMAND ----------

# MAGIC %md ## 3. Whole schema migration

# COMMAND ----------

# report = dp.check_migration(
#     "hive_metastore.sales", "main.sales",
#     keys={"orders": ["order_id"], "customers": ["customer_id"]},
#     tolerances={"amount": 0.005},
#     max_workers=8,
# )
# report                                    # HTML table, failures first
# report.save("main.qa.migration_checks")  # history table

# COMMAND ----------

# MAGIC %md ## 4. Across runtimes / workspaces (no data movement)
# MAGIC Run on the old cluster/workspace:

# COMMAND ----------

# dp.fingerprint_table("hive_metastore.sales.orders", keys=["order_id"]).save("/Volumes/main/qa/fp/orders_old.json")

# COMMAND ----------

# MAGIC %md Then on the new one:

# COMMAND ----------

# old_fp = dp.Fingerprint.load("/Volumes/main/qa/fp/orders_old.json")
# new_fp = dp.fingerprint_table("main.sales.orders", keys=["order_id"])
# diff = dp.compare_fingerprints(old_fp, new_fp)
# diff
