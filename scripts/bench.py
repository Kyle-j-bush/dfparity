"""Local smoke benchmark: uv run python scripts/bench.py [rows]

Builds a string-heavy table (20 columns, ~1 KB/row), plants 1 diff per 100k rows,
and times each comparison strategy. Laptop numbers; clusters scale out linearly.
"""
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import dfparity as dp

n = int(sys.argv[1]) if len(sys.argv) > 1 else 2_000_000
s = (SparkSession.builder.master("local[*]").config("spark.ui.enabled", "false")
     .config("spark.driver.memory", "6g").config("spark.sql.shuffle.partitions", "16").getOrCreate())
s.sparkContext.setLogLevel("ERROR")

pad = F.lit("lorem ipsum dolor sit amet " * 4)  # ~100 chars
base = s.range(n).select(
    "id",
    *[(F.col("id") * i % 997).alias(f"i{i}") for i in range(6)],
    *[(F.col("id") / (i + 1)).alias(f"d{i}") for i in range(4)],
    *[F.concat(pad, F.col("id").cast("string"), F.lit(str(i))).alias(f"s{i}") for i in range(10)],
)
a = base.cache(); a.count()
b = base.withColumn("s3", F.when(F.col("id") % 100_000 == 0, F.lit("changed")).otherwise(F.col("s3"))).cache(); b.count()
# same data, but numbers stored as text (a typical hive -> UC type drift)
b_text = b.select("id", *[F.col(c).cast("string").alias(c) if c[0] in "id" and c != "id" else F.col(c)
                          for c in b.columns if c != "id"]).cache(); b_text.count()

runs = [
    ("keyed, exact values", lambda: dp.compare(a, b, "id", hash_values=False, sample_size=5)),
    ("keyed, hash-first (default)", lambda: dp.compare(a, b, "id", sample_size=5)),
    ("keyed, as_strings (10 cols)", lambda: dp.compare(a, b_text, "id", as_strings=True, sample_size=5)),
    ("keyed, 1% sample_keys", lambda: dp.compare(a, b, "id", sample_keys=0.01, sample_size=5)),
    ("keyless (row hash)", lambda: dp.compare(a, b, sample_size=5)),
    ("fingerprint x2 + diff", lambda: dp.compare_fingerprints(dp.fingerprint(a, "id"), dp.fingerprint(b, "id"))),
]
print(f"{n:,} rows x {len(base.columns)} cols")
for label, fn in runs:
    t = time.time()
    r = fn()
    print(f"{label:<30} {time.time() - t:6.1f}s  {r.summary().splitlines()[0]}")
    getattr(r, "unpersist", lambda: None)()  # otherwise the next run can reuse this cache
