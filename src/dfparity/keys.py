"""Primary-key inference for tables that don't declare one."""

from __future__ import annotations

from itertools import combinations
from typing import List, Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, DoubleType, FloatType, MapType, StructType

from .normalize import col


def _is_unique(df: DataFrame, cols: List[str]) -> bool:
    dupes = df.groupBy(*[col(c) for c in cols]).count().filter(F.col("count") > 1).limit(1)
    return dupes.count() == 0


def infer_keys(df: DataFrame, max_columns: int = 2, candidates: int = 6) -> Optional[List[str]]:
    """Find a small unique, non-null column set. One cheap approximate pass
    ranks candidates, then a few exact checks confirm. Returns None if nothing fits."""
    fields = [f for f in df.schema.fields
              if not isinstance(f.dataType, (FloatType, DoubleType, MapType, ArrayType, StructType))]
    if not fields:
        return None
    stats = df.agg(
        F.count(F.lit(1)).alias("_n"),
        *[F.approx_count_distinct(col(f.name)).alias(f"d{i}") for i, f in enumerate(fields)],
        *[F.count(F.when(col(f.name).isNull(), 1)).alias(f"z{i}") for i, f in enumerate(fields)],
    ).first()
    n = stats["_n"]
    if n == 0:
        return None

    def score(i_f):
        i, f = i_f
        name = f.name.lower()
        hint = name == "id" or name.endswith(("_id", "id", "_key", "key", "_pk"))
        return (-(stats[f"d{i}"] / n), not hint, len(name))

    ranked = [f.name for i, f in sorted(enumerate(fields), key=score) if stats[f"z{i}"] == 0][:candidates]
    for c in ranked:
        if stats[f"d{[f.name for f in fields].index(c)}"] >= 0.95 * n and _is_unique(df, [c]):
            return [c]
    for size in range(2, max_columns + 1):
        for combo in combinations(ranked, size):
            if _is_unique(df, list(combo)):
                return list(combo)
    return None
