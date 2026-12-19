"""Table-level helpers: name specs, Delta time travel, metadata diffs."""

from __future__ import annotations

import re
from typing import Any, Dict, Optional, Tuple, Union

from pyspark.sql import DataFrame

from .compare import ParityResult, _active_spark, compare
from .fingerprint import Fingerprint, fingerprint

TableLike = Union[str, DataFrame]

_VERSION = re.compile(r"^(?P<t>.+)@v(?P<v>\d+)$")
_TS = re.compile(r"^(?P<t>.+)@(?P<ts>\d{4}-\d{2}-\d{2}([ T][\d:.]+)?)$")

# DESCRIBE DETAIL fields worth flagging; sizes/ids/locations always differ after a copy
_META_FIELDS = ("format", "partitionColumns", "clusteringColumns")
_NOISY_PROPS = ("delta.lastCommitTimestamp", "delta.lastUpdateVersion")


def read(spec: TableLike, spark=None) -> Tuple[DataFrame, str]:
    """Resolve a DataFrame from:
    - a DataFrame
    - "cat.schema.table"
    - "cat.schema.table@v12"                 (Delta VERSION AS OF)
    - "cat.schema.table@2025-01-31 12:00:00"  (Delta TIMESTAMP AS OF)
    - "SELECT ..." / "WITH ..."               (any query)
    """
    if isinstance(spec, DataFrame):
        return spec, "df"
    spark = spark or _active_spark()
    s = spec.strip()
    if re.match(r"(?is)^\s*(select|with)\b", s):
        return spark.sql(s), s if len(s) < 60 else s[:57] + "..."
    m = _VERSION.match(s)
    if m:
        return spark.sql(f"SELECT * FROM {m['t']} VERSION AS OF {m['v']}"), s
    m = _TS.match(s)
    if m:
        return spark.sql(f"SELECT * FROM {m['t']} TIMESTAMP AS OF '{m['ts']}'"), s
    return spark.table(s), s


def _table_name(spec: TableLike) -> Optional[str]:
    if not isinstance(spec, str) or re.match(r"(?is)^\s*(select|with)\b", spec):
        return None
    return spec.split("@")[0].strip()


def table_metadata(name: str, spark=None) -> Dict[str, Any]:
    """DESCRIBE DETAIL as a dict; {} for non-Delta tables or views."""
    spark = spark or _active_spark()
    try:
        r = spark.sql(f"DESCRIBE DETAIL {name}").first()
        return r.asDict(recursive=True) if r else {}
    except Exception:
        return {}


def metadata_diff(a: Dict[str, Any], b: Dict[str, Any]) -> Dict[str, Tuple[Any, Any]]:
    if not a or not b:
        return {}
    out = {}
    for k in _META_FIELDS:
        if k in a and k in b and (a[k] or None) != (b[k] or None):
            out[k] = (a[k], b[k])
    pa, pb = a.get("properties") or {}, b.get("properties") or {}
    for k in sorted(set(pa) | set(pb)):
        if k not in _NOISY_PROPS and pa.get(k) != pb.get(k):
            out[f"property {k}"] = (pa.get(k), pb.get(k))
    return out


def compare_tables(a: TableLike, b: TableLike, keys=None, *, spark=None, check_metadata: bool = True,
                   **kwargs) -> ParityResult:
    """``compare`` for table names, time-travel specs or queries, plus a Delta metadata diff."""
    spark = spark or _active_spark()
    (da, la), (db, lb) = read(a, spark), read(b, spark)
    kwargs.setdefault("name_a", la)
    kwargs.setdefault("name_b", lb)
    res = compare(da, db, keys, **kwargs)
    na, nb = _table_name(a), _table_name(b)
    if check_metadata and na and nb:
        res.metadata_diff = metadata_diff(table_metadata(na, spark), table_metadata(nb, spark))
    return res


def compare_queries(sql_a: str, sql_b: str, keys=None, *, spark=None, **kwargs) -> ParityResult:
    """Compare the results of two SQL queries (SELECT / WITH ...).

    keys: column(s) present in BOTH query results, or "auto" to infer one from
    query A. Without keys the results are compared as multisets (exact rows).
    All compare() options apply. Delta metadata checks don't (there's no table).
    """
    spark = spark or _active_spark()
    kwargs.setdefault("name_a", _short(sql_a))
    kwargs.setdefault("name_b", _short(sql_b))
    return compare(spark.sql(sql_a), spark.sql(sql_b), keys, **kwargs)


def _short(sql: str) -> str:
    s = " ".join(sql.split())
    return s if len(s) <= 60 else s[:57] + "..."


def fingerprint_table(spec: TableLike, keys=None, *, spark=None, **kwargs) -> Fingerprint:
    df, label = read(spec, spark)
    kwargs.setdefault("name", label)
    return fingerprint(df, keys, **kwargs)
