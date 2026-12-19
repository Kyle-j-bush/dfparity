"""Order-independent table fingerprints.

A fingerprint is a few KB of JSON describing a DataFrame: row count, per-column
null counts and checksums, a whole-row checksum, and (when keys are given)
per-bucket checksums. Compute one in any workspace / runtime / metastore, save it,
compare it anywhere else. No data movement, one scan per side.

When fingerprints disagree, bucket checksums pinpoint *where*, and
``FingerprintDiff.drill_down`` runs a full compare on just those buckets.
"""

from __future__ import annotations

import json
import time
from dataclasses import asdict, dataclass, field, fields
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Sequence

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from . import report as R
from .normalize import Options, bucket_expr, col, column_hash

_DEC = DecimalType(20, 0)  # xxhash64 fits; sums can't overflow under ANSI


@dataclass
class Fingerprint:
    name: str
    rows: int
    row_checksum: int
    columns: Dict[str, Dict[str, Any]]  # lower(name) -> {name, type, nulls, checksum}
    keys: List[str] = field(default_factory=list)
    n_buckets: int = 1
    buckets: Dict[int, List[int]] = field(default_factory=dict)  # id -> [rows, checksum]
    options: dict = field(default_factory=dict)
    created_at: str = ""
    spark_version: str = ""
    elapsed_s: float = 0.0

    def to_dict(self) -> dict:
        d = asdict(self)
        d["row_checksum"] = str(self.row_checksum)
        d["columns"] = {k: {**v, "checksum": str(v["checksum"])} for k, v in self.columns.items()}
        d["buckets"] = {str(k): [v[0], str(v[1])] for k, v in self.buckets.items()}
        return d

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), indent=1)

    @classmethod
    def from_dict(cls, d: dict) -> "Fingerprint":
        d = dict(d)
        d["row_checksum"] = int(d["row_checksum"])
        d["columns"] = {k: {**v, "checksum": int(v["checksum"])} for k, v in d["columns"].items()}
        d["buckets"] = {int(k): [int(v[0]), int(v[1])] for k, v in d.get("buckets", {}).items()}
        return cls(**d)

    @classmethod
    def from_json(cls, s: str) -> "Fingerprint":
        return cls.from_dict(json.loads(s))

    def save(self, path: str) -> str:
        """Write JSON to a local / Volume / workspace path, e.g. /Volumes/main/qa/fp/x.json"""
        with open(path, "w") as f:
            f.write(self.to_json())
        return path

    @classmethod
    def load(cls, path: str) -> "Fingerprint":
        with open(path) as f:
            return cls.from_json(f.read())


def fingerprint(
    df: DataFrame,
    keys: Optional[Sequence[str]] = None,
    *,
    name: str = "df",
    n_buckets: int = 256,
    ignore_columns: Sequence[str] = (),
    **normalization,
) -> Fingerprint:
    """Fingerprint a DataFrame in a single scan.

    keys: enables per-bucket checksums so differences can be localized.
    normalization: same knobs as ``compare`` (trim_strings, round_floats, ...).
    Tolerances can't apply to hashes; use round_floats for float noise.
    """
    t0 = time.time()
    o = Options.build(**normalization)
    keys = [keys] if isinstance(keys, str) else list(keys or [])
    ignored = {c.lower() for c in ignore_columns}
    flds = sorted((f for f in df.schema.fields if f.name.lower() not in ignored), key=lambda f: f.name.lower())

    hashes = [column_hash(col(f.name), f.dataType, o).alias(f"_h{i}") for i, f in enumerate(flds)]
    nulls = [col(f.name).isNull().alias(f"_z{i}") for i, f in enumerate(flds)]
    bucket = (bucket_expr(df, keys, n_buckets, o) if keys else F.lit(0)).alias("_bk")
    x = df.select(bucket, *hashes, *nulls)
    x = x.withColumn("_rh", F.xxhash64(F.array(*[F.col(f"_h{i}") for i in range(len(flds))]))
                     if flds else F.lit(0).cast("long"))

    aggs = [F.count(F.lit(1)).alias("_n"), F.sum(F.col("_rh").cast(_DEC)).alias("_rs")]
    for i in range(len(flds)):
        aggs += [F.count(F.when(F.col(f"_z{i}"), 1)).alias(f"z{i}"), F.sum(F.col(f"_h{i}").cast(_DEC)).alias(f"s{i}")]
    rows = x.groupBy("_bk").agg(*aggs).collect()  # <= n_buckets small rows

    to_int = lambda v: int(v) if v is not None else 0  # noqa: E731
    columns = {}
    for i, f in enumerate(flds):
        columns[f.name.lower()] = {
            "name": f.name, "type": f.dataType.simpleString(),
            "nulls": sum(to_int(r[f"z{i}"]) for r in rows),
            "checksum": sum(to_int(r[f"s{i}"]) for r in rows),
        }
    return Fingerprint(
        name=name, rows=sum(to_int(r["_n"]) for r in rows),
        row_checksum=sum(to_int(r["_rs"]) for r in rows), columns=columns, keys=keys,
        n_buckets=n_buckets if keys else 1,
        buckets={int(r["_bk"]): [to_int(r["_n"]), to_int(r["_rs"])] for r in rows} if keys else {},
        options=o.to_dict(), created_at=datetime.now(timezone.utc).isoformat(timespec="seconds"),
        spark_version=df.sparkSession.version, elapsed_s=time.time() - t0,
    )


@dataclass
class FingerprintDiff:
    a: Fingerprint
    b: Fingerprint
    only_in_a: List[str]
    only_in_b: List[str]
    type_changes: List[tuple]
    columns_differ: List[str]
    null_count_changes: Dict[str, tuple]
    buckets_differ: List[int]
    bucket_rows_differ: int  # rows (max side) living in differing buckets

    @property
    def issues(self) -> List[str]:
        out = []
        if self.a.rows != self.b.rows:
            out.append(f"row count {self.a.rows:,} vs {self.b.rows:,} ({self.b.rows - self.a.rows:+,})")
        if self.only_in_a:
            out.append(f"column(s) only in {self.a.name}: {', '.join(self.only_in_a)}")
        if self.only_in_b:
            out.append(f"column(s) only in {self.b.name}: {', '.join(self.only_in_b)}")
        if self.columns_differ:
            out.append(f"content differs in column(s): {', '.join(self.columns_differ)}")
        if self.a.row_checksum != self.b.row_checksum and not out:
            out.append("row checksum differs (values moved between rows)")
        if self.buckets_differ:
            out.append(f"{len(self.buckets_differ)}/{self.a.n_buckets} key buckets differ "
                       f"(~{self.bucket_rows_differ:,} rows to inspect)")
        return out

    @property
    def warnings(self) -> List[str]:
        out = []
        if self.type_changes:
            out.append("type changes (hashed canonically): "
                       + ", ".join(f"{c} {x}→{y}" for c, x, y in self.type_changes))
        for c, (x, y) in self.null_count_changes.items():
            out.append(f"{c}: nulls {x:,} → {y:,}")
        if self.a.options != self.b.options:
            out.append("fingerprints were built with different normalization options")
        if self.a.keys != self.b.keys or self.a.n_buckets != self.b.n_buckets:
            out.append("fingerprints use different keys/bucket counts; bucket localization disabled")
        return out

    @property
    def passed(self) -> bool:
        return not self.issues

    @property
    def status(self) -> str:
        return "PASS" if self.passed else "FAIL"

    def summary(self) -> str:
        lines = [f"[{self.status}] fingerprint {self.a.name} vs {self.b.name} "
                 f"({self.a.rows:,} vs {self.b.rows:,} rows)"]
        lines += [f"  ✗ {i}" for i in self.issues] + [f"  ! {w}" for w in self.warnings]
        return "\n".join(lines)

    def __str__(self) -> str:
        return self.summary()

    def to_dict(self) -> dict:
        return {"status": self.status, "name_a": self.a.name, "name_b": self.b.name,
                "rows_a": self.a.rows, "rows_b": self.b.rows, "issues": self.issues,
                "warnings": self.warnings, "columns_differ": self.columns_differ,
                "buckets_differ": self.buckets_differ}

    def to_html(self) -> str:
        h = [f"<h3>{R.badge(self.status)} fingerprint <code>{R.esc(self.a.name)}</code> vs "
             f"<code>{R.esc(self.b.name)}</code></h3>"]
        rows = []
        for k in sorted(set(self.a.columns) | set(self.b.columns)):
            ca, cb = self.a.columns.get(k), self.b.columns.get(k)
            same = ca and cb and ca["checksum"] == cb["checksum"]
            rows.append([(ca or cb)["name"], ca and ca["type"], cb and cb["type"], ca and ca["nulls"],
                         cb and cb["nulls"], R.badge("PASS" if same else "FAIL")])
        h.append(R.table(["column", "type a", "type b", "nulls a", "nulls b", ""], rows, raw_cols=(5,)))
        if self.issues:
            h.append("<ul>" + "".join(f"<li>{R.esc(i)}</li>" for i in self.issues) + "</ul>")
        if self.warnings:
            h.append("<ul class='muted'>" + "".join(f"<li>{R.esc(w)}</li>" for w in self.warnings) + "</ul>")
        return R.page("".join(h))

    def _repr_html_(self) -> str:
        return self.to_html()

    def display(self) -> None:
        R.show(self)

    def assert_ok(self) -> "FingerprintDiff":
        if not self.passed:
            raise AssertionError(self.summary())
        return self

    def drill_down(self, df_a: DataFrame, df_b: DataFrame, **compare_kwargs):
        """Full row-level compare restricted to the buckets that differ."""
        from .compare import compare

        if not self.a.keys:
            raise ValueError("drill_down needs fingerprints built with keys=")
        o = Options.from_dict(self.a.options)
        ids = self.buckets_differ or [-1]
        fa = df_a.where(bucket_expr(df_a, self.a.keys, self.a.n_buckets, o).isin(ids))
        fb = df_b.where(bucket_expr(df_b, self.b.keys, self.b.n_buckets, o).isin(ids))
        kw = {f.name: getattr(o, f.name) for f in fields(o)}  # same normalization as the fingerprint
        kw.update(name_a=self.a.name, name_b=self.b.name, **compare_kwargs)
        return compare(fa, fb, self.a.keys, **kw)


def compare_fingerprints(a: Fingerprint, b: Fingerprint) -> FingerprintDiff:
    ka, kb = set(a.columns), set(b.columns)
    common = sorted(ka & kb)
    buckets, bucket_rows = [], 0
    if a.keys and [k.lower() for k in a.keys] == [k.lower() for k in b.keys] and a.n_buckets == b.n_buckets:
        for bid in sorted(set(a.buckets) | set(b.buckets)):
            x, y = a.buckets.get(bid, [0, 0]), b.buckets.get(bid, [0, 0])
            if x != y:
                buckets.append(bid)
                bucket_rows += max(x[0], y[0])
    return FingerprintDiff(
        a=a, b=b,
        only_in_a=[a.columns[k]["name"] for k in sorted(ka - kb)],
        only_in_b=[b.columns[k]["name"] for k in sorted(kb - ka)],
        type_changes=[(a.columns[k]["name"], a.columns[k]["type"], b.columns[k]["type"])
                      for k in common if a.columns[k]["type"] != b.columns[k]["type"]],
        columns_differ=[a.columns[k]["name"] for k in common
                        if a.columns[k]["checksum"] != b.columns[k]["checksum"]],
        null_count_changes={a.columns[k]["name"]: (a.columns[k]["nulls"], b.columns[k]["nulls"])
                            for k in common if a.columns[k]["nulls"] != b.columns[k]["nulls"]},
        buckets_differ=buckets, bucket_rows_differ=bucket_rows,
    )
