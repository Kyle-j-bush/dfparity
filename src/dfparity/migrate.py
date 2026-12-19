"""Validate a whole schema migration (e.g. hive_metastore.sales -> main.sales)."""

from __future__ import annotations

import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, fields
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Sequence, Union

from . import report as R
from .compare import _active_spark
from .fingerprint import compare_fingerprints
from .normalize import Options
from .tables import compare_tables, fingerprint_table, metadata_diff, table_metadata

_NORM_KEYS = {f.name for f in fields(Options)}


@dataclass
class TableCheck:
    source: str
    target: str
    status: str  # PASS | FAIL | MISSING | ERROR
    rows_a: Optional[int] = None
    rows_b: Optional[int] = None
    issues: List[str] = field(default_factory=list)
    warnings: List[str] = field(default_factory=list)
    elapsed_s: float = 0.0
    error: Optional[str] = None
    result: Any = field(default=None, repr=False)  # ParityResult / FingerprintDiff


@dataclass
class MigrationReport:
    source: str
    target: str
    mode: str
    checks: List[TableCheck]
    extra_in_target: List[str]
    elapsed_s: float

    @property
    def passed(self) -> bool:
        return all(c.status == "PASS" for c in self.checks)

    @property
    def failed(self) -> List[TableCheck]:
        return [c for c in self.checks if c.status != "PASS"]

    def __getitem__(self, table: str) -> TableCheck:
        for c in self.checks:
            if c.source.split(".")[-1].strip("`") == table or c.source == table:
                return c
        raise KeyError(table)

    def counts(self) -> Dict[str, int]:
        out: Dict[str, int] = {}
        for c in self.checks:
            out[c.status] = out.get(c.status, 0) + 1
        return out

    def summary(self) -> str:
        cnt = ", ".join(f"{k} {v}" for k, v in sorted(self.counts().items()))
        lines = [f"[{'PASS' if self.passed else 'FAIL'}] {self.source} → {self.target}: "
                 f"{len(self.checks)} tables ({cnt}) in {self.elapsed_s:.1f}s"]
        for c in self.checks:
            rows = f"{c.rows_a:,} / {c.rows_b:,}" if c.rows_a is not None and c.rows_b is not None else ""
            lines.append(f"  {c.status:<7} {c.source.split('.')[-1]:<40} {rows}")
            lines += [f"           ✗ {i}" for i in c.issues]
            if c.error:
                lines.append(f"           {c.error.splitlines()[-1]}")
        if self.extra_in_target:
            lines.append(f"  tables only in target: {', '.join(self.extra_in_target)}")
        return "\n".join(lines)

    def __str__(self) -> str:
        return self.summary()

    def to_html(self) -> str:
        status = "PASS" if self.passed else "FAIL"
        cnt = " · ".join(f"{k} {v}" for k, v in sorted(self.counts().items()))
        h = [f"<h3>{R.badge(status)} <code>{R.esc(self.source)}</code> → <code>{R.esc(self.target)}</code></h3>",
             f'<div class="muted">{len(self.checks)} tables · {cnt} · {self.mode} · {self.elapsed_s:.1f}s</div>']
        rows = []
        for c in sorted(self.checks, key=lambda c: (c.status == "PASS", c.source)):
            notes = "<br>".join(R.esc(i) for i in c.issues)
            if c.error:
                notes += R.esc(c.error.strip().splitlines()[-1])
            if c.warnings:
                notes += "<br><span class='muted'>" + "<br>".join(R.esc(w) for w in c.warnings) + "</span>"
            rows.append([R.badge(c.status), R.esc(c.source.split(".")[-1]), R.esc(R._fmt(c.rows_a)),
                         R.esc(R._fmt(c.rows_b)), f"{c.elapsed_s:.1f}s", notes])
        h.append(R.table(["", "table", "rows src", "rows tgt", "time", "details"], rows, raw_cols=range(6)))
        if self.extra_in_target:
            h.append(f"<p class='muted'>Only in target: {R.esc(', '.join(self.extra_in_target))}</p>")
        return R.page("".join(h))

    def _repr_html_(self) -> str:
        return self.to_html()

    def display(self) -> None:
        R.show(self)

    def assert_ok(self) -> "MigrationReport":
        if not self.passed:
            raise AssertionError(self.summary())
        return self

    def to_df(self, spark=None):
        spark = spark or _active_spark()
        now = datetime.now(timezone.utc)
        rows = [(now, c.source, c.target, c.status, c.rows_a, c.rows_b, "; ".join(c.issues),
                 "; ".join(c.warnings), c.error, float(c.elapsed_s)) for c in self.checks]
        return spark.createDataFrame(rows, "checked_at timestamp, source string, target string, status string, "
                                           "rows_source long, rows_target long, issues string, warnings string, "
                                           "error string, elapsed_s double")

    def save(self, table_name: str, spark=None) -> None:
        """Append per-table results to a table, so you can track a migration over time."""
        self.to_df(spark).write.mode("append").saveAsTable(table_name)


def _q(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def _list_tables(spark, schema: str) -> List[str]:
    rows = spark.sql(f"SHOW TABLES IN {schema}").collect()
    return sorted(r["tableName"] for r in rows if not r.asDict().get("isTemporary", False))


def check_migration(
    source: str,
    target: str,
    tables: Optional[Sequence[str]] = None,
    *,
    exclude: Sequence[str] = (),
    keys: Union[None, Sequence[str], Dict[str, Sequence[str]]] = None,
    mode: str = "fingerprint",
    drill_down: bool = True,
    name_map: Union[None, Dict[str, str], Callable[[str], str]] = None,
    check_metadata: bool = True,
    max_workers: int = 4,
    spark=None,
    **kwargs,
) -> MigrationReport:
    """Check every table in ``source`` schema against ``target`` schema.

    mode="fingerprint": one scan per table per side; on mismatch (and when keys are
        known) a full compare runs on just the differing key buckets.
    mode="compare": full row-level compare for every table (keyless if no keys).
    keys: list applied to all tables, or {table: [cols]}.
    name_map: {source_table: target_table} or a function, for renamed tables.
    kwargs: passed to compare / fingerprint (tolerances, trim_strings, ignore_columns, ...).
    """
    if mode not in ("fingerprint", "compare"):
        raise ValueError("mode must be 'fingerprint' or 'compare'")
    spark = spark or _active_spark()
    t0 = time.time()
    src_tables = list(tables) if tables else _list_tables(spark, source)
    excluded = {e.lower() for e in exclude}
    src_tables = [t for t in src_tables if t.lower() not in excluded]
    try:
        tgt_tables = _list_tables(spark, target)
    except Exception:
        tgt_tables = None
    tgt_lower = {t.lower() for t in tgt_tables} if tgt_tables is not None else None

    def map_name(t: str) -> str:
        if callable(name_map):
            return name_map(t)
        return (name_map or {}).get(t, t)

    def keys_for(t: str):
        if isinstance(keys, dict):
            return keys.get(t) or keys.get(t.lower())
        return keys

    def run(t: str) -> TableCheck:
        tt = map_name(t)
        src, tgt = f"{source}.{_q(t)}", f"{target}.{_q(tt)}"
        start = time.time()
        if tgt_lower is not None and tt.lower() not in tgt_lower:
            return TableCheck(src, tgt, "MISSING", issues=["table missing in target"])
        try:
            return _check_one(spark, src, tgt, keys_for(t), mode, drill_down, check_metadata, kwargs, start)
        except Exception as e:  # one broken table shouldn't sink the run
            return TableCheck(src, tgt, "ERROR", error=f"{type(e).__name__}: {e}\n{traceback.format_exc(limit=2)}",
                              elapsed_s=time.time() - start)

    with ThreadPoolExecutor(max_workers=max(1, max_workers)) as pool:
        checks = list(pool.map(run, src_tables))

    mapped = {map_name(t).lower() for t in src_tables}
    extra = [t for t in (tgt_tables or []) if t.lower() not in mapped and not tables]
    return MigrationReport(source, target, mode, checks, extra, time.time() - t0)


def _check_one(spark, src, tgt, keys, mode, drill_down, check_metadata, kwargs, start) -> TableCheck:
    if mode == "compare":
        res = compare_tables(src, tgt, keys, spark=spark, check_metadata=check_metadata,
                             name_a=src, name_b=tgt, **kwargs)
        res.unpersist()  # many tables: don't pile up caches; detail frames still work
        return TableCheck(src, tgt, res.status, res.rows_a, res.rows_b, res.issues, res.warnings,
                          time.time() - start, result=res)

    fp_kw = {k: v for k, v in kwargs.items() if k in _NORM_KEYS or k == "ignore_columns"}
    fa = fingerprint_table(src, keys, spark=spark, name=src, **fp_kw)
    fb = fingerprint_table(tgt, keys, spark=spark, name=tgt, **fp_kw)
    diff = compare_fingerprints(fa, fb)
    status, issues, warnings, result = diff.status, diff.issues, diff.warnings, diff
    if not diff.passed and drill_down and keys and diff.buckets_differ:
        res = diff.drill_down(spark.table(src), spark.table(tgt), **kwargs)
        res.unpersist()
        # identical buckets are identical data, so the drill-down (which honors
        # tolerances) over the differing buckets is the authoritative verdict
        status, issues = res.status, res.issues
        warnings = res.warnings
        result = res
    if check_metadata:
        md = metadata_diff(table_metadata(src, spark), table_metadata(tgt, spark))
        warnings = warnings + [f"table {k}: {a!r} → {b!r}" for k, (a, b) in md.items()]
    return TableCheck(src, tgt, status, fa.rows, fb.rows, issues, warnings, time.time() - start, result=result)
