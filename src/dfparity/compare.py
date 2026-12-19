"""Row/column-level comparison of two DataFrames."""

from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timezone
from functools import reduce
from typing import Any, Dict, List, Optional, Sequence, Tuple, Union

from pyspark import StorageLevel
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from . import report as R
from .normalize import (
    ColumnPair, Options, SchemaDiff, align, bucket_expr, cast_to, col, equal, hash_cell, is_wide, prep,
    same_type, to_string,
)

Keys = Union[None, str, Sequence[str]]


@dataclass
class ParityResult:
    name_a: str
    name_b: str
    mode: str  # "keyed" | "keyless"
    keys: List[str]
    schema: SchemaDiff
    compared_columns: List[str]
    rows_a: int
    rows_b: int
    matched_rows: int  # rows present on both sides (by key, or identical rows when keyless)
    only_in_a_count: int
    only_in_b_count: int
    mismatched_rows: int  # matched by key but some column differs
    column_mismatches: Dict[str, int]
    column_examples: Dict[str, dict]
    duplicate_keys_a: int
    duplicate_keys_b: int
    samples: Dict[str, List[dict]]
    elapsed_s: float
    options: dict
    strict_schema: bool = False
    metadata_diff: Dict[str, Tuple[Any, Any]] = field(default_factory=dict)
    sample_keys: Optional[float] = None  # fraction of keys checked, None = all
    hashed_columns: List[str] = field(default_factory=list)  # compared via 64-bit hash
    _frames: Dict[str, DataFrame] = field(default_factory=dict, repr=False)
    _persisted: List[DataFrame] = field(default_factory=list, repr=False)

    # ---- verdict ---------------------------------------------------------
    @property
    def issues(self) -> List[str]:
        out, s = [], self.schema
        if s.only_in_a:
            out.append(f"{len(s.only_in_a)} column(s) only in {self.name_a}: {', '.join(s.only_in_a)}")
        if s.only_in_b:
            out.append(f"{len(s.only_in_b)} column(s) only in {self.name_b}: {', '.join(s.only_in_b)}")
        if self.strict_schema and s.type_changes:
            out.append(f"{len(s.type_changes)} column type change(s)")
        if self.rows_a != self.rows_b:
            out.append(f"row count {self.rows_a:,} vs {self.rows_b:,} ({self.rows_b - self.rows_a:+,})")
        if self.only_in_a_count:
            out.append(f"{self.only_in_a_count:,} row(s) only in {self.name_a}")
        if self.only_in_b_count:
            out.append(f"{self.only_in_b_count:,} row(s) only in {self.name_b}")
        if self.mismatched_rows:
            top = sorted(self.column_mismatches.items(), key=lambda kv: -kv[1])
            cols = ", ".join(f"{c} ({n:,})" for c, n in top if n)[:300]
            out.append(f"{self.mismatched_rows:,} matched row(s) with different values: {cols}")
        if self.duplicate_keys_a:
            out.append(f"{self.duplicate_keys_a:,} duplicate key(s) in {self.name_a}")
        if self.duplicate_keys_b:
            out.append(f"{self.duplicate_keys_b:,} duplicate key(s) in {self.name_b}")
        return out

    @property
    def warnings(self) -> List[str]:
        out, s = [], self.schema
        if s.type_changes and not self.strict_schema:
            out.append("type changes (values compared after cast): "
                       + ", ".join(f"{c} {a}→{b}" for c, a, b in s.type_changes))
        if s.nullability_changes:
            out.append("nullability changes: " + ", ".join(
                f"{c} {'NULL' if a else 'NOT NULL'}→{'NULL' if b else 'NOT NULL'}" for c, a, b in s.nullability_changes))
        if s.renamed:
            out.append("mapped columns: " + ", ".join(f"{a}→{b}" for a, b in s.renamed))
        if s.order_changed:
            out.append("column order differs")
        for k, (a, b) in self.metadata_diff.items():
            out.append(f"table {k}: {a!r} → {b!r}")
        if self.mode == "keyless":
            out.append("no keys given: compared as row multisets (no per-column diagnostics, tolerances ignored)")
        if self.sample_keys is not None:
            out.append(f"sampled run: only {self.sample_keys:.2%} of keys were checked")
        return out

    @property
    def passed(self) -> bool:
        return not self.issues

    @property
    def status(self) -> str:
        return "PASS" if self.passed else "FAIL"

    @property
    def match_rate(self) -> float:
        denom = max(self.rows_a, self.rows_b)
        return 1.0 if denom == 0 else (self.matched_rows - self.mismatched_rows) / denom

    # ---- lazy detail frames ---------------------------------------------
    @property
    def mismatches(self) -> DataFrame:
        """Long format: one row per (key, column) that differs."""
        return self._frame("mismatches")

    @property
    def only_in_a(self) -> DataFrame:
        return self._frame("only_in_a")

    @property
    def only_in_b(self) -> DataFrame:
        return self._frame("only_in_b")

    @property
    def side_by_side(self) -> DataFrame:
        """Wide format: every differing row with a/b values for every compared column."""
        return self._frame("side_by_side")

    def _frame(self, name: str) -> DataFrame:
        if name not in self._frames:
            raise AttributeError(f"{name} is not available in {self.mode} mode")
        return self._frames[name]

    def __enter__(self) -> "ParityResult":
        return self

    def __exit__(self, *exc) -> None:
        self.unpersist()

    def unpersist(self) -> None:
        """Release cached detail data. Automatic on PASS; on FAIL the cache is kept
        so drilling into the diff is fast. Detail frames still work afterwards."""
        for df in self._persisted:
            try:
                df.unpersist()
            except Exception:
                pass
        self._persisted = []

    # ---- output ----------------------------------------------------------
    def to_dict(self) -> dict:
        return {
            "status": self.status, "name_a": self.name_a, "name_b": self.name_b, "mode": self.mode,
            "keys": self.keys, "rows_a": self.rows_a, "rows_b": self.rows_b,
            "matched_rows": self.matched_rows, "only_in_a": self.only_in_a_count,
            "only_in_b": self.only_in_b_count, "mismatched_rows": self.mismatched_rows,
            "match_rate": self.match_rate, "column_mismatches": self.column_mismatches,
            "column_examples": self.column_examples,
            "duplicate_keys_a": self.duplicate_keys_a, "duplicate_keys_b": self.duplicate_keys_b,
            "schema": self.schema.to_dict(), "compared_columns": self.compared_columns,
            "metadata_diff": self.metadata_diff, "issues": self.issues, "warnings": self.warnings,
            "samples": self.samples, "elapsed_s": round(self.elapsed_s, 2), "options": self.options,
            "sample_keys": self.sample_keys, "hashed_columns": self.hashed_columns,
        }

    def to_json(self) -> str:
        return R.to_json(self.to_dict())

    def summary(self) -> str:
        lines = [
            f"[{self.status}] {self.name_a} vs {self.name_b}  ({self.mode}"
            + (f", keys={self.keys}" if self.keys else "")
            + (f", {self.sample_keys:.2%} sample" if self.sample_keys is not None else "")
            + f", {self.elapsed_s:.1f}s)",
            f"  rows: {self.rows_a:,} vs {self.rows_b:,} | matched {self.matched_rows:,} | "
            f"only {self.name_a} {self.only_in_a_count:,} | only {self.name_b} {self.only_in_b_count:,} | "
            f"value diffs {self.mismatched_rows:,} | match rate {self.match_rate:.4%}",
        ]
        lines += [f"  ✗ {i}" for i in self.issues]
        lines += [f"  ! {w}" for w in self.warnings]
        for c, ex in list(self.column_examples.items())[:10]:
            lines.append(f"    e.g. {c} @ {ex.get('key')}: {ex.get('a')!r} vs {ex.get('b')!r}")
        return "\n".join(lines)

    def __str__(self) -> str:
        return self.summary()

    def to_html(self) -> str:
        a, b = self.name_a, self.name_b
        h = [f"<h3>{R.badge(self.status)} <code>{R.esc(a)}</code> vs <code>{R.esc(b)}</code></h3>",
             f'<div class="muted">{self.mode}'
             + (f" · keys: {R.esc(', '.join(self.keys))}" if self.keys else "")
             + f" · {len(self.compared_columns)} columns · {self.elapsed_s:.1f}s</div>"]
        h.append(R.table(
            ["rows " + a, "rows " + b, "matched", "only " + a, "only " + b, "value diffs", "match rate"],
            [[self.rows_a, self.rows_b, self.matched_rows, self.only_in_a_count, self.only_in_b_count,
              self.mismatched_rows, f"{self.match_rate:.4%}"]]))
        if self.issues:
            h.append("<h4>Issues</h4><ul>" + "".join(f"<li>{R.esc(i)}</li>" for i in self.issues) + "</ul>")
        if self.warnings:
            h.append("<h4>Warnings</h4><ul>" + "".join(f"<li>{R.esc(w)}</li>" for w in self.warnings) + "</ul>")
        bad = [(c, n) for c, n in sorted(self.column_mismatches.items(), key=lambda kv: -kv[1]) if n]
        if bad:
            denom = max(self.matched_rows, 1)
            rows = []
            for c, n in bad:
                ex = self.column_examples.get(c, {})
                rows.append([c, n, f"{n / denom:.3%}", ex.get("key"), ex.get("a"), ex.get("b")])
            h.append("<h4>Columns with differences</h4>"
                     + R.table(["column", "rows", "% of matched", "example key", a, b], rows))
        for label, key in (("Only in " + a, "only_in_a"), ("Only in " + b, "only_in_b")):
            rows = self.samples.get(key) or []
            if rows:
                cols = list(rows[0].keys())
                h.append(f"<h4>{R.esc(label)} (sample)</h4>" + R.table(cols, [[r.get(c) for c in cols] for r in rows]))
        return R.page("".join(h))

    def _repr_html_(self) -> str:
        return self.to_html()

    def display(self) -> None:
        R.show(self)

    def assert_ok(self) -> "ParityResult":
        if not self.passed:
            raise AssertionError(self.summary())
        return self

    def save(self, table_name: str, spark=None) -> None:
        """Append this result to a Delta/managed table for history/auditing."""
        spark = spark or _active_spark()
        row = [(datetime.now(timezone.utc), self.name_a, self.name_b, self.status, self.rows_a,
                self.rows_b, self.mismatched_rows, self.only_in_a_count, self.only_in_b_count, self.to_json())]
        schema = ("checked_at timestamp, name_a string, name_b string, status string, rows_a long, "
                  "rows_b long, mismatched_rows long, only_in_a long, only_in_b long, details string")
        spark.createDataFrame(row, schema).write.mode("append").saveAsTable(table_name)


def _active_spark():
    from pyspark.sql import SparkSession

    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def _try_persist(df: DataFrame, enabled: bool, bag: List[DataFrame]) -> DataFrame:
    if not enabled:
        return df
    try:  # not supported on serverless; fine, we just recompute
        df = df.persist(StorageLevel.MEMORY_AND_DISK)
        bag.append(df)
    except Exception:
        pass
    return df


def _rows(rows) -> List[dict]:
    return [{k: (str(v) if v is not None and not isinstance(v, (int, float, bool, str)) else v)
             for k, v in r.asDict().items()} for r in rows]


def _as_list(keys: Keys) -> List[str]:
    if keys is None:
        return []
    return [keys] if isinstance(keys, str) else list(keys)


_SAMPLE_SPACE = 1_000_000


# --------------------------------------------------------------------------
# public API
# --------------------------------------------------------------------------

def compare(
    df_a: DataFrame,
    df_b: DataFrame,
    keys: Keys = None,
    *,
    name_a: str = "a",
    name_b: str = "b",
    column_map: Optional[Dict[str, str]] = None,
    ignore_columns: Sequence[str] = (),
    abs_tol: float = 0.0,
    rel_tol: float = 0.0,
    tolerances: Optional[Dict[str, Any]] = None,
    timestamp_tol_seconds: float = 0.0,
    trim_strings: bool = False,
    case_insensitive_values: bool = False,
    empty_string_as_null: bool = False,
    ignore_array_order: bool = False,
    round_floats: Optional[int] = None,
    case_sensitive_names: bool = False,
    as_strings: bool = False,
    hash_values: bool = True,
    sample_keys: Optional[float] = None,
    strict_schema: bool = False,
    check_duplicates: bool = True,
    sample_size: int = 20,
    persist: bool = True,
) -> ParityResult:
    """Compare two DataFrames value by value. See docs/api.md for every option."""
    t0 = time.time()
    opts = Options.build(
        tolerances=tolerances, abs_tol=abs_tol, rel_tol=rel_tol,
        timestamp_tol_seconds=timestamp_tol_seconds, trim_strings=trim_strings,
        case_insensitive_values=case_insensitive_values, empty_string_as_null=empty_string_as_null,
        ignore_array_order=ignore_array_order, round_floats=round_floats,
        case_sensitive_names=case_sensitive_names, as_strings=as_strings,
    )
    if sample_keys is not None and not 0 < sample_keys <= 1:
        raise ValueError("sample_keys must be in (0, 1]")
    if keys == "auto":
        from .keys import infer_keys

        keys = infer_keys(df_a)
    key_list = _as_list(keys)

    pairs, sdiff = align(df_a.schema, df_b.schema, column_map, ignore_columns, case_sensitive_names)
    if as_strings:
        # Only columns whose types differ need text. Same type on both sides:
        # typed equality gives the same answer and skips costly conversions.
        for p in pairs:
            if not same_type(p.a_type, p.b_type):
                p.common = StringType()
    norm = (lambda s: s) if case_sensitive_names else str.lower
    by_name = {norm(p.name): p for p in pairs}
    missing = [k for k in key_list if norm(k) not in by_name]
    if missing:
        raise ValueError(f"key column(s) {missing} not present on both sides")
    kps = [by_name[norm(k)] for k in key_list]
    kset = {norm(k) for k in key_list}
    vps = [p for p in pairs if norm(p.name) not in kset]

    if sample_keys is not None and kps:
        # same keys on both sides: the bucket is a hash of the canonical key value
        cut = int(sample_keys * _SAMPLE_SPACE)
        df_a = df_a.where(bucket_expr(df_a, [p.a_name for p in kps], _SAMPLE_SPACE, opts) < cut)
        df_b = df_b.where(bucket_expr(df_b, [p.b_name for p in kps], _SAMPLE_SPACE, opts) < cut)

    common = dict(name_a=name_a, name_b=name_b, schema=sdiff, options=opts.to_dict(),
                  strict_schema=strict_schema, compared_columns=[p.name for p in vps],
                  sample_keys=sample_keys)
    if kps:
        res = _keyed(df_a, df_b, kps, vps, opts, hash_values, check_duplicates, sample_size, persist, common)
    else:
        res = _keyless(df_a, df_b, vps, opts, sample_size, persist, sample_keys, common)
    res.elapsed_s = time.time() - t0
    return res


def _value(p: ColumnPair, which: str, o: Options) -> Column:
    """Normalized value of one column on one side, in the pair's common type."""
    name, src = (p.a_name, p.a_type) if which == "a" else (p.b_name, p.b_type)
    if o.as_strings and not same_type(p.a_type, p.b_type):
        return to_string(col(name), src, o)
    return prep(cast_to(col(name), src, p.common), p.common, o)


def _side(df: DataFrame, kps, vps, which: str, o: Options, hashed=frozenset()) -> DataFrame:
    """Project one side to: keys _k{a|b}{i}, values _{a|b}{i}, presence flag _p{a|b}.
    Columns in ``hashed`` are replaced by their 64-bit hash (shrinks the shuffle)."""
    vals = []
    for i, p in enumerate(vps):
        v = _value(p, which, o)
        vals.append((hash_cell(v) if i in hashed else v).alias(f"_{which}{i}"))
    return df.select(*[_value(p, which, o).alias(f"_k{which}{i}") for i, p in enumerate(kps)],
                     *vals, F.lit(True).alias(f"_p{which}"))


def _key_stats(side: DataFrame, kcols: List[str]) -> Tuple[int, int]:
    g = side.groupBy(*kcols).agg(F.count(F.lit(1)).alias("_n"))
    r = g.agg(F.sum("_n").alias("rows"), F.count(F.when(F.col("_n") > 1, 1)).alias("dups")).first()
    return int(r["rows"] or 0), int(r["dups"] or 0)


def _key_join(left: DataFrame, left_keys: List[str], right: DataFrame, right_keys: List[str], how="inner"):
    q = lambda n: "`" + n.replace("`", "``") + "`"  # noqa: E731
    cond = reduce(lambda x, y: x & y,
                  [left[q(lk)].eqNullSafe(right[q(rk)]) for lk, rk in zip(left_keys, right_keys)])
    return left.join(right, on=cond, how=how)


def _keyed(df_a, df_b, kps, vps, o, hash_values, check_duplicates, sample_size, persist, common) -> ParityResult:
    bag: List[DataFrame] = []
    # Wide columns (strings, binary, nested) travel through the join as 8-byte
    # hashes. Columns with a tolerance must keep their real value.
    hashed = frozenset(i for i, p in enumerate(vps) if hash_values and is_wide(p.common)
                       and not o.tolerance_for(p.name).active)
    nk = len(kps)
    ka, kb = [f"_ka{i}" for i in range(nk)], [f"_kb{i}" for i in range(nk)]
    A, B = _side(df_a, kps, vps, "a", o, hashed), _side(df_b, kps, vps, "b", o, hashed)
    j = _key_join(A, ka, B, kb, how="full_outer")

    knames = [p.name for p in kps]
    in_a, in_b = F.col("_pa").isNotNull(), F.col("_pb").isNotNull()
    mism = [in_a & in_b & ~equal(F.col(f"_a{i}"), F.col(f"_b{i}"), p.common, o.tolerance_for(p.name), o)
            for i, p in enumerate(vps)]
    j = j.select(
        *[F.coalesce(F.col(a), F.col(b)).alias(n) for a, b, n in zip(ka, kb, knames)],
        *[F.col(f"_a{i}") for i in range(len(vps))],
        *[F.col(f"_b{i}") for i in range(len(vps))],
        in_a.alias("_in_a"), in_b.alias("_in_b"),
        *[m.alias(f"_m{i}") for i, m in enumerate(mism)],
    )
    j = _try_persist(j, persist, bag)

    ia, ib = F.col("_in_a"), F.col("_in_b")
    mcols = [F.col(f"_m{i}") for i in range(len(vps))]
    any_m = reduce(lambda x, y: x | y, mcols, F.lit(False))
    key_json = F.to_json(F.struct(*[col(n) for n in knames]))
    aggs = [
        F.count(F.when(ia, 1)).alias("rows_a"), F.count(F.when(ib, 1)).alias("rows_b"),
        F.count(F.when(ia & ib, 1)).alias("matched"),
        F.count(F.when(ia & ~ib, 1)).alias("only_a"), F.count(F.when(ib & ~ia, 1)).alias("only_b"),
        F.count(F.when(any_m, 1)).alias("mism"),
    ]
    for i, m in enumerate(mcols):  # per-column count + one example key, same pass
        aggs += [F.count(F.when(m, 1)).alias(f"m{i}"),
                 F.first(F.when(m, key_json), ignorenulls=True).alias(f"e{i}")]

    with ThreadPoolExecutor(max_workers=3) as pool:  # independent jobs run concurrently
        fut = pool.submit(lambda: j.agg(*aggs).first())
        if check_duplicates:
            fa, fb = pool.submit(_key_stats, A.select(*ka), ka), pool.submit(_key_stats, B.select(*kb), kb)
        r = fut.result()
        if check_duplicates:
            (rows_a, dup_a), (rows_b, dup_b) = fa.result(), fb.result()
        else:
            (rows_a, dup_a), (rows_b, dup_b) = (int(r["rows_a"]), 0), (int(r["rows_b"]), 0)

    # ---- detail frames (lazy). Real values are needed, not hashes. ------------
    kcols = [col(n) for n in knames]
    if hashed:
        # Re-read only the rows that differ: small key set joined back to the sources.
        VA, VB = _side(df_a, kps, vps, "a", o), _side(df_b, kps, vps, "b", o)
        flags = j.filter(any_m).select(*kcols, *mcols)
        diff = (_key_join(_key_join(flags, knames, VA, ka), knames, VB, kb)
                .select(*kcols, *[F.col(f"_a{i}") for i in range(len(vps))],
                        *[F.col(f"_b{i}") for i in range(len(vps))], *mcols))
        only_a = _key_join(j.filter(ia & ~ib).select(*kcols), knames, VA, ka)
        only_b = _key_join(j.filter(ib & ~ia).select(*kcols), knames, VB, kb)
    else:
        diff, only_a, only_b = j.filter(any_m), j.filter(ia & ~ib), j.filter(ib & ~ia)
    if int(r["mism"]):
        diff = _try_persist(diff, persist, bag)

    frames = {
        "only_in_a": only_a.select(*kcols, *[F.col(f"_a{i}").alias(p.name) for i, p in enumerate(vps)]),
        "only_in_b": only_b.select(*kcols, *[F.col(f"_b{i}").alias(p.name) for i, p in enumerate(vps)]),
        "side_by_side": diff.select(
            *kcols, *[c for i, p in enumerate(vps)
                      for c in (F.col(f"_a{i}").alias(f"{p.name}__a"), F.col(f"_b{i}").alias(f"{p.name}__b"))]),
    }
    structs = [F.struct(F.lit(p.name).alias("column"), F.col(f"_a{i}").cast("string").alias("a_value"),
                        F.col(f"_b{i}").cast("string").alias("b_value"), F.col(f"_m{i}").alias("_bad"))
               for i, p in enumerate(vps)]
    if vps:
        frames["mismatches"] = (
            diff.select(*kcols, F.explode(F.filter(F.array(*structs), lambda s: s["_bad"])).alias("_d"))
            .select(*kcols, "_d.column", "_d.a_value", "_d.b_value"))
    else:
        frames["mismatches"] = j.limit(0).select(*kcols, *[F.lit("").alias(c) for c in ("column", "a_value", "b_value")])

    # ---- one example (key, a, b) per differing column: one small job --------
    ex_keys = {i: r[f"e{i}"] for i in range(len(vps)) if r[f"e{i}"] is not None}
    examples = {}
    if ex_keys:
        got = {row["_kj"]: row for row in diff.select(
            key_json.alias("_kj"), *[F.col(f"_{s}{i}").cast("string").alias(f"_{s}{i}") for i in ex_keys for s in "ab"]
        ).filter(F.col("_kj").isin(sorted(set(ex_keys.values())))).collect()}
        for i, k in ex_keys.items():
            row = got.get(k)
            examples[vps[i].name] = {"key": k, "a": row and row[f"_a{i}"], "b": row and row[f"_b{i}"]}

    samples = {}
    if sample_size:
        for name, n in (("mismatches", r["mism"]), ("only_in_a", r["only_a"]), ("only_in_b", r["only_b"])):
            if n:
                samples[name] = _rows(frames[name].limit(sample_size).collect())

    res = ParityResult(
        mode="keyed", keys=knames, rows_a=rows_a, rows_b=rows_b, matched_rows=int(r["matched"]),
        only_in_a_count=int(r["only_a"]), only_in_b_count=int(r["only_b"]), mismatched_rows=int(r["mism"]),
        column_mismatches={p.name: int(r[f"m{i}"]) for i, p in enumerate(vps)}, column_examples=examples,
        duplicate_keys_a=dup_a, duplicate_keys_b=dup_b, samples=samples, elapsed_s=0.0,
        hashed_columns=[vps[i].name for i in sorted(hashed)], _frames=frames, _persisted=bag, **common,
    )
    if res.passed:  # nothing to drill into; free the cache
        res.unpersist()
    return res


def _keyless(df_a, df_b, vps, o, sample_size, persist, sample_keys, common) -> ParityResult:
    """Rows as multisets. Only a 96-bit row hash is shuffled, never the rows."""
    bag: List[DataFrame] = []
    cols = [f"_c{i}" for i in range(len(vps))]

    def side(df, which):
        s = df.select(*[_value(p, which, o).alias(c) for c, p in zip(cols, vps)])
        arr = F.array(*[hash_cell(F.col(c)) for c in cols]) if cols else F.array(F.lit(0).cast("long"))
        s = s.withColumn("_h1", F.xxhash64(arr)).withColumn("_h2", F.hash(arr))
        if sample_keys is not None:  # identical rows hash identically -> same sample on both sides
            s = s.where(F.pmod(F.col("_h1"), F.lit(_SAMPLE_SPACE)) < int(sample_keys * _SAMPLE_SPACE))
        return s

    SA, SB = side(df_a, "a"), side(df_b, "b")
    u = SA.select("_h1", "_h2", F.lit(1).alias("_s")).unionAll(SB.select("_h1", "_h2", F.lit(-1).alias("_s")))
    g = u.groupBy("_h1", "_h2").agg(F.count(F.when(F.col("_s") == 1, 1)).alias("_na"),
                                    F.count(F.when(F.col("_s") == -1, 1)).alias("_nb"))
    g = _try_persist(g, persist, bag)
    na, nb = F.col("_na"), F.col("_nb")
    r = g.agg(
        F.sum(na).alias("rows_a"), F.sum(nb).alias("rows_b"), F.sum(F.least(na, nb)).alias("matched"),
        F.sum(F.greatest(na - nb, F.lit(0))).alias("only_a"), F.sum(F.greatest(nb - na, F.lit(0))).alias("only_b"),
    ).first()

    def extra(S, cond, copies):
        # look the real rows up by hash; one representative per distinct row
        return (S.join(g.filter(cond), ["_h1", "_h2"]).dropDuplicates(["_h1", "_h2"])
                .select(*[F.col(c).alias(p.name) for c, p in zip(cols, vps)], copies.alias("extra_copies")))

    frames = {"only_in_a": extra(SA, na > nb, na - nb), "only_in_b": extra(SB, nb > na, nb - na)}
    val = lambda k: int(r[k] or 0)  # noqa: E731
    samples = {}
    if sample_size:
        for name, k in (("only_in_a", "only_a"), ("only_in_b", "only_b")):
            if val(k):
                samples[name] = _rows(frames[name].limit(sample_size).collect())
    res = ParityResult(
        mode="keyless", keys=[], rows_a=val("rows_a"), rows_b=val("rows_b"), matched_rows=val("matched"),
        only_in_a_count=val("only_a"), only_in_b_count=val("only_b"), mismatched_rows=0,
        column_mismatches={}, column_examples={}, duplicate_keys_a=0, duplicate_keys_b=0,
        samples=samples, elapsed_s=0.0, _frames=frames, _persisted=bag, **common,
    )
    if res.passed:
        res.unpersist()
    return res
