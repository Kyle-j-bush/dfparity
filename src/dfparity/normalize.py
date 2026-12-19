"""Schema alignment, type reconciliation and value normalization.

Migrations (old DBR -> new DBR, hive_metastore -> Unity Catalog) routinely
change physical types without changing meaning: int -> bigint,
decimal(10,2) -> decimal(18,2), timestamp_ntz <-> timestamp, collated
strings, renamed or re-cased columns. This module makes both sides
comparable before any data is touched.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Dict, List, Optional, Sequence, Tuple

from pyspark.sql import Column
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    ByteType,
    DataType,
    DateType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    MapType,
    NumericType,
    ShortType,
    StringType,
    StructType,
    TimestampType,
)

try:  # pyspark >= 3.4
    from pyspark.sql.types import TimestampNTZType
except ImportError:  # pragma: no cover
    TimestampNTZType = TimestampType  # type: ignore

_INT_DIGITS = {ByteType: 3, ShortType: 5, IntegerType: 10, LongType: 19}
_TS_TYPES = (TimestampType, TimestampNTZType)


@dataclass(frozen=True)
class Tolerance:
    abs: float = 0.0
    rel: float = 0.0

    @property
    def active(self) -> bool:
        return self.abs > 0 or self.rel > 0


@dataclass
class Options:
    """Normalization + tolerance rules. Applied identically to both sides."""

    abs_tol: float = 0.0
    rel_tol: float = 0.0
    tolerances: Dict[str, Tolerance] = field(default_factory=dict)  # per column
    timestamp_tol_seconds: float = 0.0
    trim_strings: bool = False
    case_insensitive_values: bool = False
    empty_string_as_null: bool = False
    ignore_array_order: bool = False
    round_floats: Optional[int] = None
    case_sensitive_names: bool = False
    as_strings: bool = False  # compare every value by its canonical text form

    def tolerance_for(self, column: str) -> Tolerance:
        for k, v in self.tolerances.items():
            if k == column or (not self.case_sensitive_names and k.lower() == column.lower()):
                return v
        return Tolerance(self.abs_tol, self.rel_tol)

    def to_dict(self) -> dict:
        d = asdict(self)
        d["tolerances"] = {k: asdict(v) for k, v in self.tolerances.items()}
        return d

    @classmethod
    def from_dict(cls, d: dict) -> "Options":
        d = dict(d)
        d["tolerances"] = {k: Tolerance(**v) for k, v in d.get("tolerances", {}).items()}
        return cls(**d)

    @classmethod
    def build(cls, tolerances=None, **kw) -> "Options":
        tols = {}
        for k, v in (tolerances or {}).items():
            tols[k] = v if isinstance(v, Tolerance) else Tolerance(abs=float(v))
        return cls(tolerances=tols, **kw)


# --------------------------------------------------------------------------
# column helpers
# --------------------------------------------------------------------------

def col(name: str) -> Column:
    """Reference a column by exact name (safe for dots, spaces, backticks)."""
    return F.col("`" + name.replace("`", "``") + "`")


def same_type(a: DataType, b: DataType) -> bool:
    # simpleString ignores nested nullability/metadata, which is noise here
    return a.simpleString() == b.simpleString()


def common_type(a: DataType, b: DataType) -> DataType:
    """The type both sides get cast to before comparing."""
    if same_type(a, b):
        return a
    if isinstance(a, NumericType) and isinstance(b, NumericType):
        if isinstance(a, (FloatType, DoubleType)) or isinstance(b, (FloatType, DoubleType)):
            return DoubleType()
        if isinstance(a, DecimalType) or isinstance(b, DecimalType):
            def digits(t):  # (integer digits, scale)
                if isinstance(t, DecimalType):
                    return t.precision - t.scale, t.scale
                return _INT_DIGITS[type(t)], 0
            (ia, sa), (ib, sb) = digits(a), digits(b)
            scale = max(sa, sb)
            return DecimalType(min(38, max(ia, ib) + scale), scale)
        return LongType()
    if isinstance(a, _TS_TYPES + (DateType,)) and isinstance(b, _TS_TYPES + (DateType,)):
        return TimestampType()
    if isinstance(a, StringType) and isinstance(b, StringType):  # e.g. collations
        return StringType()
    return StringType()  # last resort: compare rendered values


@dataclass
class ColumnPair:
    name: str  # output name (side A's name)
    a_name: str
    b_name: str
    a_type: DataType
    b_type: DataType
    common: DataType


@dataclass
class SchemaDiff:
    only_in_a: List[str] = field(default_factory=list)
    only_in_b: List[str] = field(default_factory=list)
    type_changes: List[Tuple[str, str, str]] = field(default_factory=list)
    nullability_changes: List[Tuple[str, bool, bool]] = field(default_factory=list)
    renamed: List[Tuple[str, str]] = field(default_factory=list)
    order_changed: bool = False

    @property
    def columns_match(self) -> bool:
        return not self.only_in_a and not self.only_in_b

    @property
    def identical(self) -> bool:
        return self.columns_match and not self.type_changes and not self.nullability_changes

    def to_dict(self) -> dict:
        return asdict(self)


def align(
    a: StructType,
    b: StructType,
    column_map: Optional[Dict[str, str]] = None,
    ignore: Sequence[str] = (),
    case_sensitive: bool = False,
) -> Tuple[List[ColumnPair], SchemaDiff]:
    """Match columns of A to B. ``column_map`` maps A names -> B names."""
    norm = (lambda s: s) if case_sensitive else (lambda s: s.lower())
    cmap = {norm(k): v for k, v in (column_map or {}).items()}
    ignored = {norm(c) for c in ignore}
    b_fields = {norm(f.name): f for f in b.fields}

    pairs: List[ColumnPair] = []
    diff = SchemaDiff()
    used_b = set()
    for fa in a.fields:
        if norm(fa.name) in ignored:
            continue
        b_name = cmap.get(norm(fa.name), fa.name)
        fb = b_fields.get(norm(b_name))
        if fb is None:
            diff.only_in_a.append(fa.name)
            continue
        used_b.add(norm(fb.name))
        if norm(fb.name) != norm(fa.name):
            diff.renamed.append((fa.name, fb.name))
        pairs.append(ColumnPair(fa.name, fa.name, fb.name, fa.dataType, fb.dataType,
                                common_type(fa.dataType, fb.dataType)))
        if not same_type(fa.dataType, fb.dataType):
            diff.type_changes.append((fa.name, fa.dataType.simpleString(), fb.dataType.simpleString()))
        if fa.nullable != fb.nullable:
            diff.nullability_changes.append((fa.name, fa.nullable, fb.nullable))

    diff.only_in_b = [f.name for f in b.fields if norm(f.name) not in used_b and norm(f.name) not in ignored]
    b_order = [norm(f.name) for f in b.fields if norm(f.name) in used_b]
    diff.order_changed = [norm(p.b_name) for p in pairs] != b_order
    return pairs, diff


# --------------------------------------------------------------------------
# value normalization
# --------------------------------------------------------------------------

def cast_to(c: Column, src: DataType, dst: DataType) -> Column:
    return c if same_type(src, dst) else c.cast(dst)


def prep(c: Column, dtype: DataType, o: Options) -> Column:
    """Normalize a value for comparison. Never changes meaning unless asked."""
    if isinstance(dtype, StringType):
        if o.trim_strings:
            c = F.trim(c)
        if o.case_insensitive_values:
            c = F.lower(c)
        if o.empty_string_as_null:
            c = F.when(c == F.lit(""), F.lit(None).cast("string")).otherwise(c)
    elif isinstance(dtype, (FloatType, DoubleType)):
        if o.round_floats is not None:
            c = F.round(c, o.round_floats)
        c = F.when(c == F.lit(0.0), F.lit(0.0).cast(dtype)).otherwise(c)  # -0.0 -> 0.0
    elif isinstance(dtype, ArrayType) and o.ignore_array_order and _orderable(dtype.elementType):
        c = F.array_sort(c)
    elif isinstance(dtype, MapType):
        # maps are neither comparable nor hashable in Spark; sorted entries are
        entries = F.map_entries(c)
        c = F.array_sort(entries) if _orderable(dtype.keyType) and _orderable(dtype.valueType) else entries
    return c


def _orderable(t: DataType) -> bool:
    if isinstance(t, MapType):
        return False
    if isinstance(t, ArrayType):
        return _orderable(t.elementType)
    if isinstance(t, StructType):
        return all(_orderable(f.dataType) for f in t.fields)
    return True


def equal(a: Column, b: Column, dtype: DataType, tol: Tolerance, o: Options) -> Column:
    """Null-safe, tolerance-aware equality. Always returns true/false, never null."""
    eq = a.eqNullSafe(b)
    if isinstance(dtype, NumericType) and tol.active:
        ad, bd = a.cast("double"), b.cast("double")
        bound = F.lit(tol.abs) + F.lit(tol.rel) * F.greatest(F.abs(ad), F.abs(bd))
        eq = eq | (F.abs(ad - bd) <= bound)
    elif isinstance(dtype, _TS_TYPES) and o.timestamp_tol_seconds > 0:
        def secs(x):
            if isinstance(dtype, TimestampNTZType) and TimestampNTZType is not TimestampType:
                x = x.cast(TimestampType())
            return x.cast("double")
        eq = eq | (F.abs(secs(a) - secs(b)) <= F.lit(o.timestamp_tol_seconds))
    return F.coalesce(eq, F.lit(False))


# --------------------------------------------------------------------------
# canonical form for hashing (fingerprints)
# --------------------------------------------------------------------------

_NULL_HASH = 0x5DEECE66D  # stand-in hash for NULL so (null, x) != (x, null)


def _strip_zeros(s: Column) -> Column:
    """'1.500' -> '1.5', '2.000' -> '2'"""
    return F.regexp_replace(F.regexp_replace(s, r"(\.\d*?)0+$", "$1"), r"\.$", "")


def to_string(c: Column, dtype: DataType, o: Options) -> Column:
    """Canonical text form of any value, so "42", 42, 42.0 and 42.00 all become '42'.

    numbers   -> shortest decimal text (no trailing zeros, whole doubles without '.0')
    timestamp -> 'yyyy-MM-dd HH:mm:ss[.ffffff]' in the session time zone
    binary    -> base64
    array/map/struct -> JSON (maps with sorted entries)
    then string options (trim / lower / empty-as-null) apply to the result.
    """
    c = prep(c, dtype, o)  # rounding, -0.0, map sorting, array order
    if isinstance(dtype, StringType):
        return c.cast(StringType())  # string options already applied by prep
    if isinstance(dtype, DecimalType):
        s = _strip_zeros(c.cast("string"))
    elif isinstance(dtype, (FloatType, DoubleType)):
        d = c.cast("double")
        whole = (F.abs(d) < F.lit(1e15)) & ((d % F.lit(1.0)) == F.lit(0.0))  # NaN/inf -> false
        s = F.when(whole, d.cast("long").cast("string")).otherwise(d.cast("string"))
    elif isinstance(dtype, BinaryType):
        s = F.base64(c)
    elif isinstance(dtype, (ArrayType, MapType, StructType)):
        s = F.to_json(c)
    else:  # integral, boolean, date, timestamp(_ntz)
        s = c.cast("string")
    return prep(s, StringType(), o)


def hash_cell(c: Column) -> Column:
    """64-bit hash of an already-normalized value; NULL gets its own marker."""
    return F.when(c.isNull(), F.lit(_NULL_HASH).cast("long")).otherwise(F.xxhash64(c))


def is_wide(t: DataType) -> bool:
    """Types worth hashing before a shuffle (variable length / nested)."""
    return isinstance(t, (StringType, BinaryType, ArrayType, MapType, StructType))


def canonical(c: Column, dtype: DataType, o: Options) -> Column:
    """Type-independent representation so int 5 / bigint 5 / decimal(10,2) 5.00
    hash the same across systems."""
    if o.as_strings:
        return to_string(c, dtype, o)
    c = prep(c, dtype, o)
    if isinstance(dtype, DecimalType):
        return _strip_zeros(c.cast("string"))
    if isinstance(dtype, (ByteType, ShortType, IntegerType, LongType)):
        return c.cast("string")
    if isinstance(dtype, (FloatType, DoubleType)):
        return c.cast("double")
    if isinstance(dtype, TimestampNTZType) and TimestampNTZType is not TimestampType:
        return c.cast(TimestampType())
    if isinstance(dtype, StringType):
        return c.cast(StringType())  # drops collation
    return c


def column_hash(c: Column, dtype: DataType, o: Options) -> Column:
    return hash_cell(canonical(c, dtype, o))


def bucket_expr(df, keys: Sequence[str], n_buckets: int, o: Options) -> Column:
    lookup = {f.name.lower(): f for f in df.schema.fields}
    hs = []
    for k in keys:
        f = lookup.get(k.lower())
        if f is None:
            raise ValueError(f"key column {k!r} not found")
        hs.append(column_hash(col(f.name), f.dataType, o))
    return F.pmod(F.xxhash64(F.array(*hs)), F.lit(n_buckets))


__all__ = [
    "Options", "Tolerance", "ColumnPair", "SchemaDiff", "align", "common_type",
    "prep", "equal", "canonical", "column_hash", "bucket_expr", "col", "cast_to",
    "to_string", "hash_cell", "is_wide",
]
