# How it works

Four ideas carry the whole library:

1. **Normalize first.** Both sides are cast to a common type and cleaned the same way before anything is compared.
2. **Shuffle as little as possible.** Big values travel across the cluster as 8-byte hashes. Real values are fetched only for rows that actually differ.
3. **Answer everything in one pass.** All the counts, per-column mismatches and examples come from a single aggregation.
4. **Do nothing extra on success.** If the data matches, the work stops after that one pass.

---

## 1. Normalization: making "same data" comparable

Before comparing, each column pair is aligned and normalized identically on both sides.

**Column matching.** Matching is by name, case-insensitive by default. `column_map` handles renames and `ignore_columns` drops columns. Columns found on only one side fail the check.

**Type reconciliation.** When the types differ, both sides are cast to a common type. A type change alone is a warning, not a failure (use `strict_schema=True` to make it fail).

| A | B | Compared as |
|---|---|---|
| int / bigint / smallint | any other integer | `bigint` |
| decimal(p1,s1) | decimal(p2,s2) or integer | decimal wide enough for both |
| any number | float / double | `double` |
| timestamp / timestamp_ntz / date | each other | `timestamp` (uses the session time zone) |
| anything else that differs | | its string form |

**Value rules that always apply:** `NULL == NULL`, `NaN == NaN`, `-0.0 == 0.0`, maps compare
regardless of entry order, and NULL keys still join to each other.

**Optional rules:** trim, case-insensitive, empty-string-as-NULL, array order, float rounding,
numeric and timestamp tolerances. See [api.md](api.md#compare).

### String mode

`as_strings=True` turns every value into one canonical piece of text, then compares the text.
Use it when types changed in ways casting can't reconcile, e.g. a column that was `string` in
`hive_metastore` is `int` in UC.

| Type | Text form | Example |
|---|---|---|
| integer | digits | `42` → `"42"` |
| decimal | trailing zeros removed | `3.10` → `"3.1"`, `5.00` → `"5"` |
| float/double | whole numbers drop `.0` | `42.0` → `"42"`, `1.5` → `"1.5"` |
| boolean | `true` / `false` | |
| date / timestamp | ISO text in the session time zone | `"2024-01-01 12:00:00"` |
| binary | base64 | |
| array / map / struct | JSON (map entries sorted) | `[1,2]` → `"[1,2]"` |
| string | itself | |

Only columns whose types **differ** between the two sides are converted. When both sides have the
same type, comparing typed values gives the same answer and skips the cost of conversion.
(Fingerprints convert every column, because each side is fingerprinted without seeing the other.)

Then `trim_strings`, `case_insensitive_values` and `empty_string_as_null` apply to the text.
Numeric tolerances don't apply in string mode, because text has no "close enough". Use
`round_floats` to absorb float noise before the conversion.

---

## 2. `compare` with keys

```
 A ─┐ normalize, project           ┌──────────── one aggregation ────────────┐
    ├─▶ keys | narrow cols | 8-byte ─▶ FULL OUTER JOIN ─▶ row counts             │──▶ PASS: done
 B ─┘   hashes of wide cols   on keys (null-safe) │ only-in-A / only-in-B   │
                                                  │ mismatches per column   │
     (concurrently) duplicate-key count per side  │ one example key/column  │──▶ FAIL: fetch real
                                                  └─────────────────────────┘    values for the
                                                                                 differing keys only
```

Step by step:

1. **Project** each side to only the columns being compared, normalized. On Delta or Parquet, Spark reads only those columns from storage.
2. **Hash the wide columns.** Strings, binary, arrays, maps and structs are replaced by `xxhash64(normalized value)`, which is 8 bytes no matter how long the value is. Numbers, dates and timestamps stay as they are (they're already about 8 bytes), and so does any column with a tolerance (tolerances need the real value).
3. **Full outer join** on the keys. This is the one big shuffle, and thanks to step 2 it moves keys plus about 8 bytes per column, not your 2 KB description fields.
4. **One aggregation** over the join computes everything in the report: rows per side, rows on one side only, rows with any difference, each column's mismatch count, and one example key per differing column.
5. **At the same time**, two small jobs count duplicate keys on each side. They read only the key columns.
6. **If it passed:** stop and release the cache. Total cost: one join plus one aggregation.
7. **If it failed:** the differing keys (usually a tiny set) are joined back to the source projections to get **real values**, and the result is cached. Examples, samples, `mismatches`, `side_by_side` and `only_in_a/b` all come from that small cached set. AQE broadcasts it automatically when it's small.

### Keyless (`keys=None`)

Each row becomes a 96-bit fingerprint: `xxhash64` plus `murmur3` over the per-column hashes, in a fixed column order. Only `(hash, +1 or -1)` is shuffled, so each row costs about 16 bytes regardless of width. A `groupBy(hash)` counts copies on each side, and any hash with unequal counts is a difference. Real rows are looked up by hash only for those groups. This catches missing rows, extra rows and changed duplicate counts. It can't say *which column* changed; use keys for that.

### `sample_keys` (fast smoke test)

`sample_keys=0.01` keeps a row when `hash(canonical key) mod 1,000,000 < 10,000`. The hash is
computed from the **canonical** key value, so an `int` key of 5 and a `bigint` key of 5 hash the same.
Both sides keep exactly the **same keys**, which `df.sample()` can't guarantee: it samples each side
independently, so random rows would come up "missing". The filter is applied before the join, so
the shuffle is about 1% of the full run.

---

## 3. Fingerprints

For every row:

```
h(col)   = xxhash64(canonical value)        or a fixed marker for NULL
row_hash = xxhash64([h(col1), h(col2), ...])  columns sorted by name
bucket   = hash(canonical key values) mod n_buckets
```

Then a single `groupBy(bucket)` returns at most `n_buckets` (default 256) small rows to the driver:
rows, `SUM(row_hash)`, and per column `SUM(h(col))` and the null count.

- **Order-independent.** Sums don't care about row order, partitioning or file layout.
- **Overflow-proof.** Sums are taken as `decimal(20,0)`, so they're exact and won't overflow below about 100 billion rows, even with ANSI mode on (the default in Spark 4 and Databricks serverless).
- **Type-independent.** Values are hashed in canonical form, so `int 5`, `bigint 5` and `decimal(10,2) 5.00` hash the same. A plain type change doesn't break the checksum.
- **Positional.** NULLs get a marker instead of being skipped, so `(NULL, "x")` ≠ `("x", NULL)`. The row hash catches values swapped between rows even when every column's checksum still matches.
- **Portable.** The result is a few KB of JSON. Compute it on DBR 13 in workspace A, save it to a Volume, compare it on DBR 16 in workspace B, with zero data movement.

**Drill-down.** Matching buckets prove those rows are identical. `drill_down()` filters both sides to
the differing buckets and runs a full `compare` on only those rows. A 1-row difference in a 1B-row
table means joining about 4M rows (1/256) instead of 1B.

`check_migration` (mode `"fingerprint"`) does this per table: two scans, compare the JSON, and drill
down only when something differs. The drill-down applies your tolerances, so float noise that changes
the hash but is within tolerance still passes.

---

## 4. Cost per call

"Wide" means string, binary or nested columns.

| Call | Source reads | Shuffles | Shuffled per row |
|---|---|---|---|
| `compare(keys)` that passes | each side once (+ key-only read for the duplicate check) | 1 join | keys + narrow cols + 8 B per wide col |
| `compare_queries(a, b, keys)` | same as `compare`: each query once | 1 join | same |
| `compare(keys)` that fails | + one more read to fetch values for differing keys | + join with the (small) diff key set | — |
| `compare(keys, hash_values=False)` | same | 1 join | **full values** |
| `compare(keys, sample_keys=p)` | each side once | 1 join on ~p of rows | same as above × p |
| `compare()` keyless | each side once | 1 groupBy | ~16 B |
| `fingerprint(df)` | once | none (≤256-row aggregate) | — |
| `compare_fingerprints` | none (driver-side dict compare) | — | — |
| `drill_down` | each side once (filtered) | 1 join on bad buckets only | — |
| `check_migration` | 2 fingerprints per table, run in parallel | drill-down only on failure | — |

## Measured

`scripts/bench.py`: 1M rows × 21 columns (6 int, 4 double, 10 strings of about 100 chars), with 10 planted
differences. Laptop, Spark local mode. A cluster is faster in absolute terms, and hash-first should
help *more* there, because shuffles cross the network instead of local disk.

| Strategy | Time |
|---|---|
| keyed, exact values (`hash_values=False`) | 20.5s |
| **keyed, hash-first (default)** | **10.9s** |
| keyed, `as_strings` with 10 drifted columns (numbers stored as text) | 20.7s |
| keyed, `sample_keys=0.01` | 1.8s |
| keyless (row hash) | 3.8s |
| fingerprint both sides + compare | 4.3s |

The 1% sample **passed** here because it happened not to include any of the 10 planted diffs. Sampling
is a smoke test for systematic problems, not proof.

## Caching

A failed `compare` keeps its join cached so `mismatches` and the other detail frames are fast. In
loops, release it with `r.unpersist()` or `with dp.compare(...) as r:`. Results that pass, and
every table inside `check_migration`, release their cache automatically.

## Security notes

dfparity runs inside your Spark session with your permissions. It makes no network calls and reads
no credentials. Query strings and table names you pass are sent to your Spark session as SQL, so
only pass SQL you trust. Fingerprint files hold hashes and counts, never row values. Report tables
saved with `save()` hold up to `sample_size` example values per difference, so protect them like the
source data. See [SECURITY.md](../SECURITY.md).

## Is a hash "really" comparing the data?

A difference goes unnoticed only if two *different* values produce the same 64-bit hash. For any single
differing cell that chance is 2⁻⁶⁴ ≈ 5 × 10⁻²⁰. Even with a billion differing cells, the odds of
missing one are about 1 in 18 billion. Keyless mode uses 96 bits. If you need byte-for-byte proof
anyway, pass `hash_values=False`. Every reported example and every row in `mismatches`,
`side_by_side` and `only_in_*` is the **real value**, never a hash.

## Tuning big tables

1. **Smoke test first:** `compare(..., sample_keys=0.01)`. It takes minutes, and if it fails you already have examples.
2. **Then the full run**, or `check_migration(mode="fingerprint")` across a schema.
3. **Drop columns that are meant to differ** (`ignore_columns=["_ingested_at", "_etl_run_id"]`). They also cost scan and shuffle time.
4. **Push filters down** by passing a filtered DataFrame or a spec like `"SELECT * FROM t WHERE ds >= '2025-01-01'"`.
5. **Use Photon and AQE** (both on by default in DBR). `spark.sql.shuffle.partitions=auto` lets AQE size the join.
6. **Serverless** can't cache. Everything still works, but failure detail recomputes. On very large failing comparisons, a classic cluster is faster.
