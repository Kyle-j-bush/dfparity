# Changelog

## Unreleased

- Clear error message when pyspark is missing.
- Dev lockfile pinned to patched pytest and pyarrow.

## 0.1.0 (2026-12-19)

First public release.

- `compare(a, b, keys)` value-by-value comparison: keyed (hash-first join) or keyless (row-hash multiset), with per-column counts, real-value examples and lazy detail DataFrames.
- Migration-aware normalization: type reconciliation, tolerances, string/array/map options, and `as_strings` text-mode comparison.
- `sample_keys` for key-consistent sampling on huge tables.
- `fingerprint` / `compare_fingerprints` / `drill_down` for cross-runtime and cross-workspace checks without moving data.
- `compare_tables` (Delta time travel, SQL, metadata diff), `compare_queries`, and `check_migration` for whole schemas.
- `infer_keys` for tables without a declared key.
- Works on classic Spark and Spark Connect (Unity Catalog shared / serverless compute).
