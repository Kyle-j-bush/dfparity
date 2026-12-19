"""String-mode comparison, hash-first shuffles, and key-consistent sampling."""

from decimal import Decimal

import dfparity as dp


def test_as_strings_equates_types(spark):
    a = spark.createDataFrame(
        [(1, "42", 1.0, Decimal("3.10"), True)], "id int, code string, qty double, price decimal(10,2), ok boolean")
    b = spark.createDataFrame(
        [("1", 42, 1, "3.1", "true")], "id string, code int, qty int, price string, ok string")
    assert not dp.compare(a, b, "id").passed          # typed: "42" vs 42 can't be compared
    r = dp.compare(a, b, "id", as_strings=True)        # text: all equal
    assert r.passed, r.summary()
    assert set(r.hashed_columns) == {"code", "qty", "price", "ok"}


def test_as_strings_still_finds_real_diffs(spark):
    a = spark.createDataFrame([(1, "abc"), (2, "x")], "id int, v string")
    b = spark.createDataFrame([(1, "abd"), (2, "x")], "id bigint, v string")
    r = dp.compare(a, b, "id", as_strings=True)
    assert r.column_mismatches == {"v": 1}
    assert r.column_examples["v"] == {"key": '{"id":"1"}', "a": "abc", "b": "abd"}


def test_hashed_strings_report_real_values(spark):
    long_a = "x" * 5000
    a = spark.createDataFrame([(1, long_a, [1, 2]), (2, "same", [3])], "id int, blob string, arr array<int>")
    b = spark.createDataFrame([(1, long_a + "!", [1, 2]), (2, "same", [4])], "id int, blob string, arr array<int>")
    r = dp.compare(a, b, "id")
    assert r.hashed_columns == ["blob", "arr"]
    assert r.column_mismatches == {"blob": 1, "arr": 1}
    assert r.column_examples["blob"]["b"].endswith("!")   # real value, not a hash
    rows = {(x["id"], x["column"]): x for x in r.mismatches.collect()}
    assert rows[(2, "arr")]["a_value"] == "[3]" and rows[(2, "arr")]["b_value"] == "[4]"
    assert r.side_by_side.count() == 2
    exact = dp.compare(a, b, "id", hash_values=False)
    assert exact.hashed_columns == [] and exact.column_mismatches == r.column_mismatches


def test_hashed_only_in_side_frames_have_values(spark):
    a = spark.createDataFrame([(1, "a"), (2, "b")], "id int, v string")
    b = spark.createDataFrame([(1, "a")], "id int, v string")
    r = dp.compare(a, b, "id")
    assert [x.asDict() for x in r.only_in_a.collect()] == [{"id": 2, "v": "b"}]


def test_sample_keys_picks_same_keys_both_sides(spark):
    a = spark.range(20000).selectExpr("cast(id as int) id", "cast(id as string) v")
    b = spark.range(20000).selectExpr("id", "cast(id as string) v")  # bigint key: must still align
    r = dp.compare(a, b, "id", sample_keys=0.05)
    assert r.passed, r.summary()
    assert 500 < r.rows_a < 1500 and r.rows_a == r.rows_b
    bad = b.selectExpr("id", "if(id % 2 = 0, 'X', v) v")
    r2 = dp.compare(a, bad, "id", sample_keys=0.05)
    assert r2.only_in_a_count == 0 and r2.mismatched_rows > 0


def test_keyless_hash_diff_values(spark):
    a = spark.createDataFrame([(1, "a"), (1, "a"), (2, "b")], "x int, y string")
    b = spark.createDataFrame([(1, "a"), (3, "c")], "x int, y string")
    r = dp.compare(a, b)
    assert (r.only_in_a_count, r.only_in_b_count) == (2, 1)
    got = {(x["x"], x["y"], x["extra_copies"]) for x in r.only_in_a.collect()}
    assert got == {(1, "a", 1), (2, "b", 1)}


def test_fingerprint_as_strings(spark):
    a = spark.createDataFrame([(1, "42")], "id int, code string")
    b = spark.createDataFrame([(1, 42)], "id bigint, code int")
    assert dp.compare_fingerprints(dp.fingerprint(a, "id", as_strings=True),
                                   dp.fingerprint(b, "id", as_strings=True)).passed
