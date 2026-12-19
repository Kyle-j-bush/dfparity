from decimal import Decimal

import pytest

import dfparity as dp


@pytest.fixture
def base(spark):
    return spark.createDataFrame(
        [(1, "alice", 10.0, "x"), (2, "bob", 20.0, "y"), (3, "carol", 30.0, None)],
        "id int, name string, amount double, tag string",
    )


def test_identical_passes(spark, base):
    r = dp.compare(base, base, "id")
    assert r.passed, r.summary()
    assert (r.rows_a, r.rows_b, r.matched_rows, r.mismatched_rows) == (3, 3, 3, 0)
    assert r.match_rate == 1.0
    assert "PASS" in r.to_html()


def test_value_diff_located(spark, base):
    b = spark.createDataFrame(
        [(1, "alice", 10.0, "x"), (2, "BOB", 20.0, "y"), (3, "carol", 31.0, "z")],
        "id int, name string, amount double, tag string",
    )
    r = dp.compare(base, b, "id", name_a="old", name_b="new")
    assert not r.passed
    assert r.mismatched_rows == 2
    assert r.column_mismatches == {"name": 1, "amount": 1, "tag": 1}
    assert r.column_examples["name"] == {"key": '{"id":2}', "a": "bob", "b": "BOB"}
    m = {(x["id"], x["column"]) for x in r.mismatches.collect()}
    assert m == {(2, "name"), (3, "amount"), (3, "tag")}  # null vs 'z' counts
    assert r.side_by_side.count() == 2
    with pytest.raises(AssertionError):
        r.assert_ok()


def test_missing_extra_and_duplicate_rows(spark, base):
    b = spark.createDataFrame(
        [(1, "alice", 10.0, "x"), (4, "dan", 40.0, "w"), (4, "dan", 40.0, "w")],
        "id int, name string, amount double, tag string",
    )
    r = dp.compare(base, b, "id")
    assert r.only_in_a_count == 2 and r.only_in_b_count == 2
    assert r.duplicate_keys_b == 1
    assert sorted(x["id"] for x in r.only_in_a.collect()) == [2, 3]
    assert r.rows_b == 3


def test_tolerances(spark, base):
    b = base.selectExpr("id", "name", "amount + 0.001 as amount", "tag")
    assert not dp.compare(base, b, "id").passed
    assert dp.compare(base, b, "id", abs_tol=0.01).passed
    assert dp.compare(base, b, "id", tolerances={"amount": dp.Tolerance(rel=1e-3)}).passed


def test_type_widening_is_warning_not_failure(spark):
    a = spark.createDataFrame([(1, Decimal("1.50"), 7)], "id int, price decimal(10,2), qty int")
    b = spark.createDataFrame([(1, Decimal("1.500"), 7)], "id bigint, price decimal(18,3), qty bigint")
    r = dp.compare(a, b, "id")
    assert r.passed, r.summary()
    assert len(r.schema.type_changes) == 3 and r.warnings
    assert not dp.compare(a, b, "id", strict_schema=True).passed


def test_schema_columns_and_mapping(spark, base):
    b = base.withColumnRenamed("name", "full_name").withColumnRenamed("ID", "Id").drop("tag")
    r = dp.compare(base, b, "id")
    assert r.schema.only_in_a == ["name", "tag"] and r.schema.only_in_b == ["full_name"]
    assert not r.passed
    r2 = dp.compare(base, b, "id", column_map={"name": "full_name"}, ignore_columns=["tag"])
    assert r2.passed, r2.summary()


def test_string_normalization(spark):
    a = spark.createDataFrame([(1, "Hello "), (2, "")], "id int, s string")
    b = spark.createDataFrame([(1, "hello"), (2, None)], "id int, s string")
    assert not dp.compare(a, b, "id").passed
    assert dp.compare(a, b, "id", trim_strings=True, case_insensitive_values=True,
                      empty_string_as_null=True).passed


def test_timestamps_ntz_and_tolerance(spark):
    # SQL literals: python datetimes get shifted by the local TZ for `timestamp` only
    a = spark.sql("select 1 id, timestamp'2024-01-01 12:00:00' ts")
    b = spark.sql("select 1 id, timestamp_ntz'2024-01-01 12:00:01' ts")
    assert not dp.compare(a, b, "id").passed
    assert dp.compare(a, b, "id", timestamp_tol_seconds=2).passed


def test_complex_types(spark):
    a = spark.createDataFrame([(1, {"a": 1, "b": 2}, [1, 2, 3])], "id int, m map<string,int>, arr array<int>")
    b = spark.createDataFrame([(1, {"b": 2, "a": 1}, [3, 2, 1])], "id int, m map<string,int>, arr array<int>")
    r = dp.compare(a, b, "id")
    assert r.column_mismatches == {"m": 0, "arr": 1}
    assert dp.compare(a, b, "id", ignore_array_order=True).passed


def test_null_keys_and_nan(spark):
    a = spark.createDataFrame([(None, float("nan")), (1, -0.0)], "id int, v double")
    b = spark.createDataFrame([(None, float("nan")), (1, 0.0)], "id int, v double")
    assert dp.compare(a, b, "id").passed


def test_keyless_multiset(spark, base):
    b = base.union(base.limit(1)).filter("id != 3")
    r = dp.compare(base, b)
    assert r.mode == "keyless"
    assert (r.only_in_a_count, r.only_in_b_count) == (1, 1)
    assert r.only_in_b.collect()[0]["extra_copies"] == 1
    assert dp.compare(base, base.orderBy("amount")).passed


def test_auto_keys(spark):
    df = spark.createDataFrame([(i % 3, i, f"v{i}") for i in range(30)], "grp int, order_id int, v string")
    assert dp.infer_keys(df) == ["order_id"]
    df2 = spark.createDataFrame([(i % 3, i // 3, 1.0) for i in range(30)], "a int, b int, x double")
    assert sorted(dp.infer_keys(df2)) == ["a", "b"]
    assert dp.compare(df, df, "auto").keys == ["order_id"]


def test_json_roundtrip(spark, base):
    import json

    d = json.loads(dp.compare(base, base, "id").to_json())
    assert d["status"] == "PASS" and d["rows_a"] == 3
