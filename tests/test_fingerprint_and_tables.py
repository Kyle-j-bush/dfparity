from decimal import Decimal

import dfparity as dp
from dfparity.tables import _TS, _VERSION


def _df(spark, n=1000, bump=None):
    rows = [(i, f"name{i}", Decimal(i) / 100, i % 7) for i in range(n)]
    if bump is not None:
        i, *_ = rows[bump]
        rows[bump] = (i, f"name{i}", Decimal(i) / 100 + 1, i % 7)
    return spark.createDataFrame(rows, "id int, name string, amt decimal(12,2), grp int")


def test_fingerprint_ignores_order_and_physical_types(spark):
    a = _df(spark)
    b = a.selectExpr("cast(grp as bigint) grp", "cast(amt as decimal(20,4)) amt", "name",
                     "cast(id as bigint) id").orderBy("name")
    fa, fb = dp.fingerprint(a, "id", name="a"), dp.fingerprint(b, "id", name="b")
    d = dp.compare_fingerprints(fa, fb)
    assert d.passed, d.summary()
    assert d.type_changes  # reported, not failed
    assert fa.rows == 1000 and len(fa.buckets) > 100


def test_fingerprint_json_roundtrip(spark, tmp_path):
    fa = dp.fingerprint(_df(spark), "id", name="a")
    p = fa.save(str(tmp_path / "fp.json"))
    fb = dp.Fingerprint.load(p)
    assert fb == fa
    assert dp.compare_fingerprints(fa, fb).passed


def test_fingerprint_detects_and_drills_down(spark):
    a, b = _df(spark), _df(spark, bump=500)
    d = dp.compare_fingerprints(dp.fingerprint(a, "id", name="a"), dp.fingerprint(b, "id", name="b"))
    assert not d.passed
    assert d.columns_differ == ["amt"]
    assert len(d.buckets_differ) == 1 and d.bucket_rows_differ < 20
    r = d.drill_down(a, b)
    assert r.rows_a < 20  # only one bucket was scanned/joined
    assert r.column_mismatches["amt"] == 1
    assert r.column_examples["amt"]["key"] == '{"id":500}'


def test_row_checksum_catches_swapped_values(spark):
    a = spark.createDataFrame([(1, "x"), (2, "y")], "id int, v string")
    b = spark.createDataFrame([(1, "y"), (2, "x")], "id int, v string")
    d = dp.compare_fingerprints(dp.fingerprint(a), dp.fingerprint(b))
    assert d.columns_differ == []  # same multiset per column...
    assert not d.passed  # ...but rows differ


def test_null_position_matters(spark):
    a = spark.createDataFrame([(None, "x")], "c1 string, c2 string")
    b = spark.createDataFrame([("x", None)], "c1 string, c2 string")
    assert not dp.compare_fingerprints(dp.fingerprint(a), dp.fingerprint(b)).passed


def test_empty(spark):
    e = spark.createDataFrame([], "id int, v string")
    assert dp.compare_fingerprints(dp.fingerprint(e, "id"), dp.fingerprint(e, "id")).passed
    assert dp.compare(e, e, "id").passed


def test_spec_parsing():
    assert _VERSION.match("main.s.t@v12")["v"] == "12"
    assert _TS.match("main.s.t@2025-01-31 12:00:00")["ts"] == "2025-01-31 12:00:00"
    assert _VERSION.match("main.s.t") is None


def test_check_migration(spark):
    spark.sql("CREATE DATABASE IF NOT EXISTS legacy")
    spark.sql("CREATE DATABASE IF NOT EXISTS uc")
    _df(spark).write.mode("overwrite").saveAsTable("legacy.orders")
    _df(spark).write.mode("overwrite").saveAsTable("uc.orders")
    _df(spark).write.mode("overwrite").saveAsTable("legacy.customers")
    _df(spark, bump=3).write.mode("overwrite").saveAsTable("uc.customers_v2")
    _df(spark).write.mode("overwrite").saveAsTable("legacy.forgotten")
    _df(spark).write.mode("overwrite").saveAsTable("uc.brand_new")

    rep = dp.check_migration("legacy", "uc", keys=["id"], name_map={"customers": "customers_v2"}, max_workers=3)
    status = {c.source.split(".")[-1].strip("`"): c.status for c in rep.checks}
    assert status == {"orders": "PASS", "customers": "FAIL", "forgotten": "MISSING"}, rep.summary()
    assert rep["customers"].result.column_mismatches["amt"] == 1  # drilled down
    assert rep.extra_in_target == ["brand_new"]
    assert not rep.passed and "customers" in rep.to_html()
    assert rep.to_df().count() == 3

    # a tolerance makes the drill-down pass even though hashes differ
    rep2 = dp.check_migration("legacy", "uc", ["customers"], keys=["id"], abs_tol=2,
                              name_map={"customers": "customers_v2"})
    assert rep2.passed, rep2.summary()

    full = dp.check_migration("legacy", "uc", ["orders"], mode="compare", keys={"orders": ["id"]})
    assert full.passed


def test_compare_queries(spark):
    spark.sql("CREATE DATABASE IF NOT EXISTS legacy")
    _df(spark).write.mode("overwrite").saveAsTable("legacy.orders")
    a = "SELECT id, upper(name) AS name, amt FROM legacy.orders"
    b = "WITH x AS (SELECT id, upper(name) AS name, amt FROM legacy.orders WHERE id != 3) SELECT * FROM x"
    r = dp.compare_queries(a, b, keys="id", name_a="old logic", name_b="new logic")
    assert r.only_in_a_count == 1 and r.mismatched_rows == 0
    assert r.name_b == "new logic"

    r2 = dp.compare_queries(a, a)                       # no keys: multiset, identical
    assert r2.passed and r2.mode == "keyless"
    assert r2.name_a.startswith("SELECT id, upper(name)")

    r3 = dp.compare_queries("SELECT id, name, amt FROM legacy.orders",
                            "SELECT * FROM legacy.orders WHERE MOD(id, 2) = 0", keys="auto")
    assert r3.keys == ["id"] and r3.only_in_a_count == 500, r3.summary()

    r4 = dp.compare_queries(a, a.replace("upper(name)", "lower(name)"), keys="id")
    assert r4.passed is False
    assert {k: v for k, v in r4.column_mismatches.items() if v} == {"name": 1000}


def test_compare_tables_with_query(spark):
    spark.sql("CREATE DATABASE IF NOT EXISTS legacy")
    _df(spark).write.mode("overwrite").saveAsTable("legacy.q")
    r = dp.compare_tables("legacy.q", "SELECT * FROM legacy.q WHERE id < 990", "id")
    assert r.only_in_a_count == 10
