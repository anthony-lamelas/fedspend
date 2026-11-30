"""Smoke test that the shared `spark` fixture works (runs in CI; skipped locally without Java <= 17)."""
import pytest


@pytest.mark.spark
def test_spark_fixture_runs_a_small_aggregation(spark):
    df = spark.createDataFrame([("a", 1.0), ("a", -0.5), ("b", 2.0)], ["key", "amount"])
    totals = {r["key"]: r["total"] for r in df.groupBy("key").sum("amount").withColumnRenamed(
        "sum(amount)", "total").collect()}
    assert totals == {"a": 0.5, "b": 2.0}
