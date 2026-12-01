"""Gold reconciliation checks pass on correct tables and fail on broken ones."""
import datetime as dt

import pytest
from pyspark.sql import functions as F

from gold import glue_gold, quality, transform

pytestmark = pytest.mark.spark


@pytest.fixture(scope="module")
def txn(spark):
    rows = [("2024", "contract", "A", 100), ("2024", "contract", "B", 50), ("2025", "grant", "C", 25)]
    df = spark.createDataFrame(rows, "fy string, category string, award_key string, amount int")
    return (df.select(F.col("fy").cast("int").alias("fy"), "category", "award_key",
                      F.col("amount").cast("decimal(23,2)").alias("federal_action_obligation")))


def _names(checks):
    return {c["name"]: c["passed"] for c in checks}


def test_summary_reconciles_when_totals_match(txn):
    summary = txn.groupBy("fy", "category").agg(F.sum("federal_action_obligation").alias("obligations"))
    assert all(_names(quality.check_summary("agency_fy", summary, txn)).values())


def test_summary_fails_when_a_total_drifts(txn):
    summary = (txn.groupBy("fy", "category").agg(F.sum("federal_action_obligation").alias("obligations"))
               .withColumn("obligations", F.col("obligations") + F.when(F.col("fy") == 2025, 1).otherwise(0)))
    checks = _names(quality.check_summary("agency_fy", summary, txn))
    assert checks["agency_fy: obligations reconcile with silver by fy/category"] is False


def test_award_rollup_fails_when_an_award_is_missing(txn):
    awards = txn.groupBy("award_key").agg(F.sum("federal_action_obligation").alias("total_obligation"))
    ok = _names(quality.check_award_rollup("x", awards, txn, "award_key"))
    bad = _names(quality.check_award_rollup("x", awards.filter("award_key != 'C'"), txn, "award_key"))
    assert all(ok.values()) and not any(bad.values())


def test_cpi_check_requires_twelve_months_for_every_fiscal_year(spark):
    full = [(dt.date(y if m < 10 else y - 1, m, 1), 100.0) for y in range(2007, 2027) for m in range(1, 13)]
    cpi = transform.cpi_fy(spark.createDataFrame(full, "date date, cpi double"))
    assert all(_names(quality.check_cpi(cpi)).values())
    gap = transform.cpi_fy(spark.createDataFrame(full[:-1], "date date, cpi double"))
    assert not any(_names(quality.check_cpi(gap)).values())


def test_parse_tables():
    assert glue_gold.parse_tables("all") == glue_gold.ALL_TABLES
    assert glue_gold.parse_tables("cpi_fy, agency_fy") == ["cpi_fy", "agency_fy"]
    with pytest.raises(SystemExit):
        glue_gold.parse_tables("nope")
