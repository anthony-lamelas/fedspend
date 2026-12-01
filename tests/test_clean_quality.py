"""The silver data-quality report: passes on good data, fails on each hard-rule violation."""
import pytest
from pyspark.sql import functions as F

from clean import glue_silver, quality, transform

pytestmark = pytest.mark.spark


@pytest.fixture(scope="module")
def silver(spark, fixtures_dir_module):
    uri = (fixtures_dir_module / "clean").resolve().as_uri()
    raw = glue_silver.read_raw(spark, uri, "contracts", [2024])
    return transform.build_silver(raw, "contracts")


def _checks(report):
    return {c["name"]: c["passed"] for c in report["checks"]}


def test_report_passes_on_clean_fixture_and_counts_dropped_duplicates(silver):
    report = quality.build_report(silver.drop(transform.SOURCE_ROWS_COL), "contracts", {2024: 8}, [2024])
    assert report["passed"], report["checks"]
    assert (report["rows_read"], report["rows_written"], report["duplicates_dropped"]) == (8, 7, 1)
    assert report["recipient_key_sources"] == {"parent_uei": 2, "uei": 2, "duns": 1, "name": 2}


def test_missing_fiscal_year_fails(silver):
    report = quality.build_report(silver, "contracts", {2024: 8}, [2024, 2025])
    assert _checks(report)["all fiscal years present"] is False and not report["passed"]


def test_remaining_duplicate_keys_fail(silver):
    doubled = silver.unionByName(silver.limit(1))
    assert _checks(quality.build_report(doubled, "contracts", {2024: 9}, [2024]))[
        "no duplicate transaction keys"] is False


def test_null_keys_fail(silver):
    broken = silver.withColumn("contract_award_unique_key", F.lit(None).cast("string"))
    report = quality.build_report(broken, "contracts", {2024: 8}, [2024])
    assert _checks(report)["no null award keys"] is False


def test_manifest_mismatch_fails_and_exact_match_passes(silver):
    ok = quality.build_report(silver, "contracts", {2024: 8}, [2024], expected_rows_by_fy={2024: 8})
    bad = quality.build_report(silver, "contracts", {2024: 8}, [2024], expected_rows_by_fy={2024: 9})
    assert _checks(ok)["rows read match ingest manifests"] is True
    assert _checks(bad)["rows read match ingest manifests"] is False
