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


MANIFEST_CHECK = "rows read match ingest manifests"


def _manifest_check(silver, read, expected):
    report = quality.build_report(silver, "contracts", {2024: read}, [2024],
                                  expected_rows_by_fy={2024: expected})
    return _checks(report)[MANIFEST_CHECK]


def test_manifest_exact_match_passes(silver):
    assert _manifest_check(silver, 8, 8) is True


def test_tiny_gap_from_in_field_line_breaks_passes(silver):
    """Regression: FY2007 had 4 records with line breaks in a country-name field (4,112,376 vs 4,112,380)."""
    assert _manifest_check(silver, 4_112_376, 4_112_380) is True


def test_large_gap_fails_like_a_missing_file(silver):
    assert _manifest_check(silver, 3_112_376, 4_112_380) is False


def test_reading_more_rows_than_the_manifest_fails(silver):
    assert _manifest_check(silver, 9, 8) is False
