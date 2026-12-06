"""Silver transformations on hand-written raw rows (tests/fixtures/clean/raw/...)."""
import datetime as dt
from decimal import Decimal

import pytest

from clean import glue_silver, transform

pytestmark = pytest.mark.spark


@pytest.fixture(scope="module")
def raw_uri(fixtures_dir_module):
    return (fixtures_dir_module / "clean").resolve().as_uri()


@pytest.fixture(scope="module")
def contracts(spark, raw_uri):
    raw = glue_silver.read_raw(spark, raw_uri, "contracts", [2024])
    rows = transform.build_silver(raw, "contracts").collect()
    return {r["contract_transaction_unique_key"]: r for r in rows}


# ---------------------------------------------------------------- reading
def test_multiline_quoted_description_stays_one_record(spark, raw_uri):
    raw = glue_silver.read_raw(spark, raw_uri, "contracts", [2024])
    assert raw.count() == 8  # 9 physical lines after the header, 8 records
    desc = raw.filter("contract_transaction_unique_key = 'T3'").first()["transaction_description"]
    assert desc == 'LAPTOPS' + chr(10) + 'AND "DOCKING" STATIONS'


def test_fiscal_year_comes_from_the_folder_name(contracts):
    assert {r["fy"] for r in contracts.values()} == {2024}


# ---------------------------------------------------------------- types
def test_money_is_exact_decimal_and_blank_amounts_become_null(contracts):
    assert contracts["T1"]["federal_action_obligation"] == Decimal("1000.50")
    assert contracts["T7"]["federal_action_obligation"] is None


def test_dates_and_timestamps_parse_and_bad_values_become_null(contracts):
    assert contracts["T1"]["action_date"] == dt.date(2023, 10, 1)
    assert contracts["T2"]["last_modified_date"] == dt.datetime(2024, 1, 16, 9, 30, 0, 123456)
    assert contracts["T7"]["action_date"] is None
    assert contracts["T7"]["last_modified_date"] is None


def test_impossible_year_dates_become_null(contracts):
    """Regression: a year-0201 typo stopped the full Glue build at the Parquet write."""
    assert contracts["T4"]["action_date"] is None
    assert contracts["T4"]["last_modified_date"] is None
    assert contracts["T4"]["federal_action_obligation"] is not None  # the rest of the row is kept


def test_dates_with_a_time_part_keep_just_the_date(contracts):
    """Regression: '2024-03-01 00:00:00' in a date column failed the first Glue run."""
    assert contracts["T3"]["action_date"] == dt.date(2024, 3, 1)


def test_booleans_and_integers_are_typed(contracts):
    assert contracts["T1"]["small_disadvantaged_business"] is True
    assert contracts["T3"]["small_disadvantaged_business"] is False
    assert contracts["T5"]["small_disadvantaged_business"] is None
    assert contracts["T3"]["number_of_offers_received"] == 3


def test_hyphenated_raw_names_become_athena_safe(contracts):
    assert "obligated_amount_from_covid_19_supplementals_for_overall_award" in contracts["T1"].asDict()


def test_columns_missing_from_the_file_are_null_not_errors(contracts):
    assert contracts["T1"]["naics_code"] is None  # not in the fixture file


# ---------------------------------------------------------------- de-duplication
def test_dedupes_repeated_transaction_keys_keeping_the_newest_version(contracts):
    assert contracts["T2"]["federal_action_obligation"] == Decimal("-250.00")
    assert contracts["T2"]["transaction_description"] == "PARTIAL TERMINATION"
    assert contracts["T2"][transform.SOURCE_ROWS_COL] == 2
    assert len(contracts) == 7  # 8 raw rows, one duplicate dropped


# ---------------------------------------------------------------- flags
def test_october_action_in_fy_folder_is_not_a_mismatch(contracts):
    assert contracts["T1"]["fy_mismatch"] is False  # Oct 2023 is FY2024


def test_fiscal_year_column_disagreeing_with_folder_is_flagged(contracts):
    assert contracts["T7"]["fy_mismatch"] is True


def test_negative_obligation_is_a_deobligation(contracts):
    assert contracts["T2"]["is_deobligation"] is True
    assert contracts["T1"]["is_deobligation"] is False
    assert contracts["T7"]["is_deobligation"] is False  # unknown amount is not a deobligation


def test_contract_flags(contracts):
    assert contracts["T1"]["is_base_award"] is True and contracts["T2"]["is_base_award"] is False
    assert contracts["T2"]["is_terminated"] is True and contracts["T1"]["is_terminated"] is False
    assert contracts["T3"]["is_idv_order"] is True and contracts["T1"]["is_idv_order"] is False
    assert contracts["T1"]["is_single_bid"] is True and contracts["T3"]["is_single_bid"] is False
    assert contracts["T1"]["is_small_business"] is True and contracts["T4"]["is_small_business"] is False


def test_contract_place_state_is_uppercased(contracts):
    assert contracts["T1"]["place_state_code"] == "VA"


# ---------------------------------------------------------------- recipient key
def test_recipient_key_prefers_parent_uei_then_uei_then_duns(contracts):
    def key(t):
        return contracts[t]["recipient_key"], contracts[t]["recipient_key_source"]

    assert key("T1") == ("P1", "parent_uei")
    assert key("T3") == ("U3", "uei")
    assert key("T4") == ("123456789", "duns")


def test_company_name_variants_share_one_key_when_no_ids_exist(contracts):
    assert contracts["T5"]["recipient_key"] == contracts["T6"]["recipient_key"] == "ACME WIDGETS"
    assert contracts["T5"]["recipient_key_source"] == "name"


# ---------------------------------------------------------------- reference tables
def test_reference_casting_pads_fips_and_types_numbers(spark):
    cols = ["state_fips", "state_code", "state_name", "year", "population", "source_vintage"]
    raw = spark.createDataFrame([("6", "CA", "California", "2024", "39431263", "Vintage 2025")], cols)
    row = transform.cast_reference(raw, "state_population").first()
    assert row["state_fips"] == "06" and row["year"] == 2024 and row["population"] == 39431263
