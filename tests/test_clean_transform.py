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


@pytest.fixture(scope="module")
def assistance(spark, raw_uri):
    raw = glue_silver.read_raw(spark, raw_uri, "assistance", [2024])
    rows = transform.build_silver(raw, "assistance").collect()
    return {r["assistance_transaction_unique_key"]: r for r in rows}


# ---------------------------------------------------------------- reading
def test_multiline_quoted_description_stays_one_record(spark, raw_uri):
    raw = glue_silver.read_raw(spark, raw_uri, "assistance", [2024])
    assert raw.count() == 4  # 5 physical lines after the header, 4 records
    desc = raw.filter("assistance_transaction_unique_key = 'G1'").first()["transaction_description"]
    assert desc == 'Research on soil\nhealth, phase "two"'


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


# ---------------------------------------------------------------- assistance
def test_assistance_type_flags(assistance):
    g1, g2, g3, g4 = (assistance[k] for k in ("G1", "G2", "G3", "G4"))
    assert g1["is_grant"] and not g1["is_benefit_payment"]
    assert g2["is_benefit_payment"] and g2["is_aggregate_record"]
    assert g3["is_loan"] and g3["face_value_of_loan"] == Decimal("50000.00")
    assert g4["is_insurance"]


def test_assistance_corrections_and_deletions_are_flagged_not_dropped(assistance):
    assert assistance["G3"]["is_correction"] is True and assistance["G3"]["is_deletion"] is False
    assert assistance["G4"]["is_deletion"] is True
    assert len(assistance) == 4


def test_assistance_new_awards_are_base_awards(assistance):
    assert assistance["G1"]["is_base_award"] is True
    assert assistance["G3"]["is_base_award"] is False


def test_assistance_place_state_derived_from_unpadded_fips(assistance):
    assert {k: r["place_state_code"] for k, r in assistance.items()} == {
        "G1": "CA", "G2": "VA", "G3": "PR", "G4": "GU"}


# ---------------------------------------------------------------- reference tables
def test_reference_casting_pads_fips_and_types_numbers(spark):
    cols = ["state_fips", "state_code", "state_name", "year", "population", "source_vintage"]
    raw = spark.createDataFrame([("6", "CA", "California", "2024", "39431263", "Vintage 2025")], cols)
    row = transform.cast_reference(raw, "state_population").first()
    assert row["state_fips"] == "06" and row["year"] == 2024 and row["population"] == 39431263


def test_reference_csv_keeps_multi_line_program_descriptions_whole(spark, fixtures_dir_module):
    """Regression: 2,856 Assistance Listings became 2,872 rows when line breaks split records."""
    path = (fixtures_dir_module / "clean" / "reference" / "assistance_listings.csv").resolve().as_uri()
    df = transform.cast_reference(glue_silver.read_reference_csv(spark, path), "assistance_listings")
    rows = {r["program_number"]: r for r in df.collect()}
    assert len(rows) == 3
    assert rows["93.243"]["types_of_assistance"] == "Project Grants;\nCooperative Agreements"
