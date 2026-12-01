"""Gold transformations on hand-built silver rows with answers worked out by hand."""
import datetime as dt
import re
from decimal import Decimal as D

import pytest
from pyspark.sql import functions as F

from gold import transform

pytestmark = pytest.mark.spark

CONTRACT_SCHEMA = ", ".join([
    "contract_transaction_unique_key string", "contract_award_unique_key string", "award_id_piid string",
    "parent_award_id_piid string", "awarding_agency_code string", "awarding_agency_name string",
    "awarding_sub_agency_name string", "recipient_key string", "recipient_name string",
    "recipient_parent_name string", "naics_code string", "naics_description string",
    "product_or_service_code string", "award_type string", "is_idv_order boolean",
    "extent_competed_code string",
    "extent_competed string", "number_of_offers_received int", "type_of_set_aside string",
    "type_of_contract_pricing string", "is_small_business boolean", "place_state_code string",
    "action_date date", "last_modified_date timestamp", "fy int", "is_base_award boolean",
    "base_and_all_options_value decimal(23,2)", "potential_total_value_of_award decimal(23,2)",
    "federal_action_obligation decimal(23,2)", "action_type string", "is_deobligation boolean",
    "is_terminated boolean"])

ASSISTANCE_SCHEMA = ", ".join([
    "assistance_transaction_unique_key string", "assistance_award_unique_key string", "award_id_fain string",
    "awarding_agency_code string", "awarding_agency_name string", "cfda_number string", "cfda_title string",
    "assistance_type_code string", "is_grant boolean", "is_loan boolean", "is_benefit_payment boolean",
    "is_insurance boolean", "is_aggregate_record boolean", "recipient_key string", "recipient_name string",
    "business_types_description string", "place_state_code string", "action_date date",
    "last_modified_date timestamp", "fy int", "is_base_award boolean",
    "federal_action_obligation decimal(23,2)",
    "is_deobligation boolean", "face_value_of_loan decimal(23,2)"])

CONTRACT_DEFAULTS = dict(
    award_id_piid="PIID", parent_award_id_piid=None, awarding_agency_code="097",
    awarding_agency_name="Department of Defense", awarding_sub_agency_name="Army", recipient_parent_name=None,
    naics_description="SILVER DESC", product_or_service_code="1510", award_type="DEFINITIVE CONTRACT",
    is_idv_order=False, extent_competed_code="A", extent_competed="FULL AND OPEN COMPETITION",
    number_of_offers_received=None, type_of_set_aside=None, type_of_contract_pricing="FIRM FIXED PRICE",
    is_small_business=False, place_state_code="VA", base_and_all_options_value=D("0"),
    potential_total_value_of_award=None, action_type=None, is_deobligation=False, is_terminated=False)


def _contract(key, award, date, fy, obligation, **kw):
    row = {**CONTRACT_DEFAULTS, **kw, "contract_transaction_unique_key": key,
           "contract_award_unique_key": award, "action_date": date, "fy": fy,
           "federal_action_obligation": D(obligation),
           "last_modified_date": dt.datetime.combine(date, dt.time())}
    row.setdefault("is_base_award", False)
    return row


def _rows(schema, dicts):
    # split on commas that are not inside parentheses, e.g. "decimal(23,2)"
    names = [c.strip().split(" ")[0] for c in re.split(r",(?![^(]*\))", schema)]
    return [tuple(d.get(n) for n in names) for d in dicts]


@pytest.fixture(scope="module")
def cpi(spark):
    """Constant CPI within each fiscal year: FY2026=300, FY2025=290, FY2024=250, FY2007=200, others 260."""
    values = {2026: 300.0, 2025: 290.0, 2024: 250.0, 2007: 200.0}
    rows = []
    for fy in range(2007, 2027):
        for i in range(12):
            month = (9 + i) % 12 + 1
            year = fy - 1 if month >= 10 else fy
            rows.append((dt.date(year, month, 1), values.get(fy, 260.0)))
    return transform.cpi_fy(spark.createDataFrame(rows, "date date, cpi double"))


@pytest.fixture(scope="module")
def contracts(spark):
    rows = [
        # Award A: base (Oct 2023 = FY2024), option, change order, then a partial termination in FY2025
        _contract("A1", "CONT_AWD_A", dt.date(2023, 10, 15), 2024, "1000.00", is_base_award=True,
                  recipient_key="P1", recipient_name="LOCKHEED", naics_code="336411",
                  base_and_all_options_value=D("5000.00"), number_of_offers_received=1),
        _contract("A2", "CONT_AWD_A", dt.date(2024, 2, 1), 2024, "500.00", action_type="EXERCISE AN OPTION",
                  recipient_key="P1", recipient_name="LOCKHEED", naics_code="336411"),
        _contract("A3", "CONT_AWD_A", dt.date(2024, 6, 1), 2024, "300.00", action_type="CHANGE ORDER",
                  recipient_key="P1", recipient_name="LOCKHEED", naics_code="336411",
                  base_and_all_options_value=D("1000.00")),
        _contract("A4", "CONT_AWD_A", dt.date(2025, 1, 10), 2025, "-200.00",
                  action_type="TERMINATE FOR CONVENIENCE (COMPLETE OR PARTIAL)", is_terminated=True,
                  is_deobligation=True, recipient_key="P1", recipient_name="LOCKHEED MARTIN",
                  naics_code="336411", potential_total_value_of_award=D("6000.00")),
        # Award B: an umbrella vehicle whose base predates FY2007 (only a modification is in the data)
        _contract("B1", "CONT_IDV_B", dt.date(2007, 3, 1), 2007, "50.00", recipient_key="P3",
                  recipient_name="OLD VENDOR", naics_code="541330",
                  potential_total_value_of_award=D("999.00")),
        # Award C: second aircraft vendor, same FY2024 dollars as A -> 50/50 market; last week of September
        _contract("C1", "CONT_AWD_C", dt.date(2024, 9, 28), 2024, "1800.00", is_base_award=True,
                  recipient_key="P2", recipient_name="BOEING", naics_code="336411",
                  awarding_agency_code="057", awarding_agency_name="Department of the Air Force"),
        # Award D: only vendor in its industry in FY2024
        _contract("D1", "CONT_AWD_D", dt.date(2024, 5, 1), 2024, "400.00", is_base_award=True,
                  recipient_key="P4", recipient_name="ENGINEERS INC", naics_code="541330"),
        # Award E: FY2026 work in California (population falls back to 2025)
        _contract("E1", "CONT_AWD_E", dt.date(2026, 1, 5), 2026, "300.00", is_base_award=True,
                  recipient_key="P5", recipient_name="WEST CO", naics_code="541330", place_state_code="CA"),
    ]
    return spark.createDataFrame(_rows(CONTRACT_SCHEMA, rows), CONTRACT_SCHEMA)


@pytest.fixture(scope="module")
def assistance(spark):
    def row(key, award, date, fy, obligation, **kw):
        base = dict(award_id_fain="FAIN", awarding_agency_code="012",
                    awarding_agency_name="Department of Agriculture", cfda_number="10.001",
                    cfda_title="PROGRAM",
                    assistance_type_code="04", is_grant=False, is_loan=False, is_benefit_payment=False,
                    is_insurance=False, is_aggregate_record=False, recipient_key="R1",
                    recipient_name="STATE UNIVERSITY", business_types_description="HIGHER ED",
                    place_state_code="CA", is_base_award=False, is_deobligation=False,
                    face_value_of_loan=None)
        return {**base, **kw, "assistance_transaction_unique_key": key, "assistance_award_unique_key": award,
                "action_date": date, "fy": fy, "federal_action_obligation": D(obligation),
                "last_modified_date": dt.datetime.combine(date, dt.time())}

    rows = [
        row("G1", "GA1", dt.date(2024, 1, 5), 2024, "100.00", is_grant=True, is_base_award=True),
        row("G2", "GA1", dt.date(2025, 2, 5), 2025, "50.00", is_grant=True),
        row("G3", "GA3", dt.date(2024, 3, 1), 2024, "1000.00", assistance_type_code="10",
            is_benefit_payment=True, is_aggregate_record=True, recipient_key="MULTIPLE RECIPIENTS",
            recipient_name="MULTIPLE RECIPIENTS", place_state_code="VA"),
        row("G4", "GA4", dt.date(2024, 4, 1), 2024, "0.00", assistance_type_code="08", is_loan=True,
            is_base_award=True, face_value_of_loan=D("50000.00"), recipient_key="R4",
            recipient_name="FARM CO"),
    ]
    return spark.createDataFrame(_rows(ASSISTANCE_SCHEMA, rows), ASSISTANCE_SCHEMA)


@pytest.fixture(scope="module")
def txn(contracts, assistance, cpi):
    return transform.common_transactions(contracts, assistance, cpi).cache()


# ---------------------------------------------------------------- inflation
def test_fiscal_year_cpi_averages_october_through_september(spark):
    rows = [(dt.date(2025, 9, 1), 999.0), (dt.date(2025, 10, 1), 312.0)]
    rows += [(dt.date(2025, m, 1), 300.0) for m in (11, 12)]
    rows += [(dt.date(2026, m, 1), 300.0) for m in range(1, 10)]
    df = spark.createDataFrame(rows, "date date, cpi double")
    cpi = {r["fy"]: r for r in transform.cpi_fy(df).collect()}
    assert cpi[2026]["cpi_avg"] == pytest.approx(301.0)  # Sep 2025 belongs to FY2025, not FY2026
    assert cpi[2026]["months"] == 12 and cpi[2026]["to_fy2026_factor"] == pytest.approx(1.0)


def test_real_dollars_scale_by_fiscal_year_factor(cpi):
    factors = {r["fy"]: r["to_fy2026_factor"] for r in cpi.collect()}
    assert factors[2024] == pytest.approx(1.2) and factors[2007] == pytest.approx(1.5)


# ---------------------------------------------------------------- contract award rollup
@pytest.fixture(scope="module")
def awards(contracts, cpi):
    return {r["contract_award_unique_key"]: r for r in transform.contract_awards(contracts, cpi).collect()}


def test_contract_award_rollup_totals_by_action_type(awards):
    a = awards["CONT_AWD_A"]
    assert (a["actions"], a["modifications"]) == (4, 3)
    assert a["total_obligation"] == D("1600.00")
    assert (a["base_obligation"], a["option_obligation"], a["scope_change_obligation"]) == (
        D("1000.00"), D("500.00"), D("300.00"))
    assert a["deobligated"] == D("200.00")


def test_contract_award_starting_and_final_value(awards):
    a = awards["CONT_AWD_A"]
    assert (a["starting_value"], a["final_value"], a["award_potential_value"]) == (
        D("5000.00"), D("6000.00"), D("6000.00"))
    assert a["value_growth_ratio"] == pytest.approx(1.2)
    assert a["value_consistent"] is True


def test_contract_award_dates_termination_and_latest_name(awards):
    a = awards["CONT_AWD_A"]
    assert (a["first_fy"], a["last_fy"]) == (2024, 2025)
    assert a["first_action_date"] == dt.date(2023, 10, 15)
    assert a["is_terminated_ever"] is True and a["first_termination_date"] == dt.date(2025, 1, 10)
    assert a["recipient_name"] == "LOCKHEED MARTIN"      # latest action
    assert a["number_of_offers_received"] == 1            # from the base award row


def test_contract_award_real_dollars_use_each_actions_fiscal_year(awards):
    expected = 1800 * 1.2 + (-200) * (300 / 290)
    assert awards["CONT_AWD_A"]["total_obligation_fy2026usd"] == pytest.approx(expected)


def test_award_whose_base_predates_the_data_is_flagged(awards):
    b = awards["CONT_IDV_B"]
    assert b["base_in_data"] is False and b["starting_value"] is None and b["value_growth_ratio"] is None
    assert b["is_idv_vehicle"] is True and awards["CONT_AWD_A"]["is_idv_vehicle"] is False
    assert b["value_consistent"] is False


# ---------------------------------------------------------------- assistance award rollup
def test_assistance_award_rollup(assistance, cpi):
    awards = {r["assistance_award_unique_key"]: r
              for r in transform.assistance_awards(assistance, cpi).collect()}
    g1 = awards["GA1"]
    assert (g1["category"], g1["actions"], g1["total_obligation"]) == ("grant", 2, D("150.00"))
    assert g1["new_award_date"] == dt.date(2024, 1, 5) and (g1["first_fy"], g1["last_fy"]) == (2024, 2025)
    assert awards["GA4"]["category"] == "loan" and awards["GA4"]["loan_face_value"] == D("50000.00")
    assert awards["GA3"]["category"] == "benefit_payment" and awards["GA3"]["is_aggregate_record"] is True


# ---------------------------------------------------------------- summaries
def test_agency_fy_totals_add_up_to_the_input(txn):
    got = {(r["awarding_agency_code"], r["fy"], r["category"]): r for r in transform.agency_fy(txn).collect()}
    assert got[("097", 2024, "contract")]["obligations"] == D("2200.00")  # A1+A2+A3 + D1
    assert got[("097", 2025, "contract")]["terminated_awards"] == 1
    assert got[("097", 2025, "contract")]["deobligated"] == D("200.00")
    total = sum(r["obligations"] for r in got.values())
    assert total == txn.agg(F.sum("federal_action_obligation")).first()[0]


def test_agency_month_fiscal_month_and_last_week_of_september(txn):
    rows = {(r["awarding_agency_code"], r["month_start"]): r for r in transform.agency_month(txn).collect()}
    assert rows[("097", dt.date(2023, 10, 1))]["fiscal_month"] == 1
    sept = rows[("057", dt.date(2024, 9, 1))]
    assert sept["fiscal_month"] == 12 and sept["last_week_obligations"] == D("1800.00")


def test_state_fy_per_person_uses_latest_population_for_fy2026(spark, txn):
    pop = spark.createDataFrame([("CA", 2024, 1000), ("CA", 2025, 2000), ("VA", 2024, 500)],
                                "state_code string, year int, population bigint")
    got = {(r["place_state_code"], r["fy"], r["category"]): r for r in transform.state_fy(txn, pop).collect()}
    ca26 = got[("CA", 2026, "contract")]
    assert ca26["pop_year"] == 2025 and ca26["population"] == 2000
    assert ca26["fy2026usd_per_person"] == pytest.approx(300 / 2000)


def test_recipient_fy_excludes_aggregate_records_and_shares_sum_to_one(txn):
    rows = transform.recipient_fy(txn).collect()
    assert "MULTIPLE RECIPIENTS" not in {r["recipient_key"] for r in rows}
    by_group = {}
    for r in rows:
        by_group.setdefault((r["fy"], r["category"]), []).append(r["share_of_category"])
    # a category whose yearly total is $0 (the FY2024 loan) has no meaningful share: null, not a crash
    assert by_group.pop((2024, "loan")) == [None]
    assert all(sum(s) == pytest.approx(1.0) for s in by_group.values())


def test_industry_fy_hhi_vendors_and_edition_title(spark, contracts, cpi):
    naics = spark.createDataFrame([(2022, "336411", "Aircraft Manufacturing"),
                                   (2017, "336411", "Old Aircraft Title")],
                                  "naics_version int, code string, title string")
    got = {(r["naics_code"], r["fy"]): r for r in transform.industry_fy(contracts, naics, cpi).collect()}
    air = got[("336411", 2024)]
    assert air["hhi"] == pytest.approx(5000.0) and air["vendors"] == 2      # 1,800 vs 1,800
    assert air["naics_title"] == "Aircraft Manufacturing" and air["sector"] == "33"
    assert got[("541330", 2024)]["hhi"] == pytest.approx(10000.0)         # single vendor
    assert got[("541330", 2007)]["naics_title"] == "SILVER DESC"           # no 2007 edition row -> fallback
    assert got[("336411", 2025)]["hhi"] is None                            # only a negative amount that year
