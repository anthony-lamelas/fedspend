"""Unit tests for ingest/fetch_reference.py tidy builders, using tiny fixture files (no network)."""
import pandas as pd
import pytest

import fetch_reference as fr


def _raw(fixtures_dir, mapping):
    """Build the {source_file_name: bytes} dict the builders expect from fixture files."""
    return {src: (fixtures_dir / "reference" / fixture).read_bytes() for src, fixture in mapping.items()}


# ---------------------------------------------------------------- CPI
def test_cpi_keeps_numeric_months_and_drops_blanks(fixtures_dir):
    df = fr.tidy_cpi(_raw(fixtures_dir, {"CPIAUCSL.csv": "CPIAUCSL.csv"}))
    assert list(df.columns) == ["date", "cpi"]
    assert df["date"].tolist() == ["2024-08-01", "2024-09-01", "2024-10-01"]  # blank Nov value dropped
    assert df["cpi"].iloc[-1] == pytest.approx(315.454)


# ---------------------------------------------------------------- population
@pytest.fixture
def population(fixtures_dir):
    return fr.tidy_population(_raw(fixtures_dir, {
        "st-est00int-alldata.csv": "st-est00int-alldata.csv",
        "nst-est2019-alldata.csv": "nst-est2019-alldata.csv",
        "NST-EST2025-ALLDATA.csv": "NST-EST2025-ALLDATA.csv",
    }))


def test_population_stitches_three_census_layouts_into_one_long_table(population):
    assert list(population.columns) == ["state_fips", "state_code", "state_name", "year", "population",
                                        "source_vintage"]
    ca = population[population.state_code == "CA"]
    assert ca["year"].tolist() == list(range(2000, 2026))  # one row per year, no gaps or overlaps
    assert ca.set_index("year").loc[2005, "source_vintage"] == "2000-2010 intercensal"
    assert ca.set_index("year").loc[2015, "source_vintage"] == "Vintage 2019"
    assert ca.set_index("year").loc[2025, "source_vintage"] == "Vintage 2025"


def test_population_drops_national_regional_and_demographic_breakdown_rows(population):
    assert set(population.state_code) == {"CA", "DC", "PR"}  # no US total, no "Northeast Region"
    ca_2003 = population[(population.state_code == "CA") & (population.year == 2003)]
    assert ca_2003["population"].tolist() == [34000030]  # all-people row only, not the SEX=1 row


def test_population_uses_zero_padded_fips_and_postal_codes(population):
    dc = population[population.state_name == "District of Columbia"]
    assert set(dc.state_fips) == {"11"}
    assert set(population[population.state_code == "CA"].state_fips) == {"06"}
    assert set(population[population.state_code == "PR"].year) == set(range(2010, 2020))


# ---------------------------------------------------------------- NAICS
@pytest.fixture
def naics(fixtures_dir):
    return fr.tidy_naics(_raw(fixtures_dir, {
        "naics07.xls": "naics_2007.xlsx",
        "2-digit_2012_Codes.xls": "naics_2012.xlsx",
        "2-6_digit_2017_Codes.xlsx": "naics_2017.xlsx",
        "2-6_digit_2022_Codes.xlsx": "naics_2022.xlsx",
    }))


def test_naics_reads_every_edition_including_sheet_with_title_row(naics):
    assert naics.groupby("naics_version").size().to_dict() == {2007: 5, 2012: 5, 2017: 5, 2022: 5}


def test_naics_strips_trailing_t_flag_from_titles(naics):
    titles = naics[naics.code == "111110"].set_index("naics_version")["title"].to_dict()
    assert titles == {2007: "Soybean Farming", 2012: "Soybean Farming",
                      2017: "Soybean Farming", 2022: "Soybean Farming"}
    assert not naics["title"].str.endswith("T").any()


def test_naics_keeps_sector_range_codes_and_assigns_levels(naics):
    levels = naics[naics.naics_version == 2022].set_index("code")["level"].to_dict()
    assert levels == {"11": 2, "31-33": 2, "111110": 6, "336411": 6, "541330": 6}


def test_naics_numeric_cells_become_clean_code_strings(naics):
    assert naics["code"].map(type).eq(str).all()
    assert "336411" in set(naics.code) and not naics.code.str.endswith(".0").any()


def test_excel_engine_is_chosen_from_file_bytes_not_name():
    assert fr._excel_engine(b"PK\x03\x04rest") == "openpyxl"
    assert fr._excel_engine(b"\xd0\xcf\x11\xe0rest") == "xlrd"
    with pytest.raises(RuntimeError, match="unrecognized spreadsheet"):
        fr._excel_engine(b"<html>not a spreadsheet")


# ---------------------------------------------------------------- Assistance Listings
def test_assistance_listings_renames_and_keeps_needed_columns(fixtures_dir):
    df = fr.tidy_assistance_listings(_raw(fixtures_dir, {
        "AssistanceListings_DataGov_PUBLIC_CURRENT.csv": "AssistanceListings_DataGov_PUBLIC_CURRENT.csv"}))
    assert list(df.columns) == ["program_number", "program_title", "popular_name", "federal_agency",
                                "types_of_assistance"]
    snap = df.set_index("program_number").loc["10.551"]
    assert snap["program_title"] == "Supplemental Nutrition Assistance Program"
    assert snap["federal_agency"] == "Food and Nutrition Service, Department of Agriculture"  # quoted comma


def test_assistance_listings_fails_loudly_when_source_columns_change():
    renamed = pd.DataFrame({"Title": ["x"], "Program Number": ["1.000"]}).to_csv(index=False).encode()
    with pytest.raises(RuntimeError, match="columns changed"):
        fr.tidy_assistance_listings({"AssistanceListings_DataGov_PUBLIC_CURRENT.csv": renamed})
