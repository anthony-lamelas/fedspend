"""Silver schema and Glue-job helpers that need no Spark session."""
import csv

import pytest

from clean import glue_silver, schema, transform


def _header(fixtures_dir, dataset):
    with open(fixtures_dir / "schema" / f"{dataset}.header.csv", newline="", encoding="utf-8") as f:
        return set(next(csv.reader(f)))


@pytest.mark.parametrize("dataset", ["contracts", "assistance"])
def test_every_kept_column_exists_in_the_real_usaspending_header(fixtures_dir, dataset):
    missing = sorted(set(schema.DATASETS[dataset]) - _header(fixtures_dir, dataset))
    assert not missing, f"schema.py keeps columns USAspending doesn't have: {missing}"


@pytest.mark.parametrize("dataset", ["contracts", "assistance"])
def test_output_column_names_are_unique_lowercase_and_athena_safe(dataset):
    names = [transform.output_name(c) for c in schema.DATASETS[dataset]]
    assert len(names) == len(set(names))
    assert all(n == n.lower() and "-" not in n for n in names)


@pytest.mark.parametrize("dataset", ["contracts", "assistance"])
def test_every_column_has_a_known_type(dataset):
    assert set(schema.DATASETS[dataset].values()) <= {"string", "money", "int", "date", "ts", "bool"}


def test_officer_names_and_pay_are_never_kept():
    for cols in schema.DATASETS.values():
        assert not [c for c in cols if "highly_compensated_officer" in c]


@pytest.mark.parametrize("spec, expected", [
    ("all", list(range(2007, 2027))),
    ("2024", [2024]),
    ("2023,2025", [2023, 2025]),
    ("2019-2021", [2019, 2020, 2021]),
])
def test_parse_years(spec, expected):
    assert glue_silver.parse_years(spec) == expected


def test_expected_rows_subtract_one_header_line_per_csv_file():
    manifests = [{"fy": 2024, "status": "done", "lines": 6_709_188, "csv_files": 7},
                 {"fy": 2023, "status": "done", "lines": 6_707_715, "csv_files": 7},
                 {"fy": 2022, "status": "failed"}]
    assert glue_silver.expected_rows_from_manifests(manifests, [2023, 2024]) == {2024: 6_709_181,
                                                                                2023: 6_707_708}


def test_hive_ddl_partitions_by_fy_and_backticks_names():
    ddl = glue_silver.hive_ddl("contracts", [("a", "string"), ("amount", "decimal(23,2)"), ("fy", "int")],
                               "s3://b/silver/contracts/", partition_col="fy")
    assert "CREATE EXTERNAL TABLE fedspend_silver.contracts" in ddl
    assert "`amount` decimal(23,2)" in ddl
    assert "PARTITIONED BY (`fy` int)" in ddl
    assert ddl.count("`fy`") == 1  # the partition column is not repeated among the data columns
    assert "STORED AS PARQUET" in ddl and "LOCATION 's3://b/silver/contracts/'" in ddl


def test_raw_paths_point_at_fiscal_year_folders():
    assert glue_silver.raw_paths("s3://b", "assistance", [2024]) == ["s3://b/raw/csv/assistance/fy=2024/"]
