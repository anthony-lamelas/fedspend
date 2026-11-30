"""Schema contract: the columns our pipeline depends on must exist in USAspending's archive files.

tests/fixtures/schema/<type>.header.csv holds the real header row (no data) of one raw CSV from
s3://fedspend/raw/csv/<type>/. When USAspending renames or drops a column, refresh that file from
a new pull and this test names exactly which required column disappeared.

Refresh a header:
  aws s3 cp s3://fedspend/raw/csv/contracts/fy=2024/<file>.csv.gz - | gunzip | head -1 \
      > tests/fixtures/schema/contracts.header.csv
"""
import csv
import json

import pytest

TYPES = ["contracts", "assistance"]


def _header(fixtures_dir, award_type):
    with open(fixtures_dir / "schema" / f"{award_type}.header.csv", newline="", encoding="utf-8") as f:
        return next(csv.reader(f))


@pytest.fixture
def required(fixtures_dir):
    return json.loads((fixtures_dir / "schema" / "required_columns.json").read_text())


@pytest.mark.parametrize("award_type", TYPES)
def test_header_fixture_is_a_header_only_file(fixtures_dir, award_type):
    lines = (fixtures_dir / "schema" / f"{award_type}.header.csv").read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1, "keep only the header row; never commit data rows"
    assert len(_header(fixtures_dir, award_type)) > 100  # the archive files are ~100-300 columns wide


@pytest.mark.parametrize("award_type", TYPES)
def test_header_has_no_duplicate_column_names(fixtures_dir, award_type):
    cols = _header(fixtures_dir, award_type)
    dupes = sorted({c for c in cols if cols.count(c) > 1})
    assert not dupes, f"duplicate columns would break Spark reads: {dupes}"


@pytest.mark.parametrize("award_type", TYPES)
def test_every_required_column_is_present(fixtures_dir, required, award_type):
    present = set(_header(fixtures_dir, award_type))
    missing = [c for c in required[award_type] if c not in present]
    assert not missing, f"USAspending {award_type} files no longer have: {missing}"
