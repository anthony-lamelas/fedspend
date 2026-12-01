"""clean/codes.py must agree with the ingest step's code tables."""
import fetch_reference
from clean import codes


def test_fips_map_matches_the_reference_table_builder():
    assert codes.FIPS_TO_USPS == fetch_reference.FIPS_TO_USPS


def test_assistance_type_groups_do_not_overlap():
    groups = [codes.GRANT_TYPES, codes.BENEFIT_PAYMENT_TYPES, codes.LOAN_TYPES, codes.INSURANCE_TYPES]
    flat = [c for g in groups for c in g]
    assert len(flat) == len(set(flat))
