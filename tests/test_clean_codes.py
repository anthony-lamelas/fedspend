"""clean/codes.py must agree with the ingest step's code tables."""
import fetch_reference
from clean import codes


def test_fips_map_matches_the_reference_table_builder():
    assert codes.FIPS_TO_USPS == fetch_reference.FIPS_TO_USPS


def test_new_style_f_codes_map_like_their_two_digit_equivalents():
    """Regression: FY2024 assistance uses F001/F002/F003/F004/F006 alongside 02-10."""
    assert {"F001", "F002"} <= set(codes.GRANT_TYPES)
    assert {"F003", "F004"} <= set(codes.LOAN_TYPES)
    assert "F006" in codes.BENEFIT_PAYMENT_TYPES
    assert "F010" not in codes.GRANT_TYPES + codes.LOAN_TYPES + codes.BENEFIT_PAYMENT_TYPES


def test_assistance_type_groups_do_not_overlap():
    groups = [codes.GRANT_TYPES, codes.BENEFIT_PAYMENT_TYPES, codes.LOAN_TYPES, codes.INSURANCE_TYPES]
    flat = [c for g in groups for c in g]
    assert len(flat) == len(set(flat))
