"""Code tables and flag rules used by the silver transforms."""

# State FIPS code -> USPS code. Kept identical to ingest/fetch_reference.FIPS_TO_USPS
# (tests/test_clean_codes.py enforces it), plus territories that appear in award data.
FIPS_TO_USPS = {
    "01": "AL", "02": "AK", "04": "AZ", "05": "AR", "06": "CA", "08": "CO", "09": "CT", "10": "DE",
    "11": "DC", "12": "FL", "13": "GA", "15": "HI", "16": "ID", "17": "IL", "18": "IN", "19": "IA",
    "20": "KS", "21": "KY", "22": "LA", "23": "ME", "24": "MD", "25": "MA", "26": "MI", "27": "MN",
    "28": "MS", "29": "MO", "30": "MT", "31": "NE", "32": "NV", "33": "NH", "34": "NJ", "35": "NM",
    "36": "NY", "37": "NC", "38": "ND", "39": "OH", "40": "OK", "41": "OR", "42": "PA", "44": "RI",
    "45": "SC", "46": "SD", "47": "TN", "48": "TX", "49": "UT", "50": "VT", "51": "VA", "53": "WA",
    "54": "WV", "55": "WI", "56": "WY", "72": "PR",
}
TERRITORY_FIPS_TO_USPS = {"60": "AS", "66": "GU", "69": "MP", "78": "VI"}
ALL_FIPS_TO_USPS = {**FIPS_TO_USPS, **TERRITORY_FIPS_TO_USPS}

# Assistance type codes (USAspending data dictionary). Newer records also use "F0xx" codes
# (seen in FY2024: F001 grant, F002 cooperative agreement, F003 direct loan, F004 loan guarantee,
# F006 direct payment for specified use); both styles map to the same groups.
# Code 11 / F010 ("other ... financial assistance") is intentionally in no group.
GRANT_TYPES = ["02", "03", "04", "05", "F001", "F002"]
BENEFIT_PAYMENT_TYPES = ["06", "10", "F006"]
LOAN_TYPES = ["07", "08", "F003", "F004"]
INSURANCE_TYPES = ["09"]

# Assistance record types: 1 = aggregate record, 2 = non-aggregate, 3 = aggregate to individuals (redacted).
AGGREGATE_RECORD_TYPES = ["1", "3"]

# Contract business-size code: S = small business, O = other than small.
SMALL_BUSINESS_SIZE_CODE = "S"
