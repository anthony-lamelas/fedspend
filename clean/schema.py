"""Single source of truth: which raw columns silver keeps, and the type each becomes.

Every raw CSV column arrives as a string. Types here:
  "string"  trimmed text, blank -> null
  "money"   DECIMAL(23,2)  (exact; never float for dollars)
  "int"     integer
  "date"    DATE  (raw format YYYY-MM-DD)
  "ts"      TIMESTAMP  (raw format "YYYY-MM-DD HH:MM:SS[.ffffff]+00", UTC)
  "bool"    BOOLEAN  (raw "t"/"f")
Columns not listed here stay only in raw/ (see clean/README.md for what was dropped and why).
"""

MONEY_TYPE = "decimal(23,2)"

CONTRACTS = {
    # keys and identifiers
    "contract_transaction_unique_key": "string",
    "contract_award_unique_key": "string",
    "award_id_piid": "string",
    "modification_number": "string",
    "transaction_number": "string",
    "parent_award_id_piid": "string",
    # money
    "federal_action_obligation": "money",
    "total_dollars_obligated": "money",
    "base_and_exercised_options_value": "money",
    "current_total_value_of_award": "money",
    "base_and_all_options_value": "money",
    "potential_total_value_of_award": "money",
    "obligated_amount_from_COVID-19_supplementals_for_overall_award": "money",
    "obligated_amount_from_IIJA_supplemental_for_overall_award": "money",
    "disaster_emergency_fund_codes_for_overall_award": "string",
    # dates
    "action_date": "date",
    "action_date_fiscal_year": "int",
    "period_of_performance_start_date": "date",
    "period_of_performance_current_end_date": "date",
    "period_of_performance_potential_end_date": "date",
    "last_modified_date": "ts",
    # who buys
    "awarding_agency_code": "string",
    "awarding_agency_name": "string",
    "awarding_sub_agency_code": "string",
    "awarding_sub_agency_name": "string",
    "awarding_office_code": "string",
    "awarding_office_name": "string",
    "funding_agency_code": "string",
    "funding_agency_name": "string",
    "funding_sub_agency_code": "string",
    "funding_sub_agency_name": "string",
    # who is paid
    "recipient_uei": "string",
    "recipient_duns": "string",
    "recipient_name": "string",
    "recipient_parent_uei": "string",
    "recipient_parent_duns": "string",
    "recipient_parent_name": "string",
    "recipient_country_code": "string",
    "recipient_state_code": "string",
    "prime_award_transaction_recipient_cd_current": "string",
    # where the work happens
    "primary_place_of_performance_country_code": "string",
    "primary_place_of_performance_state_code": "string",
    "prime_award_transaction_place_of_performance_county_fips_code": "string",
    "primary_place_of_performance_county_name": "string",
    "prime_award_transaction_place_of_performance_cd_current": "string",
    # what is bought
    "naics_code": "string",
    "naics_description": "string",
    "product_or_service_code": "string",
    "product_or_service_code_description": "string",
    "transaction_description": "string",
    "prime_award_base_transaction_description": "string",
    # contract type
    "award_type_code": "string",
    "award_type": "string",
    "idv_type_code": "string",
    "idv_type": "string",
    "type_of_contract_pricing_code": "string",
    "type_of_contract_pricing": "string",
    "action_type_code": "string",
    "action_type": "string",
    # competition
    "extent_competed_code": "string",
    "extent_competed": "string",
    "solicitation_procedures_code": "string",
    "type_of_set_aside_code": "string",
    "type_of_set_aside": "string",
    "number_of_offers_received": "int",
    "other_than_full_and_open_competition_code": "string",
    "other_than_full_and_open_competition": "string",
    # business size and type (summary flags)
    "contracting_officers_determination_of_business_size_code": "string",
    "small_disadvantaged_business": "bool",
    "woman_owned_business": "bool",
    "veteran_owned_business": "bool",
    "minority_owned_business": "bool",
    "c8a_program_participant": "bool",
    "historically_underutilized_business_zone_hubzone_firm": "bool",
    "for_profit_organization": "bool",
    "nonprofit_organization": "bool",
    "educational_institution": "bool",
    "foreign_owned": "bool",
    # other
    "national_interest_action_code": "string",
    "contingency_humanitarian_or_peacekeeping_operation_code": "string",
    "usaspending_permalink": "string",
}

ASSISTANCE = {
    # keys and identifiers
    "assistance_transaction_unique_key": "string",
    "assistance_award_unique_key": "string",
    "award_id_fain": "string",
    "award_id_uri": "string",
    "modification_number": "string",
    # money
    "federal_action_obligation": "money",
    "total_obligated_amount": "money",
    "non_federal_funding_amount": "money",
    "face_value_of_loan": "money",
    "original_loan_subsidy_cost": "money",
    "obligated_amount_from_COVID-19_supplementals_for_overall_award": "money",
    "obligated_amount_from_IIJA_supplemental_for_overall_award": "money",
    "disaster_emergency_fund_codes_for_overall_award": "string",
    # dates
    "action_date": "date",
    "action_date_fiscal_year": "int",
    "period_of_performance_start_date": "date",
    "period_of_performance_current_end_date": "date",
    "last_modified_date": "ts",
    # who funds
    "awarding_agency_code": "string",
    "awarding_agency_name": "string",
    "awarding_sub_agency_code": "string",
    "awarding_sub_agency_name": "string",
    "awarding_office_name": "string",
    "funding_agency_code": "string",
    "funding_agency_name": "string",
    # who receives
    "recipient_uei": "string",
    "recipient_duns": "string",
    "recipient_name": "string",
    "recipient_parent_uei": "string",
    "recipient_parent_duns": "string",
    "recipient_parent_name": "string",
    "recipient_country_code": "string",
    "recipient_state_code": "string",
    "prime_award_transaction_recipient_county_fips_code": "string",
    "prime_award_transaction_recipient_cd_current": "string",
    # where the money is used
    "primary_place_of_performance_scope": "string",
    "primary_place_of_performance_country_code": "string",
    "prime_award_transaction_place_of_performance_state_fips_code": "string",
    "primary_place_of_performance_state_name": "string",
    "prime_award_transaction_place_of_performance_county_fips_code": "string",
    "primary_place_of_performance_county_name": "string",
    "prime_award_transaction_place_of_performance_cd_current": "string",
    # program and award type
    "cfda_number": "string",
    "cfda_title": "string",
    "funding_opportunity_number": "string",
    "assistance_type_code": "string",
    "assistance_type_description": "string",
    "record_type_code": "string",
    "business_types_code": "string",
    "business_types_description": "string",
    "correction_delete_indicator_code": "string",
    "action_type_code": "string",
    "action_type_description": "string",
    "transaction_description": "string",
    "prime_award_base_transaction_description": "string",
    "usaspending_permalink": "string",
}

DATASETS = {"contracts": CONTRACTS, "assistance": ASSISTANCE}

TRANSACTION_KEY = {"contracts": "contract_transaction_unique_key",
                   "assistance": "assistance_transaction_unique_key"}
AWARD_KEY = {"contracts": "contract_award_unique_key", "assistance": "assistance_award_unique_key"}

# Sort order inside each fiscal-year partition: groups similar values together so Parquet's
# per-row-group min/max statistics let queries filtering on agency or date skip data.
SORT_COLUMNS = ["awarding_agency_code", "action_date"]

FISCAL_YEARS = list(range(2007, 2027))
