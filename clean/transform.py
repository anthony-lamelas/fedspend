"""Silver transformations: pure functions, DataFrame in -> DataFrame out (no I/O, no AWS).

The Glue job (clean/glue_silver.py) only reads, calls build_silver(), and writes.
"""
from functools import reduce

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from clean import codes, schema

RAW_CSV_OPTIONS = {
    "header": "true",
    "multiLine": "true",       # assistance has line breaks inside quoted fields
    "escape": '"',             # quotes inside fields are doubled ("")
    "inferSchema": "false",    # read everything as text; types are applied explicitly below
    "mode": "PERMISSIVE",
}


def output_name(raw_name: str) -> str:
    """Column name in silver: lowercase, '-' -> '_' (Athena/Hive can't use hyphens)."""
    return raw_name.lower().replace("-", "_")


def _clean_text(col):
    trimmed = F.trim(col)
    return F.when(trimmed == "", None).otherwise(trimmed)


MIN_YEAR, MAX_YEAR = 1900, 2100  # dates outside this range are typos (e.g. year 0201), treated as invalid


def _plausible(date_col):
    """Null out dates/timestamps with impossible years (also keeps Parquet writes from failing)."""
    return F.when(F.year(date_col).between(MIN_YEAR, MAX_YEAR), date_col)


def _cast(col, kind: str):
    text = _clean_text(col)
    if kind == "string":
        return text
    if kind == "money":
        return text.cast(schema.MONEY_TYPE)
    if kind == "int":
        return text.cast("int")
    if kind == "date":
        # Some date columns carry a time part ("2024-07-03 00:00:00"); keep only the date.
        parsed = F.when(text.rlike(r"^\d{4}-\d{2}-\d{2}"), F.to_date(F.substring(text, 1, 10), "yyyy-MM-dd"))
        return _plausible(parsed)
    if kind == "ts":
        return _plausible(F.to_timestamp(F.regexp_replace(text, r"\+00(:00)?$", "")))
    if kind == "bool":
        low = F.lower(text)
        return F.when(low.isin("t", "true"), True).when(low.isin("f", "false"), False)
    raise ValueError(f"unknown column kind {kind!r}")


def select_and_cast(df: DataFrame, dataset: str) -> DataFrame:
    """Keep only the schema's columns (plus `fy` from the folder name), typed. Missing columns become null."""
    present = set(df.columns)
    cols = []
    for raw_name, kind in schema.DATASETS[dataset].items():
        source = F.col(f"`{raw_name}`") if raw_name in present else F.lit(None).cast("string")
        cols.append(_cast(source, kind).alias(output_name(raw_name)))
    cols.append(F.col("fy").cast("int").alias("fy"))
    return df.select(*cols)


_NAME_SUFFIXES = r"\b(INCORPORATED|INC|LLC|L L C|CORPORATION|CORP|COMPANY|CO|LTD|LIMITED|LP|LLP|PLC)\b"


def normalize_name(col):
    """Uppercase, strip punctuation and company suffixes, collapse spaces. Only a last-resort key."""
    up = F.upper(col)
    no_punct = F.regexp_replace(up, r"[^A-Z0-9 ]", " ")
    no_suffix = F.regexp_replace(no_punct, _NAME_SUFFIXES, " ")
    collapsed = F.trim(F.regexp_replace(no_suffix, r"\s+", " "))
    return F.when(collapsed == "", None).otherwise(collapsed)


def add_recipient_key(df: DataFrame) -> DataFrame:
    """recipient_key = parent UEI, else UEI, else DUNS, else normalized name; source column says which."""
    candidates = [("parent_uei", F.col("recipient_parent_uei")), ("uei", F.col("recipient_uei")),
                  ("duns", F.col("recipient_duns")), ("name", normalize_name(F.col("recipient_name")))]
    key = F.coalesce(*[c for _, c in candidates])
    source = reduce(lambda acc, kv: acc.when(kv[1].isNotNull(), F.lit(kv[0])),
                    candidates[1:], F.when(candidates[0][1].isNotNull(), F.lit(candidates[0][0])))
    return df.withColumn("recipient_key", key).withColumn("recipient_key_source", source)


def add_common_flags(df: DataFrame) -> DataFrame:
    return (df
            .withColumn("fy_mismatch", F.col("action_date_fiscal_year").isNotNull()
                        & (F.col("action_date_fiscal_year") != F.col("fy")))
            .withColumn("is_deobligation", F.coalesce(F.col("federal_action_obligation") < 0, F.lit(False))))


def add_contract_flags(df: DataFrame) -> DataFrame:
    return (df
            .withColumn("place_state_code", F.upper(F.col("primary_place_of_performance_state_code")))
            .withColumn("is_base_award", F.coalesce(F.col("modification_number") == "0", F.lit(False)))
            .withColumn("is_terminated",
                        F.coalesce(F.upper(F.col("action_type")).contains("TERMINAT"), F.lit(False)))
            .withColumn("is_idv_order", F.col("parent_award_id_piid").isNotNull())
            .withColumn("is_single_bid", F.coalesce(F.col("number_of_offers_received") == 1, F.lit(False)))
            .withColumn("is_small_business",
                        F.coalesce(F.col("contracting_officers_determination_of_business_size_code")
                                   == codes.SMALL_BUSINESS_SIZE_CODE, F.lit(False))))


def _fips_to_state(col):
    mapping = F.create_map(*[F.lit(x) for kv in codes.ALL_FIPS_TO_USPS.items() for x in kv])
    return mapping[F.lpad(col, 2, "0")]


def add_assistance_flags(df: DataFrame) -> DataFrame:
    def in_codes(col_name, values):
        return F.coalesce(F.col(col_name).isin(values), F.lit(False))

    indicator = F.upper(F.col("correction_delete_indicator_code"))
    return (df
            .withColumn("place_state_code",
                        _fips_to_state(F.col("prime_award_transaction_place_of_performance_state_fips_code")))
            .withColumn("is_base_award",
                        F.coalesce(F.upper(F.col("action_type_description")).contains("NEW"), F.lit(False)))
            .withColumn("is_grant", in_codes("assistance_type_code", codes.GRANT_TYPES))
            .withColumn("is_loan", in_codes("assistance_type_code", codes.LOAN_TYPES))
            .withColumn("is_insurance", in_codes("assistance_type_code", codes.INSURANCE_TYPES))
            .withColumn("is_benefit_payment", in_codes("assistance_type_code", codes.BENEFIT_PAYMENT_TYPES))
            .withColumn("is_aggregate_record", in_codes("record_type_code", codes.AGGREGATE_RECORD_TYPES))
            .withColumn("is_correction", F.coalesce(indicator == "C", F.lit(False)))
            .withColumn("is_deletion", F.coalesce(indicator == "D", F.lit(False))))


SOURCE_ROWS_COL = "_source_rows"  # internal: raw copies collapsed into each kept row; dropped before writing


def dedupe_transactions(df: DataFrame, dataset: str) -> DataFrame:
    """One row per transaction key; keep the most recently modified version.

    Adds `_source_rows` (how many raw rows shared that key) so the job can count rows read and
    duplicates dropped without re-reading the CSVs. Rows with a null key are kept as-is (the quality
    report flags them) rather than being collapsed together.
    """
    key = output_name(schema.TRANSACTION_KEY[dataset])
    by_key = Window.partitionBy(key)
    ordered = by_key.orderBy(F.col("last_modified_date").desc_nulls_last())
    with_rank = (df.withColumn("_rn", F.row_number().over(ordered))
                   .withColumn(SOURCE_ROWS_COL, F.count(F.lit(1)).over(by_key)))
    keep = F.col(key).isNull() | (F.col("_rn") == 1)
    source_rows = F.when(F.col(key).isNull(), F.lit(1)).otherwise(F.col(SOURCE_ROWS_COL))
    return with_rank.filter(keep).withColumn(SOURCE_ROWS_COL, source_rows).drop("_rn")


def build_silver(raw: DataFrame, dataset: str) -> DataFrame:
    """Raw string DataFrame (with `fy`) -> silver DataFrame for `dataset` ('contracts' or 'assistance')."""
    df = select_and_cast(raw, dataset)
    df = add_recipient_key(df)
    df = add_common_flags(df)
    df = add_contract_flags(df) if dataset == "contracts" else add_assistance_flags(df)
    return dedupe_transactions(df, dataset)


# ---------------------------------------------------------------- reference tables
REFERENCE_TYPES = {
    "cpi_monthly": {"date": "date", "cpi": "double"},
    "state_population": {"state_fips": "string", "state_code": "string", "state_name": "string",
                         "year": "int", "population": "bigint", "source_vintage": "string"},
    "naics_codes": {"naics_version": "int", "code": "string", "title": "string", "level": "int"},
    "assistance_listings": {"program_number": "string", "program_title": "string", "popular_name": "string",
                            "federal_agency": "string", "types_of_assistance": "string"},
}
# reference table name -> source path under s3://<bucket>/reference/
REFERENCE_SOURCES = {
    "cpi_monthly": "cpi/cpi_monthly.csv",
    "state_population": "population/state_population.csv",
    "naics_codes": "naics/naics_codes.csv",
    "assistance_listings": "assistance_listings/assistance_listings.csv",
}


def cast_reference(df: DataFrame, table: str) -> DataFrame:
    cols = []
    for name, typ in REFERENCE_TYPES[table].items():
        text = _clean_text(F.col(name))
        if typ == "date":
            cols.append(F.to_date(text, "yyyy-MM-dd").alias(name))
        elif name == "state_fips":
            cols.append(F.lpad(text, 2, "0").alias(name))
        else:
            cols.append(text.cast(typ).alias(name))
    return df.select(*cols)
