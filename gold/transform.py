"""Gold transformations: pure functions, silver DataFrames in -> gold DataFrame out (no I/O, no AWS).

Conventions (see gold/README.md):
- `category`: contract | grant | loan | benefit_payment | insurance | other.
- Dollars = sum of federal_action_obligation (includes negative deobligations); `*_fy2026usd` columns
  are the same amounts in constant FY2026 dollars (CPI-U, fiscal-year average).
- Keep and flag: nothing filtered, except company-level tables skip aggregate assistance records.
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

BASE_FY = 2026
FIRST_FY, LAST_FY = 2007, 2026

# Contract action types (silver `action_type`, uppercased) grouped for award rollups.
OPTION_ACTIONS = ["EXERCISE AN OPTION"]
FUNDING_ONLY_ACTIONS = ["FUNDING ONLY ACTION"]
SCOPE_CHANGE_ACTIONS = ["CHANGE ORDER", "SUPPLEMENTAL AGREEMENT FOR WORK WITHIN SCOPE",
                        "ADDITIONAL WORK (NEW AGREEMENT, JUSTIFICATION REQUIRED)", "DEFINITIZE CHANGE ORDER"]


# ---------------------------------------------------------------- shared helpers
def fiscal_year(date_col):
    """Federal fiscal year: October-December belong to the next year."""
    return F.year(date_col) + F.when(F.month(date_col) >= 10, 1).otherwise(0)


def fiscal_month(date_col):
    """October = 1 ... September = 12."""
    return ((F.month(date_col) + 2) % 12) + 1


def naics_edition_for_fy(fy_col):
    return (F.when(fy_col <= 2011, 2007).when(fy_col <= 2016, 2012)
            .when(fy_col <= 2021, 2017).otherwise(2022))


def cpi_fy(cpi_monthly: DataFrame) -> DataFrame:
    """Fiscal-year average CPI and the factor that converts that year's dollars to FY2026 dollars."""
    by_fy = (cpi_monthly.withColumn("fy", fiscal_year(F.col("date")))
             .filter(F.col("fy").between(FIRST_FY, LAST_FY))
             .groupBy("fy").agg(F.avg("cpi").alias("cpi_avg"), F.count(F.lit(1)).alias("months")))
    base = by_fy.filter(F.col("fy") == BASE_FY).select(F.col("cpi_avg").alias("base_cpi"))
    return (by_fy.crossJoin(base)
            .withColumn("to_fy2026_factor", F.col("base_cpi") / F.col("cpi_avg"))
            .select("fy", "cpi_avg", "months", "to_fy2026_factor"))


def add_category(df: DataFrame, dataset: str) -> DataFrame:
    if dataset == "contracts":
        return df.withColumn("category", F.lit("contract"))
    return df.withColumn("category",
                         F.when(F.col("is_grant"), "grant").when(F.col("is_loan"), "loan")
                         .when(F.col("is_benefit_payment"), "benefit_payment")
                         .when(F.col("is_insurance"), "insurance").otherwise("other"))


def add_real(df: DataFrame, cpi: DataFrame, amount_col="federal_action_obligation",
             out_col="obligation_fy2026usd") -> DataFrame:
    """Add a constant-dollar version of `amount_col`, using the row's fiscal year."""
    factors = cpi.select("fy", "to_fy2026_factor")
    return (df.join(F.broadcast(factors), "fy", "left")
            .withColumn(out_col, F.col(amount_col).cast("double") * F.col("to_fy2026_factor"))
            .drop("to_fy2026_factor"))


def common_transactions(contracts: DataFrame, assistance: DataFrame, cpi: DataFrame) -> DataFrame:
    """Contracts and assistance in one shape, for the summary tables."""
    cols = ["fy", "action_date", "awarding_agency_code", "awarding_agency_name", "category",
            "place_state_code", "recipient_key", "recipient_name", "award_key",
            "federal_action_obligation", "is_base_award", "is_deobligation", "is_terminated",
            "is_aggregate_record"]
    c = (add_category(contracts, "contracts")
         .withColumnRenamed("contract_award_unique_key", "award_key")
         .withColumn("is_aggregate_record", F.lit(False)))
    a = (add_category(assistance, "assistance")
         .withColumnRenamed("assistance_award_unique_key", "award_key")
         .withColumn("is_terminated", F.lit(False)))
    return add_real(c.select(*cols).unionByName(a.select(*cols)), cpi)


def _money_aggs():
    return [F.sum("federal_action_obligation").alias("obligations"),
            F.sum("obligation_fy2026usd").alias("obligations_fy2026usd"),
            F.count(F.lit(1)).alias("transactions"),
            F.sum(F.when(F.col("is_deobligation"), -F.col("federal_action_obligation"))
                  .otherwise(0)).alias("deobligated")]


# ---------------------------------------------------------------- award rollups
def contract_awards(contracts: DataFrame, cpi: DataFrame) -> DataFrame:
    """One row per contract award across all fiscal years."""
    df = add_real(contracts, cpi)
    action = F.upper(F.col("action_type"))
    # "first" = the base award row if present, else the earliest action; "latest" = most recent action
    first_order = F.struct(F.when(F.col("is_base_award"), 0).otherwise(1), F.col("action_date"),
                           F.col("contract_transaction_unique_key"))
    latest_order = F.struct(F.col("action_date"), F.col("last_modified_date"),
                            F.col("contract_transaction_unique_key"))

    def first(c):
        return F.min_by(F.col(c), first_order).alias(c)

    def latest(c, alias=None):
        return F.max_by(F.col(c), latest_order).alias(alias or c)

    def amount_if(cond):
        return F.sum(F.when(cond, F.col("federal_action_obligation")).otherwise(0))

    out = df.groupBy("contract_award_unique_key").agg(
        first("award_id_piid"), first("parent_award_id_piid"),
        first("awarding_agency_code"), first("awarding_agency_name"),
        first("awarding_sub_agency_name"),
        latest("recipient_key"), latest("recipient_name"), latest("recipient_parent_name"),
        first("naics_code"), first("naics_description"), first("product_or_service_code"),
        first("award_type"), first("is_idv_order"), first("extent_competed_code"), first("extent_competed"),
        first("number_of_offers_received"), first("type_of_set_aside"), first("type_of_contract_pricing"),
        first("is_small_business"), first("place_state_code"),
        F.min("action_date").alias("first_action_date"), F.max("action_date").alias("last_action_date"),
        F.min("fy").alias("first_fy"), F.max("fy").alias("last_fy"),
        F.count(F.lit(1)).alias("actions"),
        F.sum(F.when(~F.col("is_base_award"), 1).otherwise(0)).alias("modifications"),
        F.max(F.col("is_base_award")).alias("base_in_data"),
        F.min_by(F.when(F.col("is_base_award"), F.col("base_and_all_options_value")), first_order)
        .alias("starting_value"),
        F.sum("base_and_all_options_value").alias("final_value"),
        latest("potential_total_value_of_award", "award_potential_value"),
        F.sum("federal_action_obligation").alias("total_obligation"),
        F.sum("obligation_fy2026usd").alias("total_obligation_fy2026usd"),
        amount_if(F.col("is_base_award")).alias("base_obligation"),
        amount_if(action.isin(OPTION_ACTIONS)).alias("option_obligation"),
        amount_if(action.isin(FUNDING_ONLY_ACTIONS)).alias("funding_only_obligation"),
        amount_if(action.isin(SCOPE_CHANGE_ACTIONS)).alias("scope_change_obligation"),
        (-amount_if(F.col("is_deobligation"))).alias("deobligated"),
        F.max(F.col("is_terminated")).alias("is_terminated_ever"),
        F.min(F.when(F.col("is_terminated"), F.col("action_date"))).alias("first_termination_date"),
    )
    return (out
            .withColumn("is_idv_vehicle", F.col("contract_award_unique_key").startswith("CONT_IDV_"))
            .withColumn("value_growth_ratio",
                        F.when(F.col("starting_value") > 0,
                               (F.col("final_value") / F.col("starting_value")).cast("double")))
            .withColumn("value_consistent",
                        F.abs(F.col("final_value") - F.col("award_potential_value")) < 1))


def assistance_awards(assistance: DataFrame, cpi: DataFrame) -> DataFrame:
    """One row per assistance award across all fiscal years."""
    df = add_real(add_category(assistance, "assistance"), cpi)
    first_order = F.struct(F.when(F.col("is_base_award"), 0).otherwise(1), F.col("action_date"),
                           F.col("assistance_transaction_unique_key"))
    latest_order = F.struct(F.col("action_date"), F.col("last_modified_date"),
                            F.col("assistance_transaction_unique_key"))

    def first(c):
        return F.min_by(F.col(c), first_order).alias(c)

    def latest(c):
        return F.max_by(F.col(c), latest_order).alias(c)

    return df.groupBy("assistance_award_unique_key").agg(
        first("award_id_fain"), first("awarding_agency_code"), first("awarding_agency_name"),
        first("cfda_number"), first("cfda_title"), first("category"), first("assistance_type_code"),
        F.max(F.col("is_aggregate_record")).alias("is_aggregate_record"),
        latest("recipient_key"), latest("recipient_name"), first("business_types_description"),
        first("place_state_code"),
        F.min("action_date").alias("first_action_date"), F.max("action_date").alias("last_action_date"),
        F.min("fy").alias("first_fy"), F.max("fy").alias("last_fy"),
        F.count(F.lit(1)).alias("actions"),
        F.min(F.when(F.col("is_base_award"), F.col("action_date"))).alias("new_award_date"),
        F.sum("federal_action_obligation").alias("total_obligation"),
        F.sum("obligation_fy2026usd").alias("total_obligation_fy2026usd"),
        (-F.sum(F.when(F.col("is_deobligation"), F.col("federal_action_obligation")).otherwise(0)))
        .alias("deobligated"),
        F.sum("face_value_of_loan").alias("loan_face_value"),
    )


# ---------------------------------------------------------------- summaries
def agency_fy(txn: DataFrame) -> DataFrame:
    return (txn.groupBy("awarding_agency_code", "fy", "category").agg(
        F.max("awarding_agency_name").alias("awarding_agency_name"), *_money_aggs(),
        F.sum(F.col("is_base_award").cast("int")).alias("new_awards"),
        F.countDistinct(F.when(F.col("is_terminated"), F.col("award_key"))).alias("terminated_awards")))


def agency_month(txn: DataFrame) -> DataFrame:
    last_week = (F.month("action_date") == 9) & (F.dayofmonth("action_date") >= 24)
    return (txn.filter(F.col("action_date").isNotNull())
            .withColumn("month_start", F.trunc("action_date", "month"))
            .groupBy("awarding_agency_code", "fy", "month_start", "category").agg(
                F.max("awarding_agency_name").alias("awarding_agency_name"), *_money_aggs(),
                F.sum(F.col("is_terminated").cast("int")).alias("termination_actions"),
                F.sum(F.when(last_week, F.col("federal_action_obligation")).otherwise(0))
                .alias("last_week_obligations"))
            .withColumn("fiscal_month", fiscal_month(F.col("month_start"))))


def state_fy(txn: DataFrame, population: DataFrame) -> DataFrame:
    """Place-of-performance state totals with real dollars per person (latest population year as fallback)."""
    latest_pop_year = population.agg(F.max("year")).first()[0]
    pop = population.select(F.col("state_code").alias("place_state_code"), F.col("year").alias("pop_year"),
                            "population")
    totals = txn.groupBy("place_state_code", "fy", "category").agg(*_money_aggs())
    return (totals.withColumn("pop_year", F.least(F.col("fy"), F.lit(latest_pop_year)))
            .join(pop, ["place_state_code", "pop_year"], "left")
            .withColumn("fy2026usd_per_person", F.col("obligations_fy2026usd") / F.col("population")))


def recipient_fy(txn: DataFrame) -> DataFrame:
    """Company x fiscal year. Aggregate assistance records (payments to individuals) are excluded."""
    latest = F.struct(F.col("action_date"), F.col("award_key"))
    per = (txn.filter(~F.col("is_aggregate_record"))
           .groupBy("recipient_key", "fy", "category").agg(
               F.max_by(F.col("recipient_name"), latest).alias("recipient_name"), *_money_aggs(),
               F.countDistinct("award_key").alias("awards"),
               F.countDistinct("awarding_agency_code").alias("agencies")))
    w = Window.partitionBy("fy", "category")
    return per.withColumn("share_of_category", F.col("obligations") / F.sum("obligations").over(w))


def industry_fy(contracts: DataFrame, naics_codes: DataFrame, cpi: DataFrame) -> DataFrame:
    """NAICS industry x fiscal year: market size, vendors, concentration (HHI on positive obligations)."""
    df = add_real(contracts, cpi)
    totals = df.groupBy("naics_code", "fy").agg(
        F.sum("federal_action_obligation").alias("obligations"),
        F.sum("obligation_fy2026usd").alias("obligations_fy2026usd"),
        F.countDistinct("recipient_key").alias("vendors"),
        F.max("naics_description").alias("silver_description"))
    vendor = (df.groupBy("naics_code", "fy", "recipient_key").agg(
        F.sum("federal_action_obligation").alias("v"), F.max("recipient_name").alias("recipient_name"))
        .filter(F.col("v") > 0))
    w = Window.partitionBy("naics_code", "fy")
    shares = vendor.withColumn("share", (F.col("v") / F.sum("v").over(w)).cast("double"))
    conc = shares.groupBy("naics_code", "fy").agg(
        (F.sum(F.col("share") * F.col("share")) * 10000).alias("hhi"),
        F.max_by("recipient_key", "share").alias("top_recipient_key"),
        F.max_by("recipient_name", "share").alias("top_recipient_name"),
        F.max("share").alias("top_share"))
    titles = naics_codes.select(F.col("naics_version").alias("edition"), F.col("code").alias("naics_code"),
                                F.col("title"))
    return (totals.join(conc, ["naics_code", "fy"], "left")
            .withColumn("edition", naics_edition_for_fy(F.col("fy")))
            .join(F.broadcast(titles), ["naics_code", "edition"], "left")
            .withColumn("naics_title", F.coalesce(F.col("title"), F.col("silver_description")))
            .withColumn("sector", F.substring("naics_code", 1, 2))
            .drop("title", "silver_description"))
