"""Nightly refresh transforms: pure functions, DataFrame in -> DataFrame out (no I/O, no AWS).

The change files have the same 297 columns as the archive files, so they go through the same silver
transform (clean.transform.build_silver). The differences:
  * there is no fy=YYYY folder, so the fiscal year comes from action_date (October starts the next one)
  * rows before the lakehouse's first fiscal year (FY2007) and rows without a transaction key are dropped
  * every row carries the `load_date` of the run that fetched it, so newer loads win ties

`apply_updates` lays those rows over base silver; live/glue_gold_live.py uses it so the gold job
sees current data without any change to gold/.
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from clean import schema, transform

DATASET = "contracts"
KEY = transform.output_name(schema.TRANSACTION_KEY[DATASET])
FIRST_FY = schema.FISCAL_YEARS[0]


def fiscal_year(action_date_text, fallback_text):
    """Fiscal year of a raw 'YYYY-MM-DD…' text date; USAspending's own fiscal-year column if unparseable."""
    text = F.trim(action_date_text)
    day = F.when(text.rlike(r"^\d{4}-\d{2}-\d{2}"), F.to_date(F.substring(text, 1, 10), "yyyy-MM-dd"))
    from_date = F.year(day) + F.when(F.month(day) >= 10, 1).otherwise(0)
    return F.coalesce(from_date, F.trim(fallback_text).cast("int"))


def build_updates(raw: DataFrame, load_date: str) -> DataFrame:
    """Raw change CSV rows (all text) -> silver rows plus `load_date`, one row per transaction key.

    Keeps transform.SOURCE_ROWS_COL like build_silver does; drop it before writing.
    """
    with_fy = raw.withColumn("fy", fiscal_year(F.col("action_date"), F.col("action_date_fiscal_year")))
    silver = transform.build_silver(with_fy, DATASET)
    return (silver.filter(F.col(KEY).isNotNull() & (F.col("fy") >= FIRST_FY))
            .withColumn("load_date", F.lit(load_date)))


def check_updates(updates: DataFrame, rows_read: int, rows_expected: int, silver_fields: list) -> list:
    """Hard rules for one load: rows match what USAspending reported, keys unique, same columns as silver.

    `rows_read` = records in the raw CSVs; `silver_fields` = [(name, type)] of the existing silver table.
    """
    tolerance = max(1, int(rows_expected * 0.01))
    stats = updates.agg(F.count(F.lit(1)).alias("rows"), F.countDistinct(KEY).alias("keys")).first()
    ours = sorted((f.name, f.dataType.simpleString()) for f in updates.schema.fields
                  if f.name not in ("load_date", transform.SOURCE_ROWS_COL))
    theirs = sorted(silver_fields)

    def check(name, passed, detail):
        return {"name": name, "passed": bool(passed), "detail": detail}

    return [
        check("rows read match USAspending's count (±1%)", abs(rows_read - rows_expected) <= tolerance,
              f"read {rows_read:,}, USAspending reported {rows_expected:,}"),
        check("one row per transaction key", stats["rows"] == stats["keys"],
              f"{stats['rows']:,} rows, {stats['keys']:,} distinct keys"),
        check("same columns and types as silver", ours == theirs,
              f"only in updates: {sorted(set(ours) - set(theirs))}; "
              f"only in silver: {sorted(set(theirs) - set(ours))}"),
    ]


def apply_updates(base: DataFrame, updates: DataFrame, key: str = KEY) -> DataFrame:
    """Current silver: the base table with the nightly updates laid over it.

    For each transaction key the version with the newest `last_modified_date` wins; on a tie the
    later `load_date` wins and an update beats the base row. Keys that never appear in `updates` pass
    straight through (only touched keys are shuffled). Returns exactly the base table's columns.
    """
    cols = base.columns
    upd = updates.select(*cols, F.col("load_date").cast("string").alias("_load"))
    touched = upd.select(key).distinct()
    untouched = base.join(touched, key, "left_anti")
    candidates = (base.join(touched, key, "left_semi")
                  .withColumn("_load", F.lit(None).cast("string"))
                  .unionByName(upd))
    newest_first = Window.partitionBy(key).orderBy(F.col("last_modified_date").desc_nulls_last(),
                                                   F.col("_load").desc_nulls_last())
    newest = (candidates.withColumn("_rn", F.row_number().over(newest_first))
              .filter(F.col("_rn") == 1).select(*cols))
    return untouched.unionByName(newest)
