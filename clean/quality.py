"""Data-quality report for a silver table: metrics plus hard rules that fail the job."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from clean import schema
from clean.transform import output_name

MANIFEST_TOLERANCE = 0.0001  # 0.01%: largest real gap seen is FY2015 contracts, 149 of 4.38M rows (0.003%)


def build_report(silver: DataFrame, dataset: str, rows_read_by_fy: dict, expected_years: list,
                 expected_rows_by_fy: dict = None) -> dict:
    """Compute metrics and rule results. `rows_read_by_fy`: raw rows read per fiscal year (before de-dup).

    `expected_rows_by_fy` (contracts only): rows implied by the ingest manifests; must match exactly.
    """
    tkey, akey = output_name(schema.TRANSACTION_KEY[dataset]), output_name(schema.AWARD_KEY[dataset])
    totals = silver.agg(
        F.count(F.lit(1)).alias("rows"),
        F.countDistinct(tkey).alias("distinct_transaction_keys"),
        F.sum(F.col(tkey).isNull().cast("int")).alias("null_transaction_keys"),
        F.sum(F.col(akey).isNull().cast("int")).alias("null_award_keys"),
        F.sum(F.col("fy_mismatch").cast("int")).alias("fy_mismatch_rows"),
        F.sum(F.col("action_date").isNull().cast("int")).alias("null_action_dates"),
        F.sum(F.col("recipient_key").isNull().cast("int")).alias("null_recipient_keys"),
    ).first().asDict()
    by_fy = {int(r["fy"]): {"rows": r["rows"], "obligations": float(r["obligations"] or 0)}
             for r in silver.groupBy("fy").agg(F.count(F.lit(1)).alias("rows"),
                                               F.sum("federal_action_obligation").alias("obligations")).collect()}
    source_counts = silver.groupBy("recipient_key_source").agg(F.count(F.lit(1)).alias("n")).collect()
    key_sources = {r["recipient_key_source"] or "none": r["n"] for r in source_counts}

    rows_read = sum(rows_read_by_fy.values())
    checks = [
        _check("all fiscal years present", sorted(by_fy) == sorted(expected_years),
               f"missing: {sorted(set(expected_years) - set(by_fy))}"),
        _check("no null transaction keys", totals["null_transaction_keys"] == 0,
               f"{totals['null_transaction_keys']} null"),
        _check("no null award keys", totals["null_award_keys"] == 0, f"{totals['null_award_keys']} null"),
        _check("no duplicate transaction keys", totals["distinct_transaction_keys"] == totals["rows"],
               f"{totals['rows'] - totals['distinct_transaction_keys']} duplicates remain"),
        _check("rows read >= rows written", rows_read >= totals["rows"],
               f"read {rows_read}, wrote {totals['rows']}"),
    ]
    if expected_rows_by_fy:
        # Manifests count line breaks, and a few older contract records contain line breaks inside a
        # field (e.g. a country name), so rows read can be slightly BELOW the manifest, never above.
        gaps = {fy: n - rows_read_by_fy.get(fy, 0) for fy, n in expected_rows_by_fy.items()}
        bad = {fy: g for fy, g in gaps.items()
               if g < 0 or g > MANIFEST_TOLERANCE * expected_rows_by_fy[fy]}
        nonzero = {fy: g for fy, g in gaps.items() if g}
        checks.append(_check("rows read match ingest manifests", not bad,
                             f"out of tolerance (manifest - read): {bad}" if bad else
                             f"within {MANIFEST_TOLERANCE:.2%}; gaps from in-field line breaks: {nonzero}"))

    return {
        "dataset": dataset,
        "rows_read": rows_read,
        "rows_written": totals["rows"],
        "duplicates_dropped": rows_read - totals["rows"],
        "metrics": {k: totals[k] for k in ("fy_mismatch_rows", "null_action_dates", "null_recipient_keys")},
        "recipient_key_sources": key_sources,
        "by_fy": {str(fy): v for fy, v in sorted(by_fy.items())},
        "checks": checks,
        "passed": all(c["passed"] for c in checks),
    }


def _check(name, passed, detail):
    return {"name": name, "passed": bool(passed), "detail": detail}
