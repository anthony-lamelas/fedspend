"""Gold data-quality checks: every gold table must reconcile with silver to the cent."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from gold.transform import FIRST_FY, LAST_FY


def totals(df: DataFrame, keys: list, amount: str) -> dict:
    rows = df.groupBy(*keys).agg(F.sum(amount).alias("t")).collect()
    return {tuple(r[k] for k in keys): r["t"] for r in rows}


def _check(name, passed, detail=""):
    return {"name": name, "passed": bool(passed), "detail": detail}


def compare(name: str, got: dict, expected: dict) -> dict:
    """Exact equality per key; reports up to 5 differences."""
    keys = set(got) | set(expected)
    diffs = {str(k): (got.get(k), expected.get(k))
             for k in sorted(keys, key=str) if got.get(k) != expected.get(k)}
    return _check(name, not diffs, f"{len(diffs)} differences, e.g. {dict(list(diffs.items())[:5])}"
                  if diffs else f"{len(keys)} groups match")


def check_summary(name: str, gold_df: DataFrame, txn: DataFrame, by=("fy", "category")) -> list:
    keys = list(by)
    return [compare(f"{name}: obligations reconcile with silver by {'/'.join(keys)}",
                    totals(gold_df, keys, "obligations"), totals(txn, keys, "federal_action_obligation")),
            _check(f"{name}: no null category or fiscal year",
                   gold_df.filter(F.col("category").isNull() | F.col("fy").isNull()).limit(1).count() == 0)]


def check_award_rollup(name: str, awards: DataFrame, silver: DataFrame, award_key: str) -> list:
    got_rows, got_total = awards.agg(F.count(F.lit(1)), F.sum("total_obligation")).first()
    exp_rows, exp_total = silver.agg(F.countDistinct(award_key), F.sum("federal_action_obligation")).first()
    return [_check(f"{name}: one row per distinct award key", got_rows == exp_rows,
                   f"{got_rows} rows vs {exp_rows} award keys"),
            _check(f"{name}: total obligations reconcile with silver", got_total == exp_total,
                   f"{got_total} vs {exp_total}")]


MIN_CPI_MONTHS = 11  # BLS never published October 2025 CPI (government shutdown), so FY2026 has 11


def check_cpi(cpi: DataFrame) -> list:
    rows = {r["fy"]: r["months"] for r in cpi.collect()}
    years = list(range(FIRST_FY, LAST_FY + 1))  # a year in progress (after LAST_FY) may have fewer months
    short = {fy: rows.get(fy, 0) for fy in years if rows.get(fy, 0) < 12}
    ok = all(rows.get(fy, 0) >= MIN_CPI_MONTHS for fy in years)
    return [_check(f"cpi_fy: every fiscal year 2007-2026 has at least {MIN_CPI_MONTHS} months", ok,
                   f"years with fewer than 12 months: {short}" if short else "all years have 12 months")]
