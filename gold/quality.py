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


def check_cpi(cpi: DataFrame) -> list:
    rows = {r["fy"]: r["months"] for r in cpi.collect()}
    full = sorted(fy for fy, m in rows.items() if m == 12)
    return [_check("cpi_fy: complete fiscal years 2007-2026", full == list(range(FIRST_FY, LAST_FY + 1)),
                   f"years with 12 months: {full[:3]}...{full[-3:]}" if full else "none")]
