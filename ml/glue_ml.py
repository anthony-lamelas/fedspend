"""AWS Glue job: train the contract-risk models and write predictions as a gold Iceberg table.

Reads `fedspend_gold.contract_awards` (plus termination actions from silver contracts), trains on
awards made before TEST_FROM_FY, tests on later awards, and writes
`fedspend_gold.contract_risk_predictions`: one row per award made from TEST_FROM_FY on, including
recent ones whose outcome is not known yet. Models: four yes/no scores (any termination, for
convenience, for default, value went down), days to termination, and final/starting value ratio.
Metrics and checks go to s3://fedspend/_quality/ml/<run_id>.json; the job fails if a check fails.

Same Glue settings and role as the gold job (Iceberg enabled; reads silver and gold, writes gold/).
"""
import datetime as dt
import json

from pyspark import StorageLevel
from pyspark.sql import functions as F

from gold.glue_gold import build_session, put_json, table_name
from ml import transform

BUCKET = "fedspend"
TEST_FROM_FY = 2022  # train FY2007-2021, test FY2022 onward
OUTPUT = "contract_risk_predictions"
PREDICTION_COLUMNS = [*transform.LABELS.values(), "days_to_1pct_termination_risk", "predicted_value_ratio"]


def run(awards, contracts, as_of) -> tuple:
    """Train, test and score. Returns (predictions DataFrame, metrics dict)."""
    feats = (transform.features(transform.with_termination_type(awards, contracts))
             .persist(StorageLevel.MEMORY_AND_DISK))
    train, test = transform.split_by_fy(transform.labels(feats, as_of), TEST_FROM_FY)
    predictions = feats.filter(F.col("first_fy") >= TEST_FROM_FY)
    metrics = {}
    for label, out_col in transform.LABELS.items():
        model = transform.fit(train, label)
        metrics[label] = transform.evaluate(model, test, label)
        predictions = transform.score(model, predictions, out_col)

    survival_train, _ = transform.split_by_fy(transform.survival_times(feats, as_of), TEST_FROM_FY)
    model = transform.fit_survival(survival_train)
    metrics["days_to_termination"] = transform.evaluate_survival(model, test)
    predictions = transform.score_survival(model, predictions)

    model = transform.fit_amount(train)
    metrics["value_ratio"] = transform.evaluate_amount(model, test)
    predictions = transform.score_amount(model, predictions)
    return predictions.select(transform.KEY, "first_fy", *PREDICTION_COLUMNS), metrics


def main():
    spark = build_session(BUCKET)
    run_id = dt.datetime.now(dt.timezone.utc).strftime("run-%Y%m%dT%H%M%SZ")
    awards = spark.table(table_name("contract_awards"))
    contracts = spark.read.parquet(f"s3://{BUCKET}/silver/contracts/")
    as_of = awards.agg(F.max("last_action_date")).first()[0]
    predictions, metrics = run(awards, contracts, as_of)
    (predictions.writeTo(table_name(OUTPUT)).using("iceberg").partitionedBy(F.col("first_fy"))
     .createOrReplace())

    written = spark.table(table_name(OUTPUT))  # verify what was actually written
    ok = F.col(transform.KEY).isNotNull() & (F.col("days_to_1pct_termination_risk") > 0) & (
        F.col("predicted_value_ratio") > 0)
    for col in transform.LABELS.values():
        ok = ok & F.col(col).between(0, 1)
    rows, keys, bad = written.agg(F.count(F.lit(1)), F.countDistinct(transform.KEY),
                                  F.sum(F.when(ok, 0).otherwise(1))).first()
    checks = {"one row per award key": rows == keys, "no null keys, predictions in range": not bad}
    report = {"run_id": run_id, "as_of": as_of, "test_from_fy": TEST_FROM_FY, "rows": rows,
              "metrics": metrics, "checks": checks}
    put_json(BUCKET, f"_quality/ml/{run_id}.json", report)
    print(json.dumps(report, indent=2, default=str))
    if not all(checks.values()):
        raise RuntimeError(f"ml data-quality checks failed: {checks}")


if __name__ == "__main__":
    main()
