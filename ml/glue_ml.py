"""AWS Glue job: train the contract-risk models, save them, and score contracts as gold Iceberg tables.

Reads `fedspend_gold.contract_awards` (plus termination actions from silver contracts). Models: four
yes/no scores (any termination, for convenience, for default, value went down), days to
termination, and final/starting value ratio. Three modes (`--mode`):

  evaluate  the published evaluation: train on awards made before TEST_FROM_FY, test on later
            ones, write `contract_risk_predictions` (one row per award from TEST_FROM_FY on).
            The report's numbers come from this table (tag report_2026_12).
  train     monthly retrain (the 10th): a moving window. Test on the newest fiscal year whose awards
            all have a two-year outcome, train on every year before it. Saves the models to
            s3://<bucket>/gold/_models/<YYYY-MM-DD>/ (old months are kept), rescored every award
            from the test year on into `contract_risk_scores`, then points gold/_models/latest.json
            at the new models (only if every check passed).
  score     nightly, after the live gold run: loads the latest saved models and scores only awards
            that have no score yet (newly signed contracts), appending them to `contract_risk_scores`.

Metrics and checks go to s3://<bucket>/_quality/ml/<run_id>.json; the job fails if a check fails.
Old table versions are expired after the checks pass (see gold/versions.py).

Same Glue settings and role as the gold job (Iceberg enabled; reads silver and gold, writes gold/).
"""
import argparse
import datetime as dt
import json
import sys

from pyspark import StorageLevel
from pyspark.sql import functions as F

from gold import glue_gold
from gold.glue_gold import build_session, put_json, table_name
from ml import transform

BUCKET = "fedspend"
TEST_FROM_FY = 2022  # published evaluation: train FY2007-2021, test FY2022 onward
OUTPUT = "contract_risk_predictions"  # published evaluation
SCORES = "contract_risk_scores"       # production scores, kept current by train + score
MODELS_PREFIX = "gold/_models"
SURVIVAL, AMOUNT = "days_to_termination", "value_ratio"
MODEL_NAMES = [*transform.LABELS, SURVIVAL, AMOUNT]
PREDICTION_COLUMNS = [*transform.LABELS.values(), "days_to_1pct_termination_risk", "predicted_value_ratio"]


# ---------------------------------------------------------------- training and scoring
def train(feats, as_of, test_fy) -> tuple:
    """Fit every model on awards made before `test_fy`; test on later awards with a known outcome.

    Returns ({model name: PipelineModel}, metrics dict).
    """
    train_rows, test_rows = transform.split_by_fy(transform.labels(feats, as_of), test_fy)
    models, metrics = {}, {}
    for label in transform.LABELS:
        models[label] = transform.fit(train_rows, label)
        metrics[label] = transform.evaluate(models[label], test_rows, label)
    survival_train, _ = transform.split_by_fy(transform.survival_times(feats, as_of), test_fy)
    models[SURVIVAL] = transform.fit_survival(survival_train)
    metrics[SURVIVAL] = transform.evaluate_survival(models[SURVIVAL], test_rows)
    models[AMOUNT] = transform.fit_amount(train_rows)
    metrics[AMOUNT] = transform.evaluate_amount(models[AMOUNT], test_rows)
    return models, metrics


def score_all(models: dict, df):
    """Add every prediction column; returns key, first_fy and the predictions."""
    for label, out_col in transform.LABELS.items():
        df = transform.score(models[label], df, out_col)
    df = transform.score_survival(models[SURVIVAL], df)
    df = transform.score_amount(models[AMOUNT], df)
    return df.select(transform.KEY, "first_fy", *PREDICTION_COLUMNS)


def stamp(predictions, version: str, scored_at):
    """Record which saved models produced each score, and when."""
    return (predictions.withColumn("model_version", F.lit(version))
            .withColumn("scored_at", F.lit(scored_at).cast("timestamp")))


def run(awards, contracts, as_of) -> tuple:
    """Published evaluation: train, test and score. Returns (predictions DataFrame, metrics dict)."""
    feats = (transform.features(transform.with_termination_type(awards, contracts))
             .persist(StorageLevel.MEMORY_AND_DISK))
    models, metrics = train(feats, as_of, TEST_FROM_FY)
    return score_all(models, feats.filter(F.col("first_fy") >= TEST_FROM_FY)), metrics


def scoring_features(awards):
    """Award-time features for scoring. Outcomes are not needed, so silver is not read."""
    return transform.features(awards.withColumn("termination_type", F.lit(None).cast("string")))


# ---------------------------------------------------------------- saved models
def model_version(now) -> str:
    return now.strftime("%Y-%m-%d")


def model_path(bucket: str, version: str, name: str) -> str:
    return f"s3://{bucket}/{MODELS_PREFIX}/{version}/{name}"


def latest_key() -> str:
    return f"{MODELS_PREFIX}/latest.json"


def save_models(models: dict, bucket: str, version: str):
    for name, model in models.items():
        model.write().overwrite().save(model_path(bucket, version, name))


def load_models(bucket: str, version: str) -> dict:
    from pyspark.ml import PipelineModel
    return {name: PipelineModel.load(model_path(bucket, version, name)) for name in MODEL_NAMES}


def get_json(bucket: str, key: str) -> dict:
    import boto3
    return json.loads(boto3.client("s3").get_object(Bucket=bucket, Key=key)["Body"].read())


# ---------------------------------------------------------------- checks
def prediction_checks(written) -> dict:
    ok = F.col(transform.KEY).isNotNull() & (F.col("days_to_1pct_termination_risk") > 0) & (
        F.col("predicted_value_ratio") > 0)
    for col in transform.LABELS.values():
        ok = ok & F.col(col).between(0, 1)
    rows, keys, bad = written.agg(F.count(F.lit(1)), F.countDistinct(transform.KEY),
                                  F.sum(F.when(ok, 0).otherwise(1))).first()
    return rows, {"one row per award key": rows == keys, "no null keys, predictions in range": not bad}


def finish(spark, bucket, run_id, report, table):
    """Write the report; fail on a failed check; otherwise expire the table's old versions."""
    put_json(bucket, f"_quality/ml/{run_id}.json", report)
    print(json.dumps(report, indent=2, default=str))
    if not all(report["checks"].values()):
        raise RuntimeError(f"ml data-quality checks failed: {report['checks']}")
    glue_gold.expire_old_versions(spark, [table])  # only after every check passed


# ---------------------------------------------------------------- modes
def evaluate_mode(spark, bucket, run_id):
    awards = spark.table(table_name("contract_awards"))
    contracts = spark.read.parquet(f"s3://{bucket}/silver/contracts/")
    as_of = awards.agg(F.max("last_action_date")).first()[0]
    predictions, metrics = run(awards, contracts, as_of)
    glue_gold.write_iceberg(predictions, OUTPUT, "first_fy")  # keeps the report's tagged version
    rows, checks = prediction_checks(spark.table(table_name(OUTPUT)))
    report = {"run_id": run_id, "mode": "evaluate", "as_of": as_of, "test_from_fy": TEST_FROM_FY,
              "rows": rows, "metrics": metrics, "checks": checks}
    finish(spark, bucket, run_id, report, OUTPUT)


def train_mode(spark, bucket, run_id, now):
    awards = spark.table(table_name("contract_awards"))
    contracts = spark.read.parquet(f"s3://{bucket}/silver/contracts/")
    as_of = awards.agg(F.max("last_action_date")).first()[0]
    test_fy = transform.latest_mature_fy(as_of)
    feats = (transform.features(transform.with_termination_type(awards, contracts))
             .persist(StorageLevel.MEMORY_AND_DISK))
    models, metrics = train(feats, as_of, test_fy)
    version = model_version(now)
    save_models(models, bucket, version)
    scores = stamp(score_all(models, feats.filter(F.col("first_fy") >= test_fy)), version, now)
    glue_gold.write_iceberg(scores, SCORES, "first_fy")
    rows, checks = prediction_checks(spark.table(table_name(SCORES)))
    info = {"version": version, "trained_at": now, "as_of": as_of, "test_fy": test_fy,
            "trained_on": f"awards made before FY{test_fy}", "metrics": metrics,
            "model_path": model_path(bucket, version, "")}
    put_json(bucket, f"{MODELS_PREFIX}/{version}/model_info.json", info)
    if all(checks.values()):
        put_json(bucket, latest_key(), info)  # the nightly run uses these models from now on
    report = {"run_id": run_id, "mode": "train", **info, "rows": rows, "checks": checks}
    finish(spark, bucket, run_id, report, SCORES)


def score_mode(spark, bucket, run_id, now):
    info = get_json(bucket, latest_key())
    name = table_name(SCORES)
    if not spark.catalog.tableExists(name):
        raise RuntimeError(f"{name} does not exist yet: run this job with --mode train first")
    awards = spark.table(table_name("contract_awards"))
    new = transform.unscored(scoring_features(awards), spark.table(name), info["test_fy"])
    new = new.persist(StorageLevel.MEMORY_AND_DISK)
    added = new.count()
    if added:
        scored = stamp(score_all(load_models(bucket, info["version"]), new), info["version"], now)
        scored.writeTo(name).append()
    rows, checks = prediction_checks(spark.table(name))
    report = {"run_id": run_id, "mode": "score", "model_version": info["version"],
              "test_fy": info["test_fy"], "new_awards_scored": added, "rows": rows, "checks": checks}
    finish(spark, bucket, run_id, report, SCORES)


def parse_args(argv):
    p = argparse.ArgumentParser()
    p.add_argument("--mode", choices=["evaluate", "train", "score"], default="evaluate")
    p.add_argument("--bucket", default=BUCKET)
    args, _ = p.parse_known_args(argv)  # Glue adds its own arguments
    return args


def main(argv=None):
    args = parse_args(sys.argv[1:] if argv is None else argv)
    spark = build_session(args.bucket)
    now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    run_id = now.strftime(f"{args.mode}-%Y%m%dT%H%M%SZ")
    if args.mode == "evaluate":
        evaluate_mode(spark, args.bucket, run_id)
    elif args.mode == "train":
        train_mode(spark, args.bucket, run_id, now)
    else:
        score_mode(spark, args.bucket, run_id, now)


if __name__ == "__main__":
    main()
