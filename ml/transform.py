"""ML transformations: pure functions, gold `contract_awards` in -> features, labels, split, models.

Everything is predicted only from what is known on the day a contract is awarded:
- yes/no (logistic regression), within HORIZON_DAYS of the award:
  `label_terminated` (any termination), `label_terminated_convenience` (the government cancelled),
  `label_terminated_default` (terminated for default or cause: the contractor failed), and
  `label_value_down` (final value ended below the starting value);
- when (survival regression): days from award to first termination;
- how much (linear regression): final value / starting value.
"""
import datetime as dt

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator, RegressionEvaluator
from pyspark.ml.feature import FeatureHasher
from pyspark.ml.functions import vector_to_array
from pyspark.ml.regression import AFTSurvivalRegression, LinearRegression
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from gold.transform import fiscal_month

KEY = "contract_award_unique_key"
HORIZON_DAYS = 730  # every award gets the same two years to fail, whatever year it started
LABELS = {  # yes/no label -> score column
    "label_terminated": "p_terminated",
    "label_terminated_convenience": "p_terminated_convenience",
    "label_terminated_default": "p_terminated_default",
    "label_value_down": "p_value_down",
}
# "When": terminations are rare, so a predicted termination date would be "never" for almost every
# contract. The useful number is how soon the risk of termination reaches this level.
RISK_LEVEL = 0.01
MAX_DAYS = 36500  # capped at 100 years, which reads as "never reaches that risk"
RATIO_CLIP = (0.01, 100.0)  # a few awards shrink to nothing or grow 1000x; clip so they don't dominate

# Known at award time (gold takes these from the base award row). Never add outcome columns here.
CATEGORICAL = ["awarding_agency_code", "awarding_sub_agency_name", "naics_code", "product_or_service_code",
               "award_type", "extent_competed_code", "type_of_set_aside", "type_of_contract_pricing",
               "place_state_code", "is_idv_order", "is_small_business", "award_fiscal_month"]
NUMERIC = ["log_starting_value", "log_base_obligation", "log_offers"]
FEATURES = CATEGORICAL + NUMERIC
OUTCOMES = ["first_termination_date", "termination_type", "final_value", "value_consistent"]


def _log(col):
    return F.log1p(F.greatest(F.col(col).cast("double"), F.lit(0.0)))


# ---------------------------------------------------------------- features and labels
def with_termination_type(awards: DataFrame, contracts: DataFrame) -> DataFrame:
    """Add `termination_type` (convenience | default) of each award's first termination, from silver.

    "default" covers terminations for default and for cause.
    """
    kind = F.when(F.upper(F.col("action_type")).contains("CONVENIENCE"), "convenience").otherwise("default")
    order = F.struct(F.col("action_date"), F.col("contract_transaction_unique_key"))
    first = (contracts.filter(F.col("is_terminated")).groupBy(KEY)
             .agg(F.min_by(kind, order).alias("termination_type")))
    return awards.join(F.broadcast(first), KEY, "left")  # few awards are ever terminated


def features(awards: DataFrame) -> DataFrame:
    """One row per ordinary contract whose base award is in the data, with award-time features."""
    return (awards
            .filter(F.col("base_in_data") & ~F.col("is_idv_vehicle") & (F.col("starting_value") > 0))
            .withColumn("award_fiscal_month", fiscal_month(F.col("first_action_date")))
            .withColumn("log_starting_value", _log("starting_value"))
            .withColumn("log_base_obligation", _log("base_obligation"))
            .withColumn("log_offers", _log("number_of_offers_received"))
            .select(KEY, "first_fy", "first_action_date", "starting_value", *OUTCOMES, *FEATURES))


def labels(feats: DataFrame, as_of) -> DataFrame:
    """Keep awards whose full horizon has passed by `as_of` (the last date in the data) and label them."""
    deadline = F.date_add(F.col("first_action_date"), HORIZON_DAYS)
    terminated = F.coalesce(F.col("first_termination_date") <= deadline, F.lit(False))

    def of_type(kind):
        return F.coalesce(terminated & (F.col("termination_type") == kind), F.lit(False)).cast("double")

    ratio = F.col("final_value").cast("double") / F.col("starting_value").cast("double")
    clipped_ratio = F.least(F.greatest(ratio, F.lit(RATIO_CLIP[0])), F.lit(RATIO_CLIP[1]))
    # shortcut: the value labels have no horizon (gold has no date for value changes), so older awards
    # had longer to change; upgrade by rolling up value changes within HORIZON_DAYS from silver.
    return (feats.filter(deadline <= F.lit(as_of))
            .withColumn("label_terminated", terminated.cast("double"))
            .withColumn("label_terminated_convenience", of_type("convenience"))
            .withColumn("label_terminated_default", of_type("default"))
            .withColumn("label_value_down",
                        F.when(F.col("value_consistent"),
                               (F.col("final_value") < F.col("starting_value")).cast("double")))
            .withColumn("label_log_value_ratio",
                        F.when(F.col("value_consistent"), F.log(clipped_ratio))))


def survival_times(feats: DataFrame, as_of) -> DataFrame:
    """Days from award to first termination (`event` = 1), or to `as_of` if never terminated (`event` = 0).

    Recent awards stay in: a contract not terminated yet still says "survived at least this long".
    """
    # shortcut: contracts that simply finished count as still running until `as_of`; upgrade by
    # carrying the period-of-performance end date into gold and stopping the clock there.
    end = F.coalesce(F.col("first_termination_date"), F.lit(as_of))
    return (feats
            .withColumn("duration_days",
                        F.greatest(F.datediff(end, F.col("first_action_date")), F.lit(1)).cast("double"))
            .withColumn("event", F.col("first_termination_date").isNotNull().cast("double")))


def latest_mature_fy(as_of) -> int:
    """Newest fiscal year whose awards have all had HORIZON_DAYS to play out by `as_of`.

    The monthly retrain tests on this year and trains on every year before it, so the window moves
    forward one year each October-ish, once the year's last awards reach two years of age.
    """
    fy = as_of.year + (as_of.month >= 10)
    while dt.date(fy, 9, 30) + dt.timedelta(days=HORIZON_DAYS) > as_of:
        fy -= 1
    return fy


def unscored(feats: DataFrame, scored: DataFrame, from_fy: int) -> DataFrame:
    """Awards made from `from_fy` on that have no score yet: what the nightly run scores."""
    return feats.filter(F.col("first_fy") >= from_fy).join(scored.select(KEY), KEY, "left_anti")


def split_by_fy(df: DataFrame, test_from_fy: int):
    """Train on awards made before `test_from_fy`, test on later ones (no future leakage)."""
    return df.filter(F.col("first_fy") < test_from_fy), df.filter(F.col("first_fy") >= test_from_fy)


# ---------------------------------------------------------------- models
def _pipeline(estimator, num_features=1 << 18) -> Pipeline:
    # Hashing copes with thousands of NAICS/product codes and with codes first seen at prediction time.
    return Pipeline(stages=[
        FeatureHasher(inputCols=FEATURES, outputCol="features", categoricalCols=["award_fiscal_month"],
                      numFeatures=num_features),
        estimator])


def _drop_model_columns(df: DataFrame) -> DataFrame:
    return df.drop("features", "rawPrediction", "probability", "prediction", "quantiles")


def fit(train: DataFrame, label: str) -> PipelineModel:
    """Yes/no model for one of LABELS."""
    df = train.filter(F.col(label).isNotNull())
    n, pos = df.agg(F.count(F.lit(1)), F.sum(label)).first()
    if not pos or pos == n:
        raise ValueError(f"{label}: training data needs both outcomes (rows={n}, positives={pos})")
    # the outcomes are rare, so positives are weighted up until the two classes balance
    weight = F.when(F.col(label) == 1, (n - pos) / pos).otherwise(1.0)
    model = LogisticRegression(labelCol=label, weightCol="weight", maxIter=50, regParam=0.01)
    return _pipeline(model).fit(df.withColumn("weight", weight))


def score(model: PipelineModel, df: DataFrame, out_col: str) -> DataFrame:
    """Add `out_col`, a 0-1 risk score. It ranks contracts; class weighting means it is not a true rate."""
    return _drop_model_columns(model.transform(df).withColumn(out_col, vector_to_array("probability")[1]))


def evaluate(model: PipelineModel, test: DataFrame, label: str) -> dict:
    scored = model.transform(test.filter(F.col(label).isNotNull())).cache()
    rows, positives = scored.agg(F.count(F.lit(1)), F.sum(label)).first()
    out = {"test_rows": rows, "test_positives": positives}
    if positives and positives < rows:  # the metrics are undefined when only one outcome is present
        for metric in ("areaUnderPR", "areaUnderROC"):
            out[metric] = BinaryClassificationEvaluator(labelCol=label, metricName=metric).evaluate(scored)
    scored.unpersist()
    return out


def fit_survival(train: DataFrame) -> PipelineModel:
    """"When" model on survival_times() rows: Weibull accelerated-failure-time regression."""
    # This model has no regularization, so it gets far fewer hash buckets than the yes/no models:
    # with terminations this rare, a bucket seen in a handful of awards would get a runaway weight.
    model = AFTSurvivalRegression(labelCol="duration_days", censorCol="event", maxIter=50,
                                  quantileProbabilities=[RISK_LEVEL], quantilesCol="quantiles")
    return _pipeline(model, num_features=1 << 12).fit(train)


def score_survival(model: PipelineModel, df: DataFrame) -> DataFrame:
    """Add `days_to_1pct_termination_risk`: days after award until the chance of termination reaches 1%."""
    days = F.least(vector_to_array("quantiles")[0], F.lit(float(MAX_DAYS)))
    return _drop_model_columns(model.transform(df).withColumn("days_to_1pct_termination_risk", days))


def evaluate_survival(model: PipelineModel, test: DataFrame) -> dict:
    """Does a shorter predicted time single out the awards that really were terminated in the horizon?"""
    scored = model.transform(test).withColumn("risk", -F.log(F.col("prediction"))).cache()
    rows, positives = scored.agg(F.count(F.lit(1)), F.sum("label_terminated")).first()
    out = {"test_rows": rows, "test_positives": positives, "weibull_scale": model.stages[-1].scale}
    if positives and positives < rows:
        for metric in ("areaUnderPR", "areaUnderROC"):
            out[metric] = BinaryClassificationEvaluator(
                labelCol="label_terminated", rawPredictionCol="risk", metricName=metric).evaluate(scored)
    scored.unpersist()
    return out


def fit_amount(train: DataFrame) -> PipelineModel:
    """"How much" model: log(final value / starting value), on awards with a consistent value history."""
    model = LinearRegression(labelCol="label_log_value_ratio", maxIter=50, regParam=0.01)
    return _pipeline(model).fit(train.filter(F.col("label_log_value_ratio").isNotNull()))


def score_amount(model: PipelineModel, df: DataFrame) -> DataFrame:
    """Add `predicted_value_ratio`: 1.0 = no change, 0.8 = ends 20% below the starting value."""
    return _drop_model_columns(model.transform(df).withColumn("predicted_value_ratio",
                                                              F.exp(F.col("prediction"))))


def evaluate_amount(model: PipelineModel, test: DataFrame) -> dict:
    """Errors are on the log ratio. r2 compares with always predicting the test average (0 = no better)."""
    scored = model.transform(test.filter(F.col("label_log_value_ratio").isNotNull())).cache()
    out = {"test_rows": scored.count()}
    if out["test_rows"]:
        for metric in ("rmse", "mae", "r2"):
            out[metric] = RegressionEvaluator(labelCol="label_log_value_ratio",
                                              metricName=metric).evaluate(scored)
    scored.unpersist()
    return out
