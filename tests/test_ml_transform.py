"""ML features, labels and the year split, on gold award rows built from hand-written silver rows.

Building the awards with gold.transform.contract_awards doubles as the schema contract test: if gold
drops or renames a column the models need, these tests fail.
"""
import datetime as dt
import math
from decimal import Decimal as D

import pytest
from pyspark.sql import functions as F
from test_gold_transform import CONTRACT_SCHEMA, _contract, _rows

from gold import transform as gold
from ml import glue_ml, transform

pytestmark = pytest.mark.spark

AS_OF = dt.date(2026, 9, 30)


def _award(name, start, value="1000.00", terminated_after=None, value_change=None,
           termination="TERMINATE FOR CONVENIENCE (COMPLETE OR PARTIAL)", **kw):
    """Base award row plus optional termination / value-change modifications."""
    fy = start.year + (start.month >= 10)
    rows = [_contract(f"{name}-0", name, start, fy, "100.00", is_base_award=True, recipient_key="P",
                      recipient_name="VENDOR", naics_code="541330", base_and_all_options_value=D(value),
                      potential_total_value_of_award=D(value), **kw)]
    if terminated_after is not None:
        rows.append(_contract(f"{name}-T", name, start + dt.timedelta(days=terminated_after), fy, "-50.00",
                              recipient_key="P", recipient_name="VENDOR", naics_code="541330",
                              action_type=termination, is_terminated=True, is_deobligation=True,
                              potential_total_value_of_award=D(value) + D(value_change or "0")))
    if value_change is not None:
        rows.append(_contract(f"{name}-V", name, start + dt.timedelta(days=30), fy, "0.00",
                              recipient_key="P", recipient_name="VENDOR", naics_code="541330",
                              base_and_all_options_value=D(value_change),
                              potential_total_value_of_award=D(value) + D(value_change)))
    return rows


DEFAULT = "TERMINATE FOR DEFAULT (COMPLETE OR PARTIAL)"


@pytest.fixture(scope="module")
def silver_and_gold(spark):
    """(silver contracts, gold contract_awards) for the same hand-written awards."""
    rows = []
    rows += _award("CONT_AWD_FAST", dt.date(2020, 1, 1), terminated_after=100)
    rows += _award("CONT_AWD_FAILED", dt.date(2020, 1, 1), terminated_after=100, termination=DEFAULT)
    rows += _award("CONT_AWD_SLOW", dt.date(2020, 1, 1), terminated_after=1000)   # after the horizon
    rows += _award("CONT_AWD_CUT", dt.date(2020, 1, 1), value_change="-400.00")
    rows += _award("CONT_AWD_GREW", dt.date(2020, 1, 1), value_change="400.00")
    rows += _award("CONT_AWD_NEW", dt.date(2026, 1, 1))                           # outcome not known yet
    rows += _award("CONT_IDV_VEHICLE", dt.date(2020, 1, 1))
    rows.append(_contract("OLD-1", "CONT_AWD_OLD", dt.date(2020, 1, 1), 2020, "5.00", recipient_key="P",
                          recipient_name="VENDOR", naics_code="541330"))          # base predates the data
    # Enough awards in every year FY2018-2025 to train on: not-competed ones get cancelled and cut,
    # and every fourth award is terminated for default.
    for i in range(80):
        risky, failed = i % 4 == 0, i % 4 == 1
        rows += _award(f"CONT_AWD_{i}", dt.date(2018 + i % 8, 3, 1), value=f"{1000 + i}.00",
                       terminated_after=200 if risky else 300 if failed else None,
                       termination=DEFAULT if failed else "TERMINATE FOR CONVENIENCE (COMPLETE OR PARTIAL)",
                       value_change="-100.00" if risky else None,
                       extent_competed_code="C" if risky else "B" if failed else "A",
                       number_of_offers_received=1 + i % 5)
    contracts = spark.createDataFrame(_rows(CONTRACT_SCHEMA, rows), CONTRACT_SCHEMA).cache()
    cpi = spark.createDataFrame([(fy, 1.0) for fy in range(2007, 2027)], "fy int, to_fy2026_factor double")
    return contracts, gold.contract_awards(contracts, cpi).cache()


@pytest.fixture(scope="module")
def awards(silver_and_gold):
    contracts, gold_awards = silver_and_gold
    return transform.with_termination_type(gold_awards, contracts).cache()


@pytest.fixture(scope="module")
def labelled(awards):
    return {r[transform.KEY]: r for r in transform.labels(transform.features(awards), AS_OF).collect()}


def test_features_skip_vehicles_and_awards_whose_base_predates_the_data(awards):
    keys = {r[transform.KEY] for r in transform.features(awards).collect()}
    assert "CONT_AWD_FAST" in keys and "CONT_AWD_NEW" in keys
    assert not {"CONT_IDV_VEHICLE", "CONT_AWD_OLD"} & keys


def test_features_never_include_outcome_columns():
    leaky = {"is_terminated_ever", "deobligated", "value_growth_ratio", "total_obligation", "last_fy",
             "modifications", "actions", "recipient_key", *transform.OUTCOMES}
    assert not leaky & set(transform.FEATURES)


def test_termination_counts_only_within_the_horizon(labelled):
    assert labelled["CONT_AWD_FAST"]["label_terminated"] == 1.0
    assert labelled["CONT_AWD_SLOW"]["label_terminated"] == 0.0
    assert labelled["CONT_AWD_GREW"]["label_terminated"] == 0.0


def test_termination_is_split_into_convenience_and_default(labelled):
    fast, failed, slow = labelled["CONT_AWD_FAST"], labelled["CONT_AWD_FAILED"], labelled["CONT_AWD_SLOW"]
    assert (fast["label_terminated_convenience"], fast["label_terminated_default"]) == (1.0, 0.0)
    assert (failed["label_terminated_convenience"], failed["label_terminated_default"]) == (0.0, 1.0)
    assert failed["label_terminated"] == 1.0
    assert (slow["label_terminated_convenience"], slow["label_terminated_default"]) == (0.0, 0.0)


def test_value_down_means_final_value_below_starting_value(labelled):
    assert labelled["CONT_AWD_CUT"]["label_value_down"] == 1.0
    assert labelled["CONT_AWD_GREW"]["label_value_down"] == 0.0


def test_value_ratio_label_is_the_log_of_final_over_starting_value(labelled):
    assert labelled["CONT_AWD_CUT"]["label_log_value_ratio"] == pytest.approx(math.log(0.6))
    assert labelled["CONT_AWD_GREW"]["label_log_value_ratio"] == pytest.approx(math.log(1.4))
    assert labelled["CONT_AWD_SLOW"]["label_log_value_ratio"] == pytest.approx(0.0)


def test_survival_time_runs_to_termination_or_to_the_end_of_the_data(awards):
    rows = {r[transform.KEY]: r
            for r in transform.survival_times(transform.features(awards), AS_OF).collect()}
    assert (rows["CONT_AWD_FAST"]["duration_days"], rows["CONT_AWD_FAST"]["event"]) == (100.0, 1.0)
    assert (rows["CONT_AWD_SLOW"]["duration_days"], rows["CONT_AWD_SLOW"]["event"]) == (1000.0, 1.0)
    new = rows["CONT_AWD_NEW"]                           # too recent to label, still usable here
    assert (new["duration_days"], new["event"]) == ((AS_OF - dt.date(2026, 1, 1)).days, 0.0)


def test_awards_too_recent_to_have_an_outcome_are_not_labelled(labelled):
    assert "CONT_AWD_NEW" not in labelled


def test_split_by_fiscal_year_has_no_future_leakage(awards):
    train, test = transform.split_by_fy(transform.labels(transform.features(awards), AS_OF), 2022)
    assert train.agg(F.max("first_fy")).first()[0] == 2021
    assert test.agg(F.min("first_fy")).first()[0] == 2022
    assert train.join(test, transform.KEY).count() == 0


def test_fit_rejects_training_data_with_a_single_outcome(awards):
    one_class = transform.labels(transform.features(awards), AS_OF).filter(F.col("label_terminated") == 0)
    with pytest.raises(ValueError, match="both outcomes"):
        transform.fit(one_class, "label_terminated")


def test_smoke_train_and_score_every_award_from_the_test_years(silver_and_gold):
    contracts, gold_awards = silver_and_gold
    predictions, metrics = glue_ml.run(gold_awards, contracts, AS_OF)
    rows = predictions.collect()
    assert {r[transform.KEY] for r in rows} >= {"CONT_AWD_NEW", "CONT_AWD_4"}   # FY2026 and FY2022 awards
    assert min(r["first_fy"] for r in rows) == glue_ml.TEST_FROM_FY
    for label, out_col in transform.LABELS.items():
        assert all(0.0 <= r[out_col] <= 1.0 for r in rows)
        assert metrics[label]["test_rows"] > 0 and 0.0 <= metrics[label]["areaUnderPR"] <= 1.0
    assert all(0 < r["days_to_1pct_termination_risk"] <= transform.MAX_DAYS for r in rows)
    assert all(r["predicted_value_ratio"] > 0 for r in rows)
    assert 0.0 <= metrics["days_to_termination"]["areaUnderROC"] <= 1.0
    assert metrics["value_ratio"]["test_rows"] > 0 and metrics["value_ratio"]["rmse"] >= 0


# ---------------------------------------------------------------- monthly retrain and nightly scoring
def test_unscored_picks_only_awards_from_the_window_without_a_score(silver_and_gold):
    _, gold_awards = silver_and_gold
    feats = glue_ml.scoring_features(gold_awards)
    scored = feats.filter((F.col("first_fy") >= 2024) & (F.col(transform.KEY) != "CONT_AWD_NEW"))
    new = transform.unscored(feats, scored, 2024)
    assert [r[transform.KEY] for r in new.collect()] == ["CONT_AWD_NEW"]


def test_monthly_models_are_saved_reloaded_and_score_new_awards_the_same(silver_and_gold, tmp_path,
                                                                         monkeypatch):
    contracts, gold_awards = silver_and_gold
    test_fy = transform.latest_mature_fy(AS_OF)
    assert test_fy == 2024
    feats = transform.features(transform.with_termination_type(gold_awards, contracts)).cache()
    models, metrics = glue_ml.train(feats, AS_OF, test_fy)
    assert set(models) == set(glue_ml.MODEL_NAMES)
    assert all(metrics[label]["test_rows"] > 0 for label in transform.LABELS)  # FY2024 awards held out

    monkeypatch.setattr(glue_ml, "model_path", lambda bucket, version, name: str(tmp_path / version / name))
    glue_ml.save_models(models, "bucket", "2026-12-10")
    loaded = glue_ml.load_models("bucket", "2026-12-10")
    new = glue_ml.scoring_features(gold_awards).filter(F.col(transform.KEY) == "CONT_AWD_NEW")
    before = glue_ml.score_all(models, new).first()
    after = glue_ml.stamp(glue_ml.score_all(loaded, new), "2026-12-10", dt.datetime(2026, 12, 10, 7)).first()
    for col in glue_ml.PREDICTION_COLUMNS:
        assert after[col] == pytest.approx(before[col])
    assert after["model_version"] == "2026-12-10" and after["scored_at"] == dt.datetime(2026, 12, 10, 7)
