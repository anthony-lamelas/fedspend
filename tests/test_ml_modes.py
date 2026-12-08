"""Unit tests for the ML job's schedule logic: moving window, model paths, modes (no Spark, no AWS)."""
import datetime as dt

import pytest

from ml import glue_ml, transform


@pytest.mark.parametrize("as_of, fy", [
    (dt.date(2026, 12, 6), 2024),   # FY2025 awards signed in September 2025 are not two years old yet
    (dt.date(2026, 9, 30), 2024),   # the last FY2024 award turns two on this day
    (dt.date(2026, 9, 29), 2023),
    (dt.date(2025, 9, 29), 2023),   # 730 days after 2023-09-30 is 2025-09-29 (2024 is a leap year)
    (dt.date(2025, 9, 28), 2022),
    (dt.date(2027, 10, 1), 2025),
])
def test_latest_mature_fy_is_the_newest_year_whose_awards_all_had_two_years(as_of, fy):
    assert transform.latest_mature_fy(as_of) == fy


def test_models_go_to_dated_folders_and_latest_points_at_one():
    assert glue_ml.model_version(dt.datetime(2026, 12, 10, 7, 0)) == "2026-12-10"
    assert glue_ml.model_path("fedspend", "2026-12-10", "label_terminated") == \
        "s3://fedspend/gold/_models/2026-12-10/label_terminated"
    assert glue_ml.latest_key() == "gold/_models/latest.json"
    assert len(glue_ml.MODEL_NAMES) == len(set(glue_ml.MODEL_NAMES)) == 6


def test_mode_defaults_to_the_published_evaluation_and_ignores_glue_arguments():
    assert glue_ml.parse_args([]).mode == "evaluate"
    args = glue_ml.parse_args(["--JOB_ID", "j_1", "--mode", "score", "--job-bookmark-option", "x"])
    assert (args.mode, args.bucket) == ("score", "fedspend")
    with pytest.raises(SystemExit):
        glue_ml.parse_args(["--mode", "retrain"])


@pytest.mark.parametrize("mode", ["evaluate", "train", "score"])
def test_main_runs_the_requested_mode(monkeypatch, mode):
    called = []
    monkeypatch.setattr(glue_ml, "build_session", lambda bucket: "spark")
    monkeypatch.setattr(glue_ml, "evaluate_mode", lambda *a: called.append("evaluate"))
    monkeypatch.setattr(glue_ml, "train_mode", lambda *a: called.append("train"))
    monkeypatch.setattr(glue_ml, "score_mode", lambda *a: called.append("score"))
    glue_ml.main(["--mode", mode])
    assert called == [mode]


def _finish(monkeypatch, checks):
    written, expired = [], []
    monkeypatch.setattr(glue_ml, "put_json", lambda bucket, key, obj: written.append(key))
    monkeypatch.setattr(glue_ml.glue_gold, "expire_old_versions", lambda sp, tables: expired.extend(tables))
    report = {"run_id": "score-1", "checks": checks}
    return written, expired, report


def test_finish_expires_old_versions_only_after_every_check_passed(monkeypatch):
    written, expired, report = _finish(monkeypatch, {"a": True, "b": True})
    glue_ml.finish("spark", "fedspend", "score-1", report, glue_ml.SCORES)
    assert written == ["_quality/ml/score-1.json"] and expired == [glue_ml.SCORES]


def test_finish_fails_and_keeps_old_versions_when_a_check_fails(monkeypatch):
    written, expired, report = _finish(monkeypatch, {"a": True, "b": False})
    with pytest.raises(RuntimeError, match="checks failed"):
        glue_ml.finish("spark", "fedspend", "score-1", report, glue_ml.SCORES)
    assert written == ["_quality/ml/score-1.json"] and expired == []
