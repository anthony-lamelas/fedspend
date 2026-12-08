"""Nightly refresh: change files -> silver updates, the Glue job on a local lake, current silver for gold."""
import csv
import datetime as dt
import gzip

import pytest
from pyspark.sql import functions as F

from clean import transform as clean_transform
from live import glue_gold_live, glue_live, transform

pytestmark = pytest.mark.spark

RAW_COLS = ["contract_transaction_unique_key", "contract_award_unique_key", "action_date",
            "action_date_fiscal_year", "last_modified_date", "federal_action_obligation", "action_type",
            "modification_number"]


def _raw(spark, rows):
    return spark.createDataFrame(rows, ", ".join(f"{c} string" for c in RAW_COLS))


@pytest.fixture(scope="module")
def updates(spark):
    raw = _raw(spark, [
        ("T1", "A1", "2026-09-30", "2026", "2026-12-01 10:00:00", "100.00", "FUNDING ONLY ACTION", "1"),
        ("T2", "A2", "2026-10-01", "2027", "2026-12-02 10:00:00", "-50.00",
         "TERMINATE FOR CONVENIENCE (COMPLETE OR PARTIAL)", "2"),
        # an older copy of T2 in the same load
        ("T2", "A2", "2026-10-01", "2027", "2026-12-01 09:00:00", "-40.00", "CHANGE ORDER", "2"),
        ("T3", "A3", "2005-06-01", "2005", "2026-12-02 10:00:00", "1.00", None, "0"),  # before FY2007
        (None, "A4", "2026-11-01", "2027", "2026-12-02 10:00:00", "1.00", None, "0"),  # no key
        ("T5", "A5", "bad-date", "2024", "2026-12-02 10:00:00", "1.00", None, "0"),
    ])
    rows = transform.build_updates(raw, "2026-12-06").collect()
    return {r["contract_transaction_unique_key"]: r for r in rows}


def test_fiscal_year_comes_from_action_date_with_october_starting_the_next(updates):
    assert updates["T1"]["fy"] == 2026
    assert updates["T2"]["fy"] == 2027


def test_unparseable_action_date_falls_back_to_usaspendings_fiscal_year(updates):
    assert updates["T5"]["fy"] == 2024


def test_rows_before_fy2007_and_rows_without_a_key_are_dropped(updates):
    assert set(updates) == {"T1", "T2", "T5"}


def test_newest_version_wins_within_one_load_and_flags_are_built(updates):
    assert str(updates["T2"]["federal_action_obligation"]) == "-50.00"
    assert updates["T2"]["is_terminated"] is True and updates["T2"]["is_deobligation"] is True
    assert updates["T1"]["load_date"] == "2026-12-06"


def test_check_updates_passes_on_a_clean_load_and_catches_problems(spark):
    raw = _raw(spark, [("T1", "A1", "2026-09-30", "2026", "2026-12-01 10:00:00", "1.00", None, "0")])
    upd = transform.build_updates(raw, "2026-12-06")
    fields = [(f.name, f.dataType.simpleString()) for f in upd.schema.fields
              if f.name not in ("load_date", "_source_rows")]
    assert all(c["passed"] for c in transform.check_updates(upd, 1, 1, fields))
    drifted = transform.check_updates(upd, 1, 1, fields + [("new_col", "string")])
    assert [c["passed"] for c in drifted] == [True, True, False]
    assert transform.check_updates(upd, 1, 500, fields)[0]["passed"] is False


# ---------------------------------------------------------------- apply_updates
BASE_SCHEMA = "contract_transaction_unique_key string, last_modified_date timestamp, fy int, amount int"
K = "contract_transaction_unique_key"


def _ts(day, hour=0):
    return dt.datetime(2026, 12, day, hour)


def test_apply_updates_newest_version_wins_and_untouched_rows_pass_through(spark):
    base = spark.createDataFrame([
        ("K1", _ts(1), 2026, 10),   # replaced by a newer update
        ("K2", _ts(1), 2026, 20),   # untouched
        ("K3", _ts(5), 2026, 30),   # base is newer than the update: base stays
        (None, _ts(1), 2026, 40),   # null keys are never matched, always kept
    ], BASE_SCHEMA)
    updates = spark.createDataFrame([
        ("K1", _ts(3), 2026, 11, "2026-12-04"),
        ("K1", _ts(4), 2027, 12, "2026-12-05"),   # same key moved fiscal year in a later load
        ("K3", _ts(2), 2026, 31, "2026-12-05"),
        ("K9", _ts(3), 2027, 90, "2026-12-05"),   # brand-new transaction
    ], BASE_SCHEMA + ", load_date string")
    out = transform.apply_updates(base, updates)
    assert out.columns == base.columns
    got = sorted((r[K] or "", r["fy"], r["amount"]) for r in out.collect())
    assert got == [("", 2026, 40), ("K1", 2027, 12), ("K2", 2026, 20), ("K3", 2026, 30), ("K9", 2027, 90)]


def test_apply_updates_tie_goes_to_the_update_and_then_the_later_load(spark):
    base = spark.createDataFrame([("K1", _ts(1), 2026, 10)], BASE_SCHEMA)
    rows = [("K1", _ts(1), 2026, 11, "2026-12-04"), ("K1", _ts(1), 2026, 12, "2026-12-05")]
    updates = spark.createDataFrame(rows, BASE_SCHEMA + ", load_date string")
    assert [r["amount"] for r in transform.apply_updates(base, updates).collect()] == [12]


# ---------------------------------------------------------------- glue_live helpers
def test_pending_loads_takes_landed_contract_manifests_in_date_order():
    ms = [{"dataset": "contracts", "load_date": "2026-12-07", "status": "landed"},
          {"dataset": "contracts", "load_date": "2026-12-06", "status": "landed"},
          {"dataset": "contracts", "load_date": "2026-12-05", "status": "in_silver"},
          {"dataset": "contracts", "load_date": "2026-12-04", "status": "failed"}]
    assert [m["load_date"] for m in glue_live.pending_loads(ms, "pending")] == ["2026-12-06", "2026-12-07"]
    assert [m["load_date"] for m in glue_live.pending_loads(ms, "2026-12-05")] == ["2026-12-05"]


def test_updates_ddl_partitions_by_load_date():
    fields = [("k", "string"), ("fy", "int"), ("load_date", "string")]
    ddl = glue_live.updates_ddl(fields, "s3://fedspend/silver/contracts_updates/")
    assert "PARTITIONED BY (`load_date` string)" in ddl
    assert "`load_date`" not in ddl.split("PARTITIONED")[0]
    assert "IF NOT EXISTS fedspend_silver.contracts_updates" in ddl


# ---------------------------------------------------------------- the Glue job on a local lake
def _write_change_csv(lake, load_date, rows):
    folder = lake / "raw" / "changes" / "contracts" / f"load_date={load_date}"
    folder.mkdir(parents=True)
    with gzip.open(folder / "All_Contracts_PrimeTransactions_X_1.csv.gz", "wt", newline="") as f:
        w = csv.writer(f)
        w.writerow(RAW_COLS + ["transaction_description"])
        w.writerows(rows)
    return {"dataset": "contracts", "load_date": load_date, "rows": len(rows), "members": [{"name": "x"}]}


@pytest.fixture
def lake(spark, tmp_path):
    """A local lake with one base silver row (T1, FY2026, $100)."""
    root = tmp_path / "lake"
    base_raw = _raw(spark, [("T1", "A1", "2026-09-01", "2026", "2026-11-01 00:00:00", "100.00", None, "0")])
    (clean_transform.build_silver(base_raw.withColumn("fy", F.lit("2026")), "contracts")
     .drop(clean_transform.SOURCE_ROWS_COL).write.partitionBy("fy").parquet(f"{root.as_uri()}/silver/contracts/"))
    return root


def test_glue_job_writes_each_load_once_its_checks_pass_and_keeps_earlier_loads(spark, lake):
    uri = lake.as_uri()
    good = _write_change_csv(lake, "2026-12-06", [
        ("T1", "A1", "2026-09-01", "2026", "2026-12-05 00:00:00", "75.00", "CHANGE ORDER", "0",
         "line one\nline two"),
        ("T2", "A2", "2026-10-15", "2027", "2026-12-05 00:00:00", "5.00", None, "0", "plain")])
    bad = dict(_write_change_csv(lake, "2026-12-07", [
        ("T3", "A3", "2026-10-15", "2027", "2026-12-06 00:00:00", "1.00", None, "0", "x")]), rows=99)
    empty = {"dataset": "contracts", "load_date": "2026-12-05", "rows": 0, "members": []}

    checks, written, fields = glue_live.run_loads(spark, uri, [empty, good, bad])
    assert [w["load_date"] for w in written] == ["2026-12-05", "2026-12-06"]
    assert written[1] == {"load_date": "2026-12-06", "rows_read": 2, "rows_written": 2}
    assert [c["load_date"] for c in checks if not c["passed"]] == ["2026-12-07"]
    assert fields and ("load_date", "string") in fields

    later = _write_change_csv(lake, "2026-12-08", [
        ("T2", "A2", "2026-10-15", "2027", "2026-12-07 00:00:00", "6.00", None, "0", "plain")])
    glue_live.run_loads(spark, uri, [later])
    loads = spark.read.parquet(f"{uri}/silver/contracts_updates/")
    assert sorted(str(r["load_date"]) for r in loads.select("load_date").distinct().collect()) == \
        ["2026-12-06", "2026-12-08"]
    assert loads.filter("contract_transaction_unique_key = 'T1'").first()["transaction_description"] == \
        "line one\nline two"


# ---------------------------------------------------------------- what gold reads (live/glue_gold_live.py)
def _amounts(df):
    return {r[K]: str(r["federal_action_obligation"]) for r in df.collect()}


def test_gold_sees_base_silver_until_a_load_exists_then_current_silver(spark, lake):
    silver = f"{lake.as_uri()}/silver"
    session = glue_gold_live.CurrentSilverSession(spark, silver)
    assert _amounts(session.read.parquet(f"{silver}/contracts/")) == {"T1": "100.00"}
    glue_live.run_loads(spark, lake.as_uri(), [_write_change_csv(lake, "2026-12-06", [
        ("T1", "A1", "2026-09-01", "2026", "2026-12-05 00:00:00", "75.00", None, "0", "x"),
        ("T2", "A2", "2026-10-15", "2027", "2026-12-05 00:00:00", "5.00", None, "0", "y")])])
    assert _amounts(session.read.parquet(f"{silver}/contracts/")) == {"T1": "75.00", "T2": "5.00"}
    assert session.read.intercepted == 2


def test_gold_session_passes_every_other_read_and_call_through(spark, lake):
    silver = f"{lake.as_uri()}/silver"
    session = glue_gold_live.CurrentSilverSession(spark, silver)
    other = session.read.parquet(f"{silver}/contracts/fy=2026/")  # not the table root: read as is
    assert other.count() == 1 and session.read.intercepted == 0
    assert session.sql("SELECT 1 AS x").first()["x"] == 1
    assert session.read.format("parquet") is not None


class _LocalS3:
    """Spark stand-in that maps s3://test/... to a local folder, so gold.glue_gold.run can run in a test."""

    def __init__(self, spark, root_uri):
        self._spark, self._root = spark, root_uri
        outer = self

        class _Reader:
            def parquet(self, *paths):
                return spark.read.parquet(*[p.replace("s3://test", outer._root) for p in paths])

            def __getattr__(self, name):
                return getattr(spark.read, name)
        self.read = _Reader()

    def __getattr__(self, name):
        return getattr(self._spark, name)


def test_the_unchanged_gold_job_runs_on_current_silver_and_all_its_checks_pass(spark, lake, monkeypatch):
    from gold import glue_gold
    root = lake.as_uri()
    months = [(dt.date(2006 + (m + 9) // 12, (m + 9) % 12 + 1, 1), 200.0 + m) for m in range(240)]
    spark.createDataFrame(months, "date date, cpi double") \
        .write.parquet(f"{root}/silver/reference/cpi_monthly/")
    spark.createDataFrame([("VA", 2025, 8_800_000)], "state_code string, year int, population bigint") \
        .write.parquet(f"{root}/silver/reference/state_population/")
    spark.createDataFrame([(2022, "541330", "Engineering Services", 6)],
                          "naics_version int, code string, title string, level int") \
        .write.parquet(f"{root}/silver/reference/naics_codes/")
    glue_live.run_loads(spark, root, [_write_change_csv(lake, "2026-12-06", [
        ("T1", "A1", "2026-09-01", "2026", "2026-12-05 00:00:00", "75.00", "CHANGE ORDER", "1", "x"),
        ("T2", "A2", "2026-10-15", "2027", "2026-12-05 00:00:00", "5.00", None, "0", "y")])])

    written, reports = {}, []
    monkeypatch.setattr(glue_gold, "write_iceberg", lambda df, table: written.__setitem__(table, df.cache()))
    monkeypatch.setattr(glue_gold, "put_json", lambda bucket, key, obj: reports.append(key))
    session = glue_gold_live.CurrentSilverSession(_LocalS3(spark, root), "s3://test/silver")
    session.sql = lambda query: None                                  # CREATE NAMESPACE in the Glue catalog
    session.table = lambda name: written[name.rsplit(".", 1)[1]]      # "re-read what was written"

    report = glue_gold.run(session, "test", glue_gold.ALL_TABLES, "run-test")
    assert report["passed"], [c for c in report["checks"] if not c["passed"]]
    assert session.read.intercepted == 1
    awards = {r["contract_award_unique_key"]: r for r in written["contract_awards"].collect()}
    assert set(awards) == {"A1", "A2"}                       # A2 exists only in the nightly load
    assert reports == ["_quality/gold/run-test.json"]
