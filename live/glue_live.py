"""AWS Glue job: turn the landed contract change files into silver update rows.

Arguments (Glue passes them as --name value):
  --bucket      S3 bucket (default fedspend)
  --load_dates  pending (default: every load whose manifest says "landed") or e.g. 2026-12-06,2026-12-07

For each load date: read s3://<bucket>/raw/changes/contracts/load_date=D/*.csv.gz, build silver rows
with the same transform as the archive (live.transform.build_updates), write Parquet to
s3://<bucket>/silver/contracts_updates/load_date=D/ (re-running a date replaces only that date),
register `fedspend_silver.contracts_updates`, write a quality report to
s3://<bucket>/_quality/live/<run_id>.json, and mark the manifests "in_silver". Fails on hard rules.

Base silver is never rewritten: live/glue_gold_live.py lays the updates over it when it builds gold.
"""
import datetime as dt
import json
import sys

from pyspark.sql import SparkSession

from clean import transform as clean_transform
from live import transform

DATABASE = "fedspend_silver"
TABLE = "contracts_updates"
MANIFEST_PREFIX = "_live/manifest/"


# ---------------------------------------------------------------- pure helpers (unit-tested)
def pending_loads(manifests: list, load_dates: str) -> list:
    """Manifests to process, oldest first: landed ones, or the named load dates (landed or in_silver)."""
    wanted = None if load_dates in (None, "", "pending") else {d.strip() for d in load_dates.split(",")}
    out = []
    for m in sorted(manifests, key=lambda m: m["load_date"]):
        if m.get("dataset") != transform.DATASET:
            continue
        if wanted is None and m.get("status") == "landed":
            out.append(m)
        elif wanted is not None and m["load_date"] in wanted and m.get("status") in ("landed", "in_silver"):
            out.append(m)
    return out


def updates_ddl(fields: list, location: str) -> str:
    cols = ",\n  ".join(f"`{n}` {t}" for n, t in fields if n != "load_date")
    return (f"CREATE EXTERNAL TABLE IF NOT EXISTS {DATABASE}.{TABLE} (\n  {cols}\n)\n"
            f"PARTITIONED BY (`load_date` string)\nSTORED AS PARQUET\nLOCATION '{location}'\n"
            f"TBLPROPERTIES ('parquet.compression'='ZSTD')")


# ---------------------------------------------------------------- I/O
def _s3():
    import boto3
    return boto3.client("s3")


def load_manifests(bucket: str) -> list:
    s3 = _s3()
    out = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=MANIFEST_PREFIX):
        for obj in page.get("Contents", []):
            out.append(json.loads(s3.get_object(Bucket=bucket, Key=obj["Key"])["Body"].read()))
    return out


def put_json(bucket: str, key: str, obj: dict):
    body = json.dumps(obj, indent=2, default=str).encode()
    _s3().put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/json")


def run_loads(spark, uri: str, manifests: list) -> tuple:
    """Process each load in date order; a load is written only if its own checks pass.

    `uri` is the lake root (s3://fedspend on Glue, a file:// folder in tests).
    Returns (checks, written, fields); fields is None when nothing was written.
    """
    silver_fields = [(f.name, f.dataType.simpleString())
                     for f in spark.read.parquet(f"{uri}/silver/{transform.DATASET}/").schema.fields]
    location = f"{uri}/silver/{TABLE}/"
    checks, written, fields = [], [], None
    for m in manifests:
        load_date = m["load_date"]
        if not m.get("members"):  # USAspending had nothing for this window: nothing to read
            written.append({"load_date": load_date, "rows_read": 0, "rows_written": 0})
            continue
        raw = (spark.read.options(**clean_transform.RAW_CSV_OPTIONS)
               .csv(f"{uri}/raw/changes/{transform.DATASET}/load_date={load_date}/"))
        rows_read = raw.count()
        updates = transform.build_updates(raw, load_date).cache()
        load_checks = transform.check_updates(updates, rows_read, int(m.get("rows") or 0), silver_fields)
        checks += [dict(c, load_date=load_date) for c in load_checks]
        if all(c["passed"] for c in load_checks):
            out = updates.drop(clean_transform.SOURCE_ROWS_COL)
            # dynamic: replace only this load_date's folder, never the other loads (set per write, so it
            # holds whatever the session's default is)
            (out.repartition(max(1, rows_read // 500_000)).write.mode("overwrite")
                .option("partitionOverwriteMode", "dynamic")
                .partitionBy("load_date").parquet(location))
            fields = [(f.name, f.dataType.simpleString()) for f in out.schema.fields]
            written.append({"load_date": load_date, "rows_read": rows_read, "rows_written": out.count()})
            print(f"{load_date}: {written[-1]}", flush=True)
        updates.unpersist()
    return checks, written, fields


def register_table(spark, uri: str, fields: list):
    """Make the new load_date partitions visible to Athena (needs the Glue Data Catalog / Hive)."""
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DATABASE}")
    spark.sql(updates_ddl(fields, f"{uri}/silver/{TABLE}/"))
    spark.sql(f"MSCK REPAIR TABLE {DATABASE}.{TABLE}")


def get_args(argv):
    names = ["bucket", "load_dates"]
    try:  # on Glue
        from awsglue.utils import getResolvedOptions
        args = getResolvedOptions(argv, [n for n in names if f"--{n}" in argv])
    except ImportError:  # local runs
        import argparse
        p = argparse.ArgumentParser()
        for n in names:
            p.add_argument(f"--{n}")
        args = vars(p.parse_known_args(argv[1:])[0])
    return {"bucket": args.get("bucket") or "fedspend", "load_dates": args.get("load_dates") or "pending"}


def main(argv):
    args = get_args(argv)
    spark = (SparkSession.builder.appName("fedspend-live-silver").enableHiveSupport()
             .config("spark.sql.parquet.compression.codec", "zstd")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.ansi.enabled", "false")
             .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
             .config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")
             .config("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED")
             .getOrCreate())
    run_id = dt.datetime.now(dt.timezone.utc).strftime("run-%Y%m%dT%H%M%SZ")
    uri = f"s3://{args['bucket']}"
    todo = pending_loads(load_manifests(args["bucket"]), args["load_dates"])
    checks, written, fields = run_loads(spark, uri, todo) if todo else ([], [], None)
    if fields:
        register_table(spark, uri, fields)
    report = {"run_id": run_id, "checks": checks, "loads": written,
              "passed": all(c["passed"] for c in checks)}
    put_json(args["bucket"], f"_quality/live/{run_id}.json", report)
    print(json.dumps(report, indent=2, default=str))
    if not report["passed"]:
        raise RuntimeError(f"data-quality hard rules failed: {[c for c in checks if not c['passed']]}")
    for m in todo:  # only after every check passed
        m.update({"status": "in_silver", "silver_run_id": run_id})
        put_json(args["bucket"], f"{MANIFEST_PREFIX}{m['dataset']}_{m['load_date']}.json", m)
    if not todo:
        print("no landed change files to process", flush=True)


if __name__ == "__main__":
    main(sys.argv)
