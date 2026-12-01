"""AWS Glue job: build the silver layer.

Arguments (Glue passes them as --name value):
  --bucket   S3 bucket (default fedspend)
  --dataset  contracts | assistance | reference
  --years    all (default) or e.g. 2024 or 2023,2024   (contracts/assistance only)

Reads s3://<bucket>/raw/csv/<dataset>/fy=YYYY/*.csv.gz once, builds silver with clean.transform,
caches it, writes Parquet (Zstd) to s3://<bucket>/silver/<dataset>/fy=YYYY/, registers the table in
the Glue Data Catalog database `fedspend_silver`, and writes a quality report to
s3://<bucket>/_quality/silver_<dataset>/<run_id>.json. Fails the job if a hard rule fails.
"""
import datetime as dt
import json
import sys

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from clean import quality, schema, transform

DATABASE = "fedspend_silver"
ROWS_PER_TASK = 600_000          # rows per write task -> roughly 100-200 MB Parquet files
MAX_RECORDS_PER_FILE = 1_500_000


# ---------------------------------------------------------------- pure helpers (unit-tested)
def parse_years(spec: str) -> list:
    if spec in (None, "", "all"):
        return list(schema.FISCAL_YEARS)
    years = []
    for part in spec.split(","):
        a, _, b = part.partition("-")
        years.extend(range(int(a), int(b or a) + 1))
    return years


def raw_paths(bucket_uri: str, dataset: str, years: list) -> list:
    return [f"{bucket_uri}/raw/csv/{dataset}/fy={y}/" for y in years]


def expected_rows_from_manifests(manifests: list, years: list) -> dict:
    """Contracts CSVs have no in-field line breaks, so rows = lines - one header per CSV file."""
    out = {}
    for m in manifests:
        if m.get("status") == "done" and m["fy"] in years:
            out[m["fy"]] = m["lines"] - m["csv_files"]
    return out


def hive_ddl(table: str, fields: list, location: str, partition_col: str = None) -> str:
    """CREATE EXTERNAL TABLE statement Athena can read. `fields` = [(name, spark simpleString type)]."""
    cols = ",\n  ".join(f"`{n}` {t}" for n, t in fields if n != partition_col)
    part = f"\nPARTITIONED BY (`{partition_col}` int)" if partition_col else ""
    return (f"CREATE EXTERNAL TABLE {DATABASE}.{table} (\n  {cols}\n){part}\n"
            f"STORED AS PARQUET\nLOCATION '{location}'\n"
            f"TBLPROPERTIES ('parquet.compression'='ZSTD')")


# ---------------------------------------------------------------- I/O
def read_raw(spark: SparkSession, bucket_uri: str, dataset: str, years: list) -> DataFrame:
    base = f"{bucket_uri}/raw/csv/{dataset}"
    reader = spark.read.options(**transform.RAW_CSV_OPTIONS).option("basePath", base)
    return reader.csv(raw_paths(bucket_uri, dataset, years))


def read_reference_csv(spark: SparkSession, path: str) -> DataFrame:
    """Reference CSVs need multiLine too: Assistance Listings descriptions contain line breaks."""
    return spark.read.options(**transform.RAW_CSV_OPTIONS).csv(path)


def register_table(spark: SparkSession, table: str, df: DataFrame, location: str, partition_col=None):
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DATABASE}")
    spark.sql(f"DROP TABLE IF EXISTS {DATABASE}.{table}")  # external table: drops metadata only, not data
    fields = [(f.name, f.dataType.simpleString()) for f in df.schema.fields]
    spark.sql(hive_ddl(table, fields, location, partition_col))
    if partition_col:
        spark.sql(f"MSCK REPAIR TABLE {DATABASE}.{table}")


def load_manifests(bucket: str, dataset: str) -> list:
    import boto3
    s3 = boto3.client("s3")
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix="_ingest/manifest/")
    out = []
    for page in pages:
        for obj in page.get("Contents", []):
            if obj["Key"].split("/")[-1].startswith(f"{dataset}_FY"):
                out.append(json.loads(s3.get_object(Bucket=bucket, Key=obj["Key"])["Body"].read()))
    return out


def put_json(bucket: str, key: str, obj: dict):
    import boto3
    body = json.dumps(obj, indent=2, default=str).encode()
    boto3.client("s3").put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/json")


# ---------------------------------------------------------------- jobs
def run_transactions(spark, bucket: str, dataset: str, years: list, run_id: str):
    uri = f"s3://{bucket}"
    raw = read_raw(spark, uri, dataset, years)
    silver = transform.build_silver(raw, dataset).persist(StorageLevel.MEMORY_AND_DISK)

    rows_read_by_fy = {int(r["fy"]): int(r["n"]) for r in
                       silver.groupBy("fy").agg(F.sum(transform.SOURCE_ROWS_COL).alias("n")).collect()}
    total = sum(rows_read_by_fy.values())
    out = silver.drop(transform.SOURCE_ROWS_COL)
    location = f"{uri}/silver/{dataset}/"
    n_tasks = max(len(years), total // ROWS_PER_TASK)
    (out.repartitionByRange(n_tasks, "fy", *schema.SORT_COLUMNS)
        .sortWithinPartitions("fy", *schema.SORT_COLUMNS)
        .write.mode("overwrite").option("maxRecordsPerFile", MAX_RECORDS_PER_FILE)
        .partitionBy("fy").parquet(location))
    register_table(spark, dataset, out, location, partition_col="fy")

    expected = (expected_rows_from_manifests(load_manifests(bucket, dataset), years)
                if dataset == "contracts" else None)
    report = quality.build_report(out, dataset, rows_read_by_fy, years, expected)
    report.update({"run_id": run_id, "years": years, "location": location})
    put_json(bucket, f"_quality/silver_{dataset}/{run_id}.json", report)
    silver.unpersist()
    return report


def run_reference(spark, bucket: str, run_id: str):
    uri = f"s3://{bucket}"
    summary = {"run_id": run_id, "tables": {}}
    for table, src in transform.REFERENCE_SOURCES.items():
        raw = read_reference_csv(spark, f"{uri}/reference/{src}")
        df = transform.cast_reference(raw, table)
        location = f"{uri}/silver/reference/{table}/"
        df.coalesce(1).write.mode("overwrite").parquet(location)
        register_table(spark, table, df, location)
        summary["tables"][table] = {"rows": df.count(), "location": location}
    summary["passed"] = all(t["rows"] > 0 for t in summary["tables"].values())
    summary["checks"] = [{"name": "every reference table has rows", "passed": summary["passed"],
                          "detail": ""}]
    put_json(bucket, f"_quality/silver_reference/{run_id}.json", summary)
    return summary


def get_args(argv):
    names = ["bucket", "dataset", "years"]
    try:  # on Glue
        from awsglue.utils import getResolvedOptions
        present = [n for n in names if f"--{n}" in argv]
        args = getResolvedOptions(argv, present)
    except ImportError:  # local runs
        import argparse
        p = argparse.ArgumentParser()
        for n in names:
            p.add_argument(f"--{n}")
        args = vars(p.parse_known_args(argv[1:])[0])
    return {"bucket": args.get("bucket") or "fedspend", "dataset": args["dataset"],
            "years": args.get("years") or "all"}


def main(argv):
    args = get_args(argv)
    spark = (SparkSession.builder.appName(f"fedspend-silver-{args['dataset']}").enableHiveSupport()
             .config("spark.sql.parquet.compression.codec", "zstd")
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.ansi.enabled", "false")
             .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")  # bad dates -> null, not failure
             # write any remaining pre-1582 values in the modern (proleptic Gregorian) calendar
             .config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")
             .config("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED")
             .getOrCreate())
    run_id = dt.datetime.now(dt.timezone.utc).strftime("run-%Y%m%dT%H%M%SZ")
    if args["dataset"] == "reference":
        report = run_reference(spark, args["bucket"], run_id)
    elif args["dataset"] in schema.DATASETS:
        report = run_transactions(spark, args["bucket"], args["dataset"], parse_years(args["years"]), run_id)
    else:
        raise SystemExit(f"unknown --dataset {args['dataset']!r}")
    print(json.dumps({k: v for k, v in report.items() if k != "by_fy"}, indent=2, default=str))
    failed = [c for c in report["checks"] if not c["passed"]]
    if failed:
        raise RuntimeError(f"data-quality hard rules failed: {failed}")


if __name__ == "__main__":
    main(sys.argv)
