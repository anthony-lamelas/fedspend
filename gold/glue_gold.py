"""AWS Glue job: build the core gold tables as Iceberg tables in database `fedspend_gold`.

Arguments:
  --bucket  S3 bucket (default fedspend)
  --tables  all (default) or a comma list of: cpi_fy, contract_awards, agency_fy, agency_month,
            state_fy, recipient_fy, industry_fy

Reads silver Parquet from s3://<bucket>/silver/, writes each table with
writeTo(...).createOrReplace() (a new Iceberg snapshot per run, so older versions stay queryable),
re-reads what was written to reconcile it with silver, writes a quality report to
s3://<bucket>/_quality/gold/<run_id>.json, and fails the job if a hard rule fails. Only when every
check passed are old table versions expired (gold/versions.py: the last 36 hours and the report's
tagged versions are kept).

Glue job settings: --datalake-formats iceberg and
--conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
"""
import datetime as dt
import json
import sys

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from gold import quality, transform, versions

CATALOG = "glue_catalog"
DATABASE = "fedspend_gold"
ALL_TABLES = ["cpi_fy", "contract_awards", "agency_fy", "agency_month", "state_fy", "recipient_fy",
              "industry_fy"]
PARTITION_BY = {"contract_awards": "first_fy", "recipient_fy": "fy"}
SUMMARIES = {"agency_fy", "agency_month", "state_fy", "recipient_fy"}


def parse_tables(spec: str) -> list:
    if spec in (None, "", "all"):
        return list(ALL_TABLES)
    tables = [t.strip() for t in spec.split(",") if t.strip()]
    unknown = sorted(set(tables) - set(ALL_TABLES))
    if unknown:
        raise SystemExit(f"unknown tables: {unknown}")
    return tables


def table_name(table: str) -> str:
    return f"{CATALOG}.{DATABASE}.{table}"


def build_session(bucket: str) -> SparkSession:
    return (SparkSession.builder.appName("fedspend-gold")
            .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
            .config(f"spark.sql.catalog.{CATALOG}.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
            .config(f"spark.sql.catalog.{CATALOG}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
            .config(f"spark.sql.catalog.{CATALOG}.warehouse", f"s3://{bucket}/gold/")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.ansi.enabled", "false")
            .getOrCreate())


def write_iceberg(df, table: str, partition_col: str = None):
    """Write a new version of `table`; the report's tagged version is protected across the replace."""
    spark, name = df.sparkSession, table_name(table)
    before = versions.protect(spark, name, table)
    writer = (df.writeTo(name).using("iceberg")
              .tableProperty("format-version", "2")
              .tableProperty("write.parquet.compression-codec", "zstd")
              .tableProperty("write.metadata.delete-after-commit.enabled", "true")
              .tableProperty("write.metadata.previous-versions-max", "20"))
    partition_col = partition_col or PARTITION_BY.get(table)
    if partition_col:
        writer = writer.partitionedBy(F.col(partition_col))
    writer.createOrReplace()
    versions.restore_tags(spark, name, before)


def expire_old_versions(spark, tables: list) -> list:
    """Call only after every check passed: drop versions older than versions.KEEP_HOURS (tags are kept)."""
    for table in tables:
        versions.expire(spark, CATALOG, f"{DATABASE}.{table}")
    return tables


def put_json(bucket: str, key: str, obj: dict):
    import boto3
    body = json.dumps(obj, indent=2, default=str).encode()
    boto3.client("s3").put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/json")


def run(spark: SparkSession, bucket: str, tables: list, run_id: str) -> dict:
    silver = f"s3://{bucket}/silver"
    contracts = spark.read.parquet(f"{silver}/contracts/")
    cpi = transform.cpi_fy(spark.read.parquet(f"{silver}/reference/cpi_monthly/")).cache()
    population = spark.read.parquet(f"{silver}/reference/state_population/")
    naics = spark.read.parquet(f"{silver}/reference/naics_codes/")

    txn = None
    if SUMMARIES & set(tables):
        txn = transform.common_transactions(contracts, cpi).persist(StorageLevel.MEMORY_AND_DISK)

    builders = {
        "cpi_fy": lambda: cpi,
        "contract_awards": lambda: transform.contract_awards(contracts, cpi),
        "agency_fy": lambda: transform.agency_fy(txn),
        "agency_month": lambda: transform.agency_month(txn),
        "state_fy": lambda: transform.state_fy(txn, population),
        "recipient_fy": lambda: transform.recipient_fy(txn),
        "industry_fy": lambda: transform.industry_fy(contracts, naics, cpi),
    }
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{DATABASE}")
    checks = []
    for table in tables:
        write_iceberg(builders[table](), table)
        written = spark.table(table_name(table))  # verify what was actually written
        if table == "cpi_fy":
            checks += quality.check_cpi(written)
        elif table == "contract_awards":
            checks += quality.check_award_rollup(table, written, contracts, "contract_award_unique_key")
        elif table == "industry_fy":
            checks.append(quality.compare(
                "industry_fy: obligations reconcile with silver contracts by fy",
                quality.totals(written, ["fy"], "obligations"),
                quality.totals(contracts, ["fy"], "federal_action_obligation")))
        else:
            checks += quality.check_summary(table, written, txn)
        print(f"wrote {table_name(table)}", flush=True)

    report = {"run_id": run_id, "tables": tables, "checks": checks,
              "passed": all(c["passed"] for c in checks)}
    put_json(bucket, f"_quality/gold/{run_id}.json", report)
    return report


def get_args(argv):
    names = ["bucket", "tables"]
    try:
        from awsglue.utils import getResolvedOptions
        args = getResolvedOptions(argv, [n for n in names if f"--{n}" in argv])
    except ImportError:
        import argparse
        p = argparse.ArgumentParser()
        for n in names:
            p.add_argument(f"--{n}")
        args = vars(p.parse_known_args(argv[1:])[0])
    return {"bucket": args.get("bucket") or "fedspend", "tables": parse_tables(args.get("tables") or "all")}


def main(argv):
    args = get_args(argv)
    spark = build_session(args["bucket"])
    run_id = dt.datetime.now(dt.timezone.utc).strftime("run-%Y%m%dT%H%M%SZ")
    report = run(spark, args["bucket"], args["tables"], run_id)
    print(json.dumps(report, indent=2, default=str))
    failed = [c for c in report["checks"] if not c["passed"]]
    if failed:
        raise RuntimeError(f"gold data-quality checks failed: {failed}")
    expire_old_versions(spark, args["tables"])


if __name__ == "__main__":
    main(sys.argv)
