"""AWS Glue job: build gold exactly like gold/glue_gold.py, but from current silver (base + nightly updates).

Arguments: the same as gold/glue_gold.py (--bucket, --tables).

gold/ is not changed. This job calls gold.glue_gold.run() itself and hands it a Spark session whose
`read.parquet("<silver>/contracts/")` returns base silver with silver/contracts_updates/ laid over it
(live.transform.apply_updates: newest version of each transaction wins). Every other read, every
table, every quality check and the report in s3://<bucket>/_quality/gold/ stay the gold job's own.
If gold ever stops reading silver contracts that way, this job fails instead of silently skipping
the updates.

Glue job settings: the same as fedspend-gold (--datalake-formats iceberg and the Iceberg extensions).
"""
import datetime as dt
import json
import sys

from pyspark.sql.utils import AnalysisException

from gold import glue_gold
from live import transform


class CurrentSilverReader:
    """`spark.read` stand-in: silver contracts come back with the nightly updates applied."""

    def __init__(self, spark, silver_root: str):
        self._spark = spark
        self._contracts = f"{silver_root.rstrip('/')}/{transform.DATASET}"
        self._updates = f"{silver_root.rstrip('/')}/{transform.DATASET}_updates/"
        self.intercepted = 0

    def parquet(self, *paths):
        if len(paths) == 1 and paths[0].rstrip("/") == self._contracts:
            self.intercepted += 1
            base = self._spark.read.parquet(*paths)
            try:
                updates = self._spark.read.parquet(self._updates)
            except AnalysisException:  # no nightly load yet: base silver as is
                return base
            return transform.apply_updates(base, updates)
        return self._spark.read.parquet(*paths)

    def __getattr__(self, name):
        return getattr(self._spark.read, name)


class CurrentSilverSession:
    """SparkSession stand-in for gold.glue_gold.run(): only `read` differs, everything else is passed on."""

    def __init__(self, spark, silver_root: str):
        self._spark = spark
        self.read = CurrentSilverReader(spark, silver_root)

    def __getattr__(self, name):
        return getattr(self._spark, name)


def main(argv):
    args = glue_gold.get_args(argv)
    spark = glue_gold.build_session(args["bucket"])
    session = CurrentSilverSession(spark, f"s3://{args['bucket']}/silver")
    run_id = dt.datetime.now(dt.timezone.utc).strftime("run-%Y%m%dT%H%M%SZ")
    report = glue_gold.run(session, args["bucket"], args["tables"], run_id)
    print(json.dumps(report, indent=2, default=str))
    if session.read.intercepted == 0:
        raise RuntimeError("gold.glue_gold.run no longer reads silver/contracts/ through spark.read.parquet, "
                           "so the nightly updates were not applied; update live/glue_gold_live.py")
    failed = [c for c in report["checks"] if not c["passed"]]
    if failed:
        raise RuntimeError(f"gold data-quality checks failed: {failed}")
    glue_gold.expire_old_versions(spark, args["tables"])  # only after every check passed


if __name__ == "__main__":
    main(sys.argv)
