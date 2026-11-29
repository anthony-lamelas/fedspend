from pyspark.sql import SparkSession, functions as F, Window
import traceback

import sys

# Usage: spark-submit --master yarn --deploy-mode client explore2.py <hdfs-parquet-dir>
#   e.g. <hdfs-parquet-dir> = /user/<owner>/fedspend/parquet
if len(sys.argv) != 2:
    sys.exit("usage: spark-submit explore2.py <hdfs-parquet-dir>")
BASE = sys.argv[1].rstrip("/")

spark = SparkSession.builder.appName("fedspend_explore2").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
c = spark.read.parquet(f"{BASE}/contracts").cache()
OBL = "federal_action_obligation"
B = 1e9


def fmt(v):
    if v is None:
        return ""
    if isinstance(v, float):
        return f"{v:,.3f}"
    if isinstance(v, int):
        return f"{v:,}"
    return str(v)[:70]


def show(title, df, n=25):
    print(f"\n######## {title}", flush=True)
    try:
        rows = df.limit(n).collect()
        if rows:
            print("  " + " | ".join(rows[0].asDict().keys()))
        for r in rows:
            print("  " + " | ".join(fmt(v) for v in r))
    except Exception:
        traceback.print_exc()


offers = F.col("number_of_offers_received").cast("int")
aw = (c.groupBy("contract_award_unique_key")
       .agg(F.sum(F.when(F.col("modification_number") == "0", F.col(OBL))).alias("base"),
            F.sum(OBL).alias("total"),
            F.min(F.when(F.col("modification_number") == "0", F.col("fy"))).alias("base_fy"),
            F.count("*").alias("n_actions"),
            F.sum(F.when(F.col("action_type").isin("FUNDING ONLY ACTION", "EXERCISE AN OPTION"), F.col(OBL)).otherwise(0)).alias("planned_adds"),
            F.sum(F.when(F.col("action_type").isin("CHANGE ORDER", "SUPPLEMENTAL AGREEMENT FOR WORK WITHIN SCOPE",
                                                   "ADDITIONAL WORK (NEW AGREEMENT, JUSTIFICATION REQUIRED)", "DEFINITIZE CHANGE ORDER"), F.col(OBL)).otherwise(0)).alias("scope_adds")))
binfo = (c.filter(F.col("modification_number") == "0")
          .select("contract_award_unique_key", "extent_competed", "award_type", "awarding_agency_name",
                  "recipient_name", "naics_description", offers.alias("offers"))
          .dropDuplicates(["contract_award_unique_key"]))
g = (aw.filter(F.col("base_fy").isin(2022, 2023) & (F.col("base") >= 1e5))
       .join(binfo, "contract_award_unique_key")
       .withColumn("ratio", F.col("total") / F.col("base"))
       .withColumn("growth", F.col("total") - F.col("base"))
       .withColumn("scope_ratio", (F.col("base") + F.col("scope_adds")) / F.col("base"))).cache()
bucket = (F.when(F.col("offers").isNull(), "null").when(F.col("offers") == 1, "1").when(F.col("offers") == 2, "2")
          .when(F.col("offers") <= 5, "3-5").otherwise("6+"))
summ = [F.count("*").alias("awards"),
        (F.avg((F.col("ratio") > 1.5).cast("double")) * 100).alias("pct_grew_50pct"),
        (F.avg((F.col("scope_ratio") > 1.25).cast("double")) * 100).alias("pct_scope_grew_25pct"),
        (F.sum("base") / B).alias("base_B"), (F.sum("growth") / B).alias("growth_B"),
        (F.sum("planned_adds") / B).alias("planned_adds_B"), (F.sum("scope_adds") / B).alias("scope_adds_B")]
show("growth decomposition overall", g.agg(*summ))
show("growth by extent_competed", g.groupBy("extent_competed").agg(*summ).orderBy(F.desc("base_B")))
show("growth by offers (full and open only)", g.filter(F.upper(F.col("extent_competed")).contains("FULL AND OPEN")).groupBy(bucket.alias("ob")).agg(*summ).orderBy("ob"))
show("growth by award_type", g.groupBy("award_type").agg(*summ).orderBy(F.desc("base_B")))
show("growth by agency (base > $5B)", g.groupBy("awarding_agency_name").agg(*summ).filter("base_B > 5").orderBy(F.desc("pct_scope_grew_25pct")), 20)
show("largest scope growth awards", g.orderBy(F.desc("scope_adds")).select("recipient_name", "awarding_agency_name", "naics_description", (F.col("base") / 1e6).alias("base_M"), (F.col("scope_adds") / 1e6).alias("scope_adds_M"), "extent_competed"), 15)

# market concentration fy2024
y = c.filter(F.col("fy") == 2024)
nr = y.groupBy("naics_code", "naics_description", "recipient_name").agg(F.sum(OBL).alias("v")).filter("v > 0")
w = Window.partitionBy("naics_code")
nr = nr.withColumn("share", F.col("v") / F.sum("v").over(w))
conc = (nr.groupBy("naics_code", "naics_description")
          .agg((F.sum("v") / B).alias("usd_B"), (F.sum(F.col("share") ** 2) * 10000).alias("HHI"),
               F.max("share").alias("top1_share"), F.count("*").alias("vendors")))
show("concentration fy2024: largest NAICS markets", conc.orderBy(F.desc("usd_B")), 20)
show("concentration fy2024: most concentrated NAICS > $1B", conc.filter("usd_B > 1").orderBy(F.desc("HHI")), 15)
show("NAICS > $1B by HHI band",
     conc.filter("usd_B > 1").groupBy(F.when(F.col("HHI") >= 2500, "high").when(F.col("HHI") >= 1500, "moderate").otherwise("low").alias("band"))
         .agg(F.count("*").alias("markets"), F.sum("usd_B").alias("usd_B")))

# fy2025 terminations: what got cut
term = c.filter(F.upper(F.col("action_type")).contains("TERMINATE FOR CONVENIENCE") & F.col("fy").isin(2024, 2025))
show("terminations for convenience by NAICS, fy2024 vs fy2025 (excl GSA)",
     term.filter(F.col("awarding_agency_name") != "General Services Administration")
         .groupBy("naics_description").pivot("fy", [2024, 2025]).agg(F.count("*")).orderBy(F.desc("2025")), 15)
show("terminations by month, fy2024-2025 (excl GSA)",
     term.filter(F.col("awarding_agency_name") != "General Services Administration")
         .groupBy(F.date_format("action_date", "yyyy-MM").alias("ym")).agg(F.count("*").alias("rows"), (F.sum(OBL) / B).alias("usd_B")).orderBy("ym"), 24)
print("\nDONE", flush=True)
