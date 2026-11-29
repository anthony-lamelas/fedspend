from pyspark.sql import SparkSession, functions as F, Window
import traceback

import sys

# Usage: spark-submit --master yarn --deploy-mode client explore.py <hdfs-parquet-dir>
#   e.g. <hdfs-parquet-dir> = /user/<owner>/fedspend/parquet
if len(sys.argv) != 2:
    sys.exit("usage: spark-submit explore.py <hdfs-parquet-dir>")
BASE = sys.argv[1].rstrip("/")

spark = SparkSession.builder.appName("fedspend_explore").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
c = spark.read.parquet(f"{BASE}/contracts").cache()
a = spark.read.parquet(f"{BASE}/assistance").cache()
cf = c.filter(F.col("fy").between(2022, 2025))
af = a.filter(F.col("fy").between(2022, 2025))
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


def bil(col=OBL):
    return (F.sum(col) / B).alias("usd_B")


# --- coverage
show("date range per fy (contracts)", c.groupBy("fy").agg(F.min("action_date"), F.max("action_date"), F.count("*").alias("rows")).orderBy("fy"))
show("date range per fy (assistance)", a.groupBy("fy").agg(F.min("action_date"), F.max("action_date"), F.count("*").alias("rows")).orderBy("fy"))

# --- totals
show("contracts $B by fy", c.groupBy("fy").agg(bil(), F.countDistinct("contract_award_unique_key").alias("awards")).orderBy("fy"))
show("assistance $B by fy", a.groupBy("fy").agg(bil(), F.countDistinct("assistance_award_unique_key").alias("awards")).orderBy("fy"))

# --- who spends / who receives
show("top contract agencies fy22-25", cf.groupBy("awarding_agency_name").agg(bil()).orderBy(F.desc("usd_B")), 15)
show("top assistance agencies fy22-25", af.groupBy("awarding_agency_name").agg(bil()).orderBy(F.desc("usd_B")), 12)
show("top contract recipients fy22-25", cf.groupBy("recipient_name").agg(bil(), F.countDistinct("contract_award_unique_key").alias("awards")).orderBy(F.desc("usd_B")), 20)
show("top assistance programs (CFDA) fy22-25", af.groupBy("cfda_title").agg(bil()).orderBy(F.desc("usd_B")), 15)
show("assistance by type fy22-25", af.groupBy("assistance_type_description").agg(bil(), F.count("*").alias("rows")).orderBy(F.desc("usd_B")))
show("contracts by place-of-performance state fy22-25", cf.groupBy("primary_place_of_performance_state_code").agg(bil()).orderBy(F.desc("usd_B")), 12)
show("top NAICS fy22-25", cf.groupBy("naics_code", "naics_description").agg(bil()).orderBy(F.desc("usd_B")), 15)

# --- competition
show("contract $ by extent_competed fy22-25", cf.groupBy("extent_competed").agg(bil(), F.countDistinct("contract_award_unique_key").alias("awards")).orderBy(F.desc("usd_B")))
base = cf.filter(F.col("modification_number") == "0")
offers = F.col("number_of_offers_received").cast("int")
bucket = (F.when(offers.isNull(), "null").when(offers == 1, "1").when(offers == 2, "2")
          .when(offers <= 5, "3-5").otherwise("6+"))
show("base-award $ by offers received (competed only)",
     base.filter(F.upper(F.col("extent_competed")).contains("FULL AND OPEN"))
         .groupBy(bucket.alias("offers")).agg(bil(), F.count("*").alias("awards")).orderBy("offers"))

# --- action types (incl. terminations) by fy
show("contract action_type by fy", c.groupBy("fy", "action_type").agg(bil(), F.count("*").alias("rows")).orderBy("fy", F.desc("rows")), 60)
term = c.filter(F.upper(F.col("action_type")).contains("TERMINAT"))
show("terminations by fy", term.groupBy("fy").agg(bil(), F.count("*").alias("rows"), F.countDistinct("contract_award_unique_key").alias("awards")).orderBy("fy"))
show("terminations by agency fy2025 vs fy2024",
     term.filter(F.col("fy").isin(2024, 2025)).groupBy("awarding_agency_name")
         .pivot("fy", [2024, 2025]).agg(F.count("*")).orderBy(F.desc("2025")), 15)

# --- deobligations
show("negative obligations by fy", c.filter(F.col(OBL) < 0).groupBy("fy").agg(bil(), F.count("*").alias("rows")).orderBy("fy"))
show("contract deobligations by agency fy2024 vs fy2025",
     c.filter((F.col(OBL) < 0) & F.col("fy").isin(2024, 2025)).groupBy("awarding_agency_name")
      .pivot("fy", [2024, 2025]).agg(F.sum(OBL) / B).orderBy("2025"), 15)

# --- September surge
cm = cf.withColumn("m", F.month("action_date")).withColumn("d", F.dayofmonth("action_date"))
tot = cm.agg(F.sum(OBL)).first()[0]
show("contract $ share by calendar month fy22-25",
     cm.groupBy("m").agg((F.sum(OBL) / tot * 100).alias("pct_of_year"), bil()).orderBy("m"), 12)
show("last week of Sept (24-30) share of year, by fy",
     cm.groupBy("fy").agg((F.sum(F.when((F.col("m") == 9) & (F.col("d") >= 24), F.col(OBL)).otherwise(0)) / F.sum(OBL) * 100).alias("pct_last_week")).orderBy("fy"))
bm = base.withColumn("m", F.month("action_date"))
nc = F.upper(F.col("extent_competed")).contains("NOT COMPETED") | F.upper(F.col("extent_competed")).contains("NOT AVAILABLE")
show("base awards: % $ not competed, by month",
     bm.groupBy("m").agg((F.sum(F.when(nc, F.col(OBL)).otherwise(0)) / F.sum(OBL) * 100).alias("pct_not_competed"), bil()).orderBy("m"), 12)
show("September share of year by agency (agencies > $20B)",
     cm.groupBy("awarding_agency_name").agg(bil(), (F.sum(F.when(F.col("m") == 9, F.col(OBL)).otherwise(0)) / F.sum(OBL) * 100).alias("pct_sept"))
       .filter("usd_B > 20").orderBy(F.desc("pct_sept")), 20)

# --- cost growth: base awarded fy22-23, base >= $100k
aw = (c.groupBy("contract_award_unique_key")
       .agg(F.sum(F.when(F.col("modification_number") == "0", F.col(OBL))).alias("base"),
            F.sum(OBL).alias("total"),
            F.min(F.when(F.col("modification_number") == "0", F.col("fy"))).alias("base_fy"),
            F.count("*").alias("n_actions")))
binfo = (c.filter(F.col("modification_number") == "0")
          .select("contract_award_unique_key", "extent_competed", "award_type", "awarding_agency_name",
                  "recipient_name", "naics_description", offers.alias("offers"))
          .dropDuplicates(["contract_award_unique_key"]))
g = (aw.filter(F.col("base_fy").isin(2022, 2023) & (F.col("base") >= 1e5))
       .join(binfo, "contract_award_unique_key")
       .withColumn("ratio", F.col("total") / F.col("base"))
       .withColumn("growth", F.col("total") - F.col("base"))).cache()
summ = [F.count("*").alias("awards"), F.expr("percentile_approx(ratio, 0.5)").alias("median_ratio"),
        (F.avg((F.col("ratio") > 1.5).cast("double")) * 100).alias("pct_grew_50pct"),
        (F.sum("base") / B).alias("base_B"), (F.sum("growth") / B).alias("growth_B")]
show("cost growth overall", g.agg(*summ))
show("cost growth by extent_competed", g.groupBy("extent_competed").agg(*summ).orderBy(F.desc("base_B")))
show("cost growth by offers (competed)", g.filter(F.upper(F.col("extent_competed")).contains("FULL AND OPEN")).groupBy(bucket.alias("ob")).agg(*summ).orderBy("ob"))
show("cost growth by award_type", g.groupBy("award_type").agg(*summ).orderBy(F.desc("base_B")))
show("cost growth by agency (base > $5B)", g.groupBy("awarding_agency_name").agg(*summ).filter("base_B > 5").orderBy(F.desc("pct_grew_50pct")), 20)
show("largest absolute growth awards", g.orderBy(F.desc("growth")).select("recipient_name", "awarding_agency_name", "naics_description", (F.col("base") / 1e6).alias("base_M"), (F.col("total") / 1e6).alias("total_M"), "extent_competed"), 15)

# --- market concentration fy2024
y = c.filter(F.col("fy") == 2024)
nr = y.groupBy("naics_code", "naics_description", "recipient_name").agg(F.sum(OBL).alias("v")).filter("v > 0")
w = Window.partitionBy("naics_code")
nr = nr.withColumn("share", F.col("v") / F.sum("v").over(w))
conc = (nr.groupBy("naics_code", "naics_description")
          .agg((F.sum("v") / B).alias("usd_B"), (F.sum(F.col("share") ** 2) * 10000).alias("HHI"),
               F.max("share").alias("top1_share"), F.count("*").alias("vendors")))
show("concentration fy2024: largest NAICS markets", conc.orderBy(F.desc("usd_B")), 20)
show("concentration fy2024: most concentrated NAICS > $1B", conc.filter("usd_B > 1").orderBy(F.desc("HHI")), 20)
show("count of NAICS > $1B by HHI band",
     conc.filter("usd_B > 1").groupBy(F.when(F.col("HHI") >= 2500, "high >=2500").when(F.col("HHI") >= 1500, "moderate").otherwise("low <1500").alias("band"))
         .agg(F.count("*").alias("markets"), F.sum("usd_B").alias("usd_B")))

print("\nDONE", flush=True)
