"""Third exploration pass: column profile, 2025 cuts in contracts AND grants, competition trends."""
from pyspark.sql import SparkSession, functions as F
import traceback

import sys

# Usage: spark-submit --master yarn --deploy-mode client explore3.py <hdfs-parquet-dir>
#   e.g. <hdfs-parquet-dir> = /user/<owner>/fedspend/parquet
if len(sys.argv) != 2:
    sys.exit("usage: spark-submit explore3.py <hdfs-parquet-dir>")
BASE = sys.argv[1].rstrip("/")

spark = SparkSession.builder.appName("fedspend_explore3").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
c = spark.read.parquet(f"{BASE}/contracts").cache()
a = spark.read.parquet(f"{BASE}/assistance").cache()
OBL = "federal_action_obligation"
B = 1e9


def fmt(v):
    if v is None:
        return ""
    if isinstance(v, float):
        return f"{v:,.3f}"
    if isinstance(v, int):
        return f"{v:,}"
    return str(v)[:60]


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


def profile(name, df):
    """Per column: % empty, approx distinct values, one example value (FY2024 only)."""
    print(f"\n######## column profile: {name} (fy2024)", flush=True)
    try:
        d = df.filter(F.col("fy") == 2024)
        n = d.count()
        aggs = []
        for col in d.columns:
            s = F.col(col).cast("string")
            aggs += [F.sum(F.when(s.isNull() | (F.trim(s) == ""), 1).otherwise(0)).alias(f"{col}__e"),
                     F.approx_count_distinct(col).alias(f"{col}__d"),
                     F.first(F.when(F.trim(s) != "", s), ignorenulls=True).alias(f"{col}__x")]
        r = d.agg(*aggs).first().asDict()
        print(f"  rows: {n:,}")
        for col in d.columns:
            print(f"  {col} | empty {100 * r[col + '__e'] / n:.1f}% | ~{r[col + '__d']:,} distinct | e.g. {fmt(r[col + '__x'])}")
    except Exception:
        traceback.print_exc()


profile("contracts", c)
profile("assistance", a)

# ---------------- 2025 cuts: contracts ----------------
term = c.filter(F.upper(F.col("action_type")).contains("TERMINATE FOR CONVENIENCE")
                & (F.col("awarding_agency_name") != "General Services Administration"))
show("contract terminations by month Oct 2025 - Dec 2025 (excl GSA)",
     term.filter(F.col("fy") == 2026).groupBy(F.date_format("action_date", "yyyy-MM").alias("ym"))
         .agg(F.count("*").alias("rows"), (F.sum(OBL) / B).alias("usd_B")).orderBy("ym"))
active = c.filter(F.col("fy") == 2025).groupBy("awarding_agency_name").agg(F.countDistinct("contract_award_unique_key").alias("active_awards"))
cut = term.filter(F.col("fy") == 2025).groupBy("awarding_agency_name").agg(F.countDistinct("contract_award_unique_key").alias("terminated"))
show("share of each agency's active contracts terminated in FY2025",
     cut.join(active, "awarding_agency_name").withColumn("pct", F.col("terminated") / F.col("active_awards") * 100)
        .filter("terminated >= 100").orderBy(F.desc("pct")), 20)
show("FY2025 terminations: top recipients (excl GSA)",
     term.filter(F.col("fy") == 2025).groupBy("recipient_name")
         .agg(F.countDistinct("contract_award_unique_key").alias("awards"), (F.sum(OBL) / 1e6).alias("usd_M")).orderBy(F.desc("awards")), 20)
show("terminations by place-of-performance state, FY2024 vs FY2025 (excl GSA)",
     term.filter(F.col("fy").isin(2024, 2025)).groupBy("primary_place_of_performance_state_code")
         .pivot("fy", [2024, 2025]).agg(F.count("*")).orderBy(F.desc("2025")), 15)

# ---------------- 2025 cuts: grants ----------------
g = a.filter(F.upper(F.col("assistance_type_description")).rlike("GRANT|COOPERATIVE AGREEMENT"))
show("assistance action types by fy (grants only)",
     g.groupBy("fy", "action_type_description").agg(F.count("*").alias("rows"), (F.sum(OBL) / B).alias("usd_B")).orderBy("fy", F.desc("rows")), 40)
show("grant $ obligated by fy, top agencies",
     g.filter(F.col("fy").isin(2023, 2024, 2025)).groupBy("awarding_agency_name").pivot("fy", [2023, 2024, 2025])
      .agg(F.sum(OBL) / B).orderBy(F.desc("2024")), 15)
show("grant deobligations (negative $) by agency, FY2024 vs FY2025",
     g.filter((F.col(OBL) < 0) & F.col("fy").isin(2024, 2025)).groupBy("awarding_agency_name").pivot("fy", [2024, 2025])
      .agg(F.sum(OBL) / B).orderBy("2025"), 15)
show("grant deobligations by program (CFDA), FY2025 vs FY2024",
     g.filter((F.col(OBL) < 0) & F.col("fy").isin(2024, 2025)).groupBy("cfda_title").pivot("fy", [2024, 2025])
      .agg(F.sum(OBL) / 1e6).orderBy("2025"), 15)
show("grant deobligations by recipient type, FY2024 vs FY2025 ($M)",
     g.filter((F.col(OBL) < 0) & F.col("fy").isin(2024, 2025)).groupBy("business_types_description").pivot("fy", [2024, 2025])
      .agg(F.sum(OBL) / 1e6).orderBy("2025"), 12)
show("grant deobligations by recipient state, FY2024 vs FY2025 ($M)",
     g.filter((F.col(OBL) < 0) & F.col("fy").isin(2024, 2025)).groupBy("recipient_state_code").pivot("fy", [2024, 2025])
      .agg(F.sum(OBL) / 1e6).orderBy("2025"), 12)
q1 = g.filter(F.month("action_date").isin(10, 11, 12) & F.col("fy").isin(2024, 2025, 2026))
show("new grant money in Oct-Dec (first quarter), FY2024 vs FY2025 vs FY2026, by agency ($B)",
     q1.filter(F.col(OBL) > 0).groupBy("awarding_agency_name").pivot("fy", [2024, 2025, 2026]).agg(F.sum(OBL) / B).orderBy(F.desc("2025")), 15)

# ---------------- competition trends ----------------
base = c.filter((F.col("modification_number") == "0") & F.col("fy").between(2023, 2025))
nc = F.upper(F.col("extent_competed")).rlike("NOT COMPETED|NOT AVAILABLE")
show("not-competed share of new-award $, by agency and fy",
     base.groupBy("awarding_agency_name").pivot("fy", [2023, 2024, 2025])
         .agg(F.sum(F.when(nc, F.col(OBL)).otherwise(0)) / F.sum(OBL) * 100).orderBy(F.desc("2025")), 20)
offers = F.col("number_of_offers_received").cast("int")
show("single-bid share of competed new-award $ by fy (where bids recorded)",
     base.filter(F.upper(F.col("extent_competed")).contains("FULL AND OPEN") & offers.isNotNull())
         .groupBy("fy").agg((F.sum(F.when(offers == 1, F.col(OBL)).otherwise(0)) / F.sum(OBL) * 100).alias("pct_single_bid"),
                            (F.sum(OBL) / B).alias("usd_B")).orderBy("fy"))
show("top recipients of not-competed new-award $, FY2023-2025",
     base.filter(nc).groupBy("recipient_name").agg((F.sum(OBL) / B).alias("usd_B"), F.count("*").alias("awards")).orderBy(F.desc("usd_B")), 15)
print("\nDONE", flush=True)
