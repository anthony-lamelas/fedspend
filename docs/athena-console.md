# Using Athena and the AWS console

How to look at the fedspend data yourself in the AWS Management Console. You need to be invited to the
project as a team member first (the project owner does this in AWS Settings). No extra permissions are
needed.

## 1. Open the Athena query editor

1. Sign in to the AWS Management Console (the same sign-in as AWS Settings).
2. Check the Region menu in the top right says **US East (Ohio)** (us-east-2). Our tables don't exist in
   any other Region, so the database list will be empty if this is wrong.
3. Search "Athena" in the top bar and open **Query editor**, or go to
   <https://us-east-2.console.aws.amazon.com/athena/home?region=us-east-2#/query-editor>.
4. Make sure the **Workgroup** menu (top right of the editor) shows `primary`. It already has a query result
   location (`s3://fedspend/athena-results/`) and a 10 GB-per-query scan limit.

**What Athena is:** a SQL engine that reads our files in S3 directly, with no database server running. You
pay only for the data each query reads (about $5 per TB scanned). The left panel shows the **Glue Data
Catalog**, which records which tables exist and where their files are.

## 2. Find the tables

In the left panel set **Data source** to `AwsDataCatalog`, then pick a **Database**:

| Database | What's in it | Use it for |
|---|---|---|
| `fedspend_gold` | Business-ready Iceberg tables: award rollups, agency/state/recipient/industry summaries, CPI | Analysis and charts (start here) |
| `fedspend_silver` | Cleaned, typed transactions (one row per contract action) | Only when gold lacks a column |

Expand a table to see its columns. Definitions of every gold table are in [`gold/README.md`](../gold/README.md).
**Preview table** (the ⋮ menu) is fine on small summary tables; on the big tables write a filtered query
instead.

## 3. Starter queries

Paste into the editor and press **Run** (Ctrl+Enter). Each of these scans well under 2 MB.

**Contract spending, nominal vs inflation-adjusted (FY2026 dollars):**

```sql
SELECT fy,
       ROUND(SUM(obligations) / 1e9, 1)           AS nominal_billions,
       ROUND(SUM(obligations_fy2026usd) / 1e9, 1) AS fy2026_dollars_billions
FROM fedspend_gold.agency_fy
WHERE category = 'contract'
GROUP BY fy
ORDER BY fy;
```

**Most concentrated industries in FY2024** (HHI 10,000 = one vendor gets everything):

```sql
SELECT naics_code, naics_title, ROUND(obligations / 1e9, 2) AS billions,
       ROUND(hhi) AS hhi, top_recipient_name, ROUND(top_share * 100, 1) AS top_share_pct
FROM fedspend_gold.industry_fy
WHERE fy = 2024 AND obligations > 1e9
ORDER BY hhi DESC
LIMIT 15;
```

**The September rush: share of each agency's FY2024 contract dollars obligated in the last week of the
fiscal year (Sep 24-30):**

```sql
SELECT awarding_agency_name,
       ROUND(100 * CAST(SUM(last_week_obligations) AS DOUBLE)
                 / CAST(SUM(obligations) AS DOUBLE), 1) AS pct_in_last_week
FROM fedspend_gold.agency_month
WHERE fy = 2024 AND category = 'contract'
GROUP BY awarding_agency_name
HAVING SUM(obligations) > 1e10
ORDER BY pct_in_last_week DESC;
```

Dollar columns are exact decimals, so dividing one by another rounds to whole numbers. Cast to `DOUBLE`
first when you compute a ratio or percentage, as above.

**Time travel (Iceberg):** gold keeps each table's versions from the last 36 hours, plus the
versions tagged `report_2026_12` that the report's numbers were computed on (older versions are
deleted to save storage; see `gold/versions.py`). Look up a tagged version's id, then query it:

```sql
SELECT name, snapshot_id FROM "fedspend_gold"."agency_fy$refs";

SELECT fy, ROUND(SUM(obligations) / 1e9, 1) AS billions
FROM fedspend_gold.agency_fy FOR VERSION AS OF 6137151851984975445   -- the report_2026_12 version
WHERE fy >= 2024
GROUP BY fy
ORDER BY fy;
```

Numbers that go into the report should be pinned this way, by version id, with the id noted.
`FOR TIMESTAMP AS OF` still works for times within the last 36 hours.

## 4. Habits that keep queries cheap and fast

- Read the **Data scanned** figure under each result; that is what you pay for.
- **Filter on the partition column** (`fy`, or `first_fy` on `contract_awards`) and
  **select only the columns you need**. Athena then skips the other files and columns (the Parquet and
  partitioning payoff).
- Never `SELECT *` on the award tables or on silver `contracts`.
- A query that hits the 10 GB cap stops with a bytes-scanned-limit error. Add a filter; don't raise the cap.
- **Save** queries you reuse (they appear under **Saved queries**) and use **Download results** (CSV) to
  pull a result into a spreadsheet. Charts for the report should come from code in `notebooks/` so they
  can be re-run.

## 5. Where everything else lives

| What | Where in the console |
|---|---|
| The files (raw, silver, gold, reference) | **S3** → bucket `fedspend` |
| Data-quality reports from each job | **S3** → `fedspend/_quality/silver/` and `_quality/gold/` (JSON) |
| The Spark jobs, run history and logs | **AWS Glue** → **ETL jobs** → `fedspend-silver` / `fedspend-gold` → **Runs** |
| Table definitions | **AWS Glue** → **Data Catalog** → **Databases** → `fedspend_gold` / `fedspend_silver` |
| Spending so far | **Billing and Cost Management** → **Cost Explorer**; credits are in AWS Settings → Billing |

Don't start Glue jobs or create resources from the console without checking with the team first: Glue
runs cost money, and the jobs overwrite their output tables.
