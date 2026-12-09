# live

Keeps the lakehouse current. USAspending reloads its database **every night**, but the Award Data Archive that `ingest/` pulls is rebuilt only **once a month** (the files we have are dated 2026-11-06). This stage pulls the contract transactions that changed each night and lays them over silver, so gold and the ML scores see contracts that were modified or terminated yesterday.

This folder only **adds** jobs. Nothing in `ingest/`, `clean/`, `gold/` or `ml/` is changed: the live jobs import and reuse that code.

```
            every night (Glue workflow fedspend-live, scheduled trigger)
USAspending bulk download API ── contract transactions with last_modified_date in [last run − 7 days, yesterday]
        │  1. fedspend-live-fetch   (Glue Python shell, live/fetch_changes.py)
        ▼
S3  raw/changes/contracts/load_date=YYYY-MM-DD/*.csv.gz      + _live/manifest/, _live/state.json
        │  2. fedspend-live-silver  (Glue Spark, live/glue_live.py: same cleaning as the archive)
        ▼
S3  silver/contracts_updates/load_date=YYYY-MM-DD/   Parquet → Athena fedspend_silver.contracts_updates
        │  3. fedspend-live-gold    (Glue Spark, live/glue_gold_live.py: the gold job on base + updates)
        ▼
S3  gold/   new Iceberg snapshot per run (the last 36 hours are kept: compare tonight with last night)
        │  4. fedspend-ml-score     (Glue Spark, ml/glue_ml.py --mode score: risk scores for newly signed contracts)
        ▼
S3  gold/contract_risk_scores   (see ml/README.md)
```

## How it works

- **What changed:** the bulk download API (`/api/v2/bulk_download/awards/`) filtered on `last_modified_date`. It returns the same 297 columns in the same order as the archive, so the change files go through the same silver transform (`clean.transform.build_silver`).
- **The API's `end_date` is exclusive** (tested: 12-02..12-02 returns 0 rows, 12-02..12-03 returns all 17,555 rows of 12-02), so the job asks for the day after the last day it wants.
- **Late data:** USAspending keeps filling in recent days (pulled on 12-06, 12-03 had only 174 changed contracts against 4,000–17,500 on earlier weekdays). Each run pulls the last 7 days again; silver keeps one row per transaction, so pulling a day twice is harmless.
- **Merge on read, no rewrites:** changes touch almost every fiscal year (an 11-day pull spanned FY2007–FY2027), so rewriting base silver every night would cost about as much as rebuilding it. Each night's rows go into the small `contracts_updates` table instead, and `live.transform.apply_updates` lays them over base silver: for each transaction key the newest `last_modified_date` wins. Only the touched keys are shuffled.
- **Gold without changing gold/:** `glue_gold_live.py` calls `gold.glue_gold.run()` itself and gives it a Spark session whose `read.parquet("…/silver/contracts/")` returns base + updates. Every table, quality check and report is the gold job's own. If gold ever reads silver differently, the job fails instead of silently skipping the updates.
- **Safe to re-run:** re-running a day replaces only that day's files. `_live/state.json` changes only after a load landed, and never past the newest `last_modified_date` actually received, so a USAspending delay can't push unpublished days out of the lookback window. Manifests record what was pulled. A load is written to silver only if its checks pass.
- **Robust downloads:** API calls back off on errors (including non-JSON replies), status polls slow down from 15 s to 2 min, and a dropped download resumes where it stopped.
- **Checks** (report in `s3://fedspend/_quality/live/<run>.json`, job fails on any): rows read = USAspending's own row count (±1%), one row per transaction key, same columns and types as base silver. Gold's own checks run in step 3.

Tested on real data: 11 days of contract changes (modified 2026-11-23 to 12-03) = 70,281 rows read (USAspending reported 70,281), 70,228 kept (53 before FY2007), 1,131 terminations, 47% of rows in FY2027 (October–November 2026). A local run of the unchanged gold job on base + updates passes all its checks (`tests/test_live_transform.py`).

## Files

| File | Purpose |
|---|---|
| `fetch_changes.py` | Plans the date window, requests the file, waits for USAspending to build it, downloads, checks it, gzips the CSVs into `raw/changes/`. Standard library + boto3, Python 3.9 (Glue Python shell). |
| `transform.py` | Pure functions: fiscal year from `action_date`, `build_updates`, `check_updates`, `apply_updates`. |
| `glue_live.py` | Glue Spark job: landed loads → `silver/contracts_updates/`, table registration, quality report. |
| `glue_gold_live.py` | Glue Spark job: runs the gold job on base silver + updates. |
| `aws/glue-live-s3-policy.json` | Extra S3 permissions for the Glue role: write `raw/changes/` and `_live/`. |

## Running by hand

```bash
python live/fetch_changes.py --bucket fedspend --dry-run      # show the window and request, change nothing
python live/fetch_changes.py --bucket fedspend                # first run starts 7 days before the archive date
aws glue start-job-run --job-name fedspend-live-silver
aws glue start-job-run --job-name fedspend-live-gold --arguments '{"--tables":"all"}'
```

While the nightly refresh is on, rebuild gold with `fedspend-live-gold` rather than `fedspend-gold`; the plain gold job reads base silver only, so its snapshot would leave out the nightly changes until the next live run.

## Setting it up

All three jobs run as their own Glue role, `fedspend-glue-live` (the other jobs' roles are untouched): Glue trust policy, the AWS managed `AWSGlueServiceRole`, and `aws/glue-live-s3-policy.json`. Code goes next to the other jobs' scripts. These are the commands used on 2026-12-07.

```bash
aws iam create-role --role-name fedspend-glue-live --assume-role-policy-document file://clean/aws/glue-trust-policy.json
aws iam attach-role-policy --role-name fedspend-glue-live --policy-arn arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole
aws iam put-role-policy --role-name fedspend-glue-live --policy-name fedspend-live-s3 --policy-document file://live/aws/glue-live-s3-policy.json

aws s3 cp live/fetch_changes.py   s3://fedspend/scripts/live/fetch_changes.py
aws s3 cp live/glue_live.py       s3://fedspend/scripts/live/glue_live.py
aws s3 cp live/glue_gold_live.py  s3://fedspend/scripts/live/glue_gold_live.py
zip -r live.zip clean gold live -x '*__pycache__*' && aws s3 cp live.zip s3://fedspend/scripts/live/live.zip

aws glue create-job --name fedspend-live-fetch --role fedspend-glue-live \
  --command Name=pythonshell,PythonVersion=3.9,ScriptLocation=s3://fedspend/scripts/live/fetch_changes.py \
  --max-capacity 0.0625 --timeout 180 --max-retries 0 --default-arguments '{"--bucket":"fedspend"}'

aws glue create-job --name fedspend-live-silver --role fedspend-glue-live --glue-version 5.0 \
  --worker-type G.1X --number-of-workers 2 --timeout 30 --max-retries 0 \
  --command Name=glueetl,PythonVersion=3,ScriptLocation=s3://fedspend/scripts/live/glue_live.py \
  --default-arguments '{"--bucket":"fedspend","--extra-py-files":"s3://fedspend/scripts/live/live.zip","--enable-glue-datacatalog":"true","--TempDir":"s3://fedspend/glue-temp/"}'

# same settings as fedspend-gold, different script
aws glue create-job --name fedspend-live-gold --role fedspend-glue-live --glue-version 5.0 \
  --worker-type G.1X --number-of-workers 10 --timeout 60 --max-retries 0 \
  --command Name=glueetl,PythonVersion=3,ScriptLocation=s3://fedspend/scripts/live/glue_gold_live.py \
  --default-arguments '{"--bucket":"fedspend","--tables":"all","--extra-py-files":"s3://fedspend/scripts/live/live.zip","--datalake-formats":"iceberg","--conf":"spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions","--enable-glue-datacatalog":"true","--enable-auto-scaling":"true","--TempDir":"s3://fedspend/glue-temp/"}'

# the first run catches up from 7 days before the archive date in one window
aws glue start-job-run --job-name fedspend-live-fetch --arguments '{"--max-days":"45"}'

# nightly schedule
aws glue create-workflow --name fedspend-live
aws glue create-trigger --workflow-name fedspend-live --name fedspend-live-nightly --type SCHEDULED \
  --schedule "cron(0 11 * * ? *)" --actions JobName=fedspend-live-fetch --start-on-creation   # 6 AM New York
aws glue create-trigger --workflow-name fedspend-live --name fedspend-live-silver-after-fetch --type CONDITIONAL \
  --predicate '{"Conditions":[{"LogicalOperator":"EQUALS","JobName":"fedspend-live-fetch","State":"SUCCEEDED"}]}' \
  --actions JobName=fedspend-live-silver --start-on-creation
aws glue create-trigger --workflow-name fedspend-live --name fedspend-live-gold-after-silver --type CONDITIONAL \
  --predicate '{"Conditions":[{"LogicalOperator":"EQUALS","JobName":"fedspend-live-silver","State":"SUCCEEDED"}]}' \
  --actions JobName=fedspend-live-gold --start-on-creation
aws glue create-trigger --workflow-name fedspend-live --name fedspend-ml-score-after-gold --type CONDITIONAL   --predicate '{"Conditions":[{"LogicalOperator":"EQUALS","JobName":"fedspend-live-gold","State":"SUCCEEDED"}]}'   --actions JobName=fedspend-ml-score --start-on-creation
```

Pause it: `aws glue stop-trigger --name fedspend-live-nightly`.

**Rough cost per night:** fetch ≈ $0.01 (1/16 DPU, mostly waiting on USAspending), silver updates ≈ $0.05 (2 workers, a few minutes), gold rebuild ≈ $1.70 (the same as a normal gold run).

## Querying what's new (Athena)

```sql
-- Contract terminations that arrived in each nightly load
SELECT load_date, awarding_agency_name, count(*) AS terminations
FROM fedspend_silver.contracts_updates
WHERE load_date >= '2026-12-01' AND is_terminated
GROUP BY 1, 2 ORDER BY 1 DESC, 3 DESC;

-- How a gold table changed since last night (Iceberg time travel; versions older than 36 hours are deleted)
SELECT fy, sum(obligations) FROM fedspend_gold.agency_fy FOR TIMESTAMP AS OF (current_timestamp - interval '1' day)
WHERE fy >= 2026 GROUP BY 1;
```

## Known limits

- **Deleted transactions** don't appear in the bulk download (they are just gone), so a deletion stays in our data until the next monthly archive rebuild (`ingest.py --force` for the current year, then silver). After that rebuild, clear `silver/contracts_updates/` for loads older than the new archive date.
- **FY2027 CPI is partial:** `cpi_fy` runs through the newest published month, so FY2027's factor comes from the months out so far and firms up as BLS publishes more. The CPI file in `reference/cpi/` must be refreshed for new months (see `ingest/README.md`).

## Why not Kafka

Kafka is for continuous event streams. USAspending publishes a **nightly batch**, so a broker would sit idle 23 hours a day and still be fed by the same nightly pull. Amazon MSK is also not available on the project's AWS Free plan. A scheduled batch with a high-water mark (`_live/state.json`) and idempotent loads is the standard pattern for this kind of source.
