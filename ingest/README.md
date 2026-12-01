# ingest

Lands the raw data in S3 (**bronze layer**): USAspending's full Award Data Archive (contracts and assistance, FY2007–FY2026) plus four small reference tables.

## What gets pulled

| Dataset | Years | Zips | Zipped | Unzipped | CSV files |
|---|---|---|---|---|---|
| Contracts | FY2007–2026 | 20 | 28.8 GB | 203 GB | 108 |
| Assistance | FY2007–2026 | 20 | 19.6 GB | 162 GB | 140 |

Reference tables: CPI (FRED `CPIAUCSL`), state population (Census, 2000–2025), NAICS codes (2007/2012/2017/2022 editions), Assistance Listings (SAM.gov).

## S3 layout (`s3://fedspend/`)

```
raw/zips/<type>/FY2024_All_Contracts_Full_20261106.zip         untouched originals
raw/csv/<type>/fy=2024/FY2024_All_Contracts_Full_20261106_1.csv.gz   what Spark reads
reference/<table>/raw/...                                       untouched sources
reference/<table>/<table>.csv                                   tidy CSV for Spark/Athena
_ingest/manifest/<type>_FY<year>.json                           what was pulled: sizes, line counts, timing
_ingest/logs/run-<timestamp>.log                                machine log (updated every 2 min)
scripts/ingest/                                                 copy of these scripts for the machine
```

`fy=YYYY` folders let Spark and Athena treat fiscal year as a column and skip years a query doesn't need.

## Files

| File | Purpose |
|---|---|
| `ingest.py` | Per type/year: look up the zip URL (rate-limited API call) → download (resumable) → verify size and CRCs → upload the zip → stream each CSV through `pigz` into S3 → write the manifest. Safe to re-run: finished years are skipped. |
| `fetch_reference.py` | Downloads the reference sources, keeps the originals, writes one tidy CSV per table. |
| `bootstrap.sh` | EC2 startup script: installs tools, runs the above, uploads the log, then shuts down (the machine terminates itself). Hard 4-hour safety cutoff. |
| `verify.py` | Compares S3 to the manifests and prints a totals table. |
| `aws/*.json` | IAM trust policy and the bucket-scoped S3 policy for the machine's role. |

**Known quirk:** FRED (the CPI source) times out for requests from AWS machines. If the CPI table fails on EC2, run it from a laptop instead; it writes to the same S3 location:

```bash
AWS_PROFILE=<your-profile> python ingest/fetch_reference.py --bucket fedspend --tables cpi
```

**Line counts vs records:** the manifest's `lines` field counts line breaks. Assistance files have line breaks inside quoted text fields (about 4% of records), so their `lines` overstate rows; contracts counts equal rows + 1 header per file except for a handful of older records (gaps of 4–149 rows a year, under 0.01%). Read the CSVs in Spark with `multiLine=true`.

## Being polite to USAspending (rate limits)

- One listing-API call per zip, at least 3 s apart; on failure, waits 10/20/40/80/160 s (honoring `Retry-After`).
- At most 2 downloads at a time; `curl` retries and resumes interrupted downloads.
- Runs from inside AWS with a generic client label.

## Running it

The machine runs in the project's AWS account (region `us-east-2`) with role `fedspend-ingest-ec2` and security group `fedspend-ingest-sg` (no inbound access). Launch steps are in the project notes; the key settings are an on-demand `c7i.2xlarge`, Amazon Linux 2023, a 30 GB gp3 disk deleted on termination, IMDSv2 required, and shutdown behaviour `terminate`.

Check progress from any machine:

```bash
aws s3 cp s3://fedspend/_ingest/logs/<run-id>.log - | tail -20
python ingest/verify.py --bucket fedspend --profile <your-profile>
```
