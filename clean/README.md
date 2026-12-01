# clean (silver layer)

Turns the raw USAspending CSVs in `s3://fedspend/raw/csv/` into **cleaned, typed, de-duplicated Parquet** tables in `s3://fedspend/silver/`, registered in the Glue Data Catalog database **`fedspend_silver`** so they can be queried in Athena.

## Tables

| Table | Source | Partitioned by |
|---|---|---|
| `contracts` | `raw/csv/contracts/` (~83 of 297 columns kept) | `fy` |
| `assistance` | `raw/csv/assistance/` (~57 of 116 columns kept) | `fy` |
| `cpi_monthly`, `state_population`, `naics_codes`, `assistance_listings` | `reference/` | — |

Format: Parquet with Zstd compression, files of ~100–200 MB, rows sorted by agency and date within each year so Parquet's min/max statistics let queries skip data.

## What silver does

1. **Reads** all raw columns as text with `multiLine=true` (assistance has line breaks inside quoted fields).
2. **Keeps and types** the columns listed in `schema.py`: exact `DECIMAL(23,2)` money, dates, timestamps, booleans, integers. Blank strings become null; unparseable values become null.
3. **Adds** `fy` (from the folder), `recipient_key` (parent UEI → UEI → DUNS → normalized name) and flag columns (`is_base_award`, `is_deobligation`, `is_terminated`, `is_grant`, `is_benefit_payment`, `is_aggregate_record`, …). Nothing is deleted: analyses filter on the flags.
4. **De-duplicates** on the transaction key, keeping the newest `last_modified_date`.
5. **Writes** Parquet and registers the table, then writes a **data-quality report** to `s3://fedspend/_quality/silver_<dataset>/<run>.json`. The job fails if a hard rule fails (missing year, null or duplicate keys, contracts row count ≠ ingest manifests).

## Dropped columns (still in `raw/`)

Detailed yes/no business flags (~90), procurement-rule fields (~45), addresses/phone/fax, **officer names and pay (personal data)**, Treasury/budget-account lists, outlays, raw and DBA names, duplicate code/name pairs.

## Files

| File | Purpose |
|---|---|
| `schema.py` | Kept columns and types (single source of truth) |
| `codes.py` | FIPS → state map, assistance type groups |
| `transform.py` | Pure DataFrame functions (unit-tested) |
| `quality.py` | Quality report and hard rules |
| `glue_silver.py` | Glue entry point: `--dataset contracts|assistance|reference`, `--years all|2024|2019-2021` |
| `aws/*.json` | Glue role trust policy and bucket-scoped S3 policy |

## Running

Glue job `fedspend-silver` (Glue 5.0, 10 × G.1X workers):

```bash
aws glue start-job-run --job-name fedspend-silver --arguments '{"--dataset":"contracts","--years":"2024"}'
```

Test locally: `pytest -q` (Spark tests need Linux or WSL with Java 17/21; they always run in CI).
