# AGENTS.md — team instructions for AI coding agents (fedspend)

Applies to every agent (Claude Code, Codex, Cursor, …) working in this repo. Personal preferences live in each person's own untracked CLAUDE.md / tool config; this file holds only team rules.

## Project
NYU CS-GY 6513 Big Data final project. Lakehouse on AWS for USAspending federal spending data, FY2007–2026.
- AWS region: **us-east-2 only** (project is on the AWS Free plan; EMR and MSK are not available).
- Storage: S3 bucket `fedspend`. Layers: `raw/` (bronze, never edited) → `silver/` → `gold/`; lookups in `reference/`.
- Processing: PySpark on AWS Glue; ML with Spark MLlib; SQL via Athena + Glue Data Catalog.
- Folders: `ingest/` `clean/` `gold/` `ml/` `notebooks/` `tests/` `docs/`.

## Rules
- Never commit data files, credentials, AWS profile names, account IDs, or anyone's NetID/email.
- Write pipeline logic as plain PySpark in `.py` modules; notebooks are for exploration and charts only.
- Keep transformation logic in pure functions (DataFrame in → DataFrame out) so it can be tested without AWS. Job entry points only handle arguments, reading, writing.
- Work on a branch and open a pull request; CI must pass before merging to main.
- Don't create AWS resources or run jobs that cost money without the human's go-ahead.

## Testing — what to add when you change code
CI (`.github/workflows/ci.yml`) runs `ruff check` and `pytest` on every PR. Tests must never touch AWS or the network; use fixtures in `tests/fixtures/` and mocks.

| When you add or change… | Add these tests |
|---|---|
| A helper / parsing function | **Unit test** in `tests/` covering normal input, edge cases, and bad input |
| Code that calls an external API or the AWS CLI | Unit test with the call **mocked** (incl. retries/backoff and error paths) |
| A Spark transformation (`clean/`, `gold/`) | **Transformation test** using the `spark` fixture and a few hand-written rows with a known expected output. Include the messy cases: duplicates, nulls, negative obligations, name variants |
| Anything that reads a source file or a table another job writes | **Schema contract test**: required columns and types present (see `tests/fixtures/schema/`) |
| An ML pipeline (`ml/`) | Test features and the **train/test split by fiscal year (no future leakage)**; a tiny smoke-train on fixture data. No accuracy assertions in CI |
| A Spark job that writes a layer | **Data quality checks inside the job** (not CI): row counts vs input, all fiscal-year partitions present, no null keys, no duplicate keys, totals in expected range. Write a report to `s3://fedspend/_quality/` and fail on hard rules |

Keep fixtures tiny (tens of rows). Name tests after behavior, e.g. `test_dedupes_repeated_transaction_keys`. If a bug is found, first add a test that reproduces it.

### Planned tests per pipeline stage (add them when the stage is built)
- **`clean/` (silver):** transformation tests on hand-written fixture rows covering a duplicate transaction key, a negative obligation, company-name variants of one recipient, fiscal year derived from `action_date` (October starts the next fiscal year), and bad dates / nulls. Plus a schema test on the silver output.
- **`gold/`:** award-level rollup tests on fixtures with known answers: base award vs modifications, obligation sums, distinct award and recipient counts.
- **`ml/`:** test the feature pipeline and the train/test split by fiscal year (no future leakage); a tiny-model smoke test, not accuracy tests.
- **Data quality inside each Spark job (not CI):** row counts vs the ingest manifest in `_ingest/manifest/` (±2%), every fiscal-year partition present, no null award keys, no duplicate transaction keys, yearly totals vs USAspending's published totals. Write a report to `s3://fedspend/_quality/<job>/<run>.json` and fail the job on hard rules.
- **`main` is branch-protected:** CI must pass before merging.

### Environment notes
- `ingest/` scripts run on the EC2 machine's system Python **3.9** (Amazon Linux 2023): keep them standard-library only and 3.9-compatible. Never `pip install` into that system Python (it breaks the AWS CLI); use a venv.
- Spark tests are marked `@pytest.mark.spark` and need Java 8/11/17. They skip locally on newer Java and always run in CI (Java 17).

### Raw data facts (from the ingest run)
- **Assistance CSVs contain line breaks inside quoted text fields** (about 4% of records, mostly descriptions). Read them with `spark.read.option("multiLine", True).option("escape", '"')`; a plain line-based read silently splits those records into broken rows. Contracts CSVs have a few too (older years, e.g. 4 records in FY2007 with a line break in the country-name field), so always read both the same way. Add a `clean/` test fixture with a quoted multi-line description.
- Manifest `lines` in `_ingest/manifest/*.json` counts line breaks, **not records**. Every archive CSV holds exactly 1,000,000 records except the last per year; take true row counts from Spark.
- Contracts files have 297 columns and assistance 116, the same across FY2007–2026. Required columns are in `tests/fixtures/schema/required_columns.json`.
- Assistance has no place-of-performance state *code*, but it does have the state FIPS number and name; silver derives `place_state_code` from the FIPS number.
- Contracts carry company IDs for every year (`recipient_uei` 100%, `recipient_parent_uei` 97–100%, even FY2007). Most assistance rows are aggregate records (payments to individuals) with no company ID.

### Querying (Athena)
Console walkthrough and starter queries: `docs/athena-console.md`.
- Use **`fedspend_gold`** for analysis and charts; go to `fedspend_silver` only when gold lacks a column. Never query raw CSVs.
- Always **filter on the partition column** (`fy`, or `first_fy` for award tables) and **select only the needed columns**. Never `SELECT *` on contracts, assistance or the award tables.
- The `primary` workgroup caps each query at 10 GB scanned (about $0.05). A query that hits the cap needs a better filter, not a higher cap.
- Report numbers should be pinned with Iceberg time travel (`FOR TIMESTAMP AS OF ...`) and the snapshot time noted in the report.
- Constant dollars are FY2026 dollars (`*_fy2026usd`). FY2026 CPI averages 11 months, because October 2025 was never published.

## Before finishing a change
Run `ruff check .` and `pytest -q` locally and confirm they pass; mention in the PR what tests you added.
