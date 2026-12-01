# gold

Business-ready **Iceberg** tables built from silver by the Glue job `fedspend-gold`, in the Glue Data Catalog database **`fedspend_gold`** (data under `s3://fedspend/gold/`). These are the tables to use for analysis, charts and the report.

These are the **core** tables every framing needs. Framing-specific tables and ML feature tables get added once the team picks its question.

## Conventions

- **`category`:** `contract` for contracts. For assistance: `grant`, `loan`, `benefit_payment` (Social Security, Medicare and other direct payments), `insurance`, or `other`.
- **Dollars:** the sum of `federal_action_obligation`, so negative deobligations are included, as USAspending reports it. `deobligated` shows the money pulled back, as a positive number.
- **Constant dollars:** `*_fy2026usd` columns are in **FY2026 dollars**, using CPI-U (all items, seasonally adjusted) averaged over each fiscal year (October–September). FY2026 averages 11 months because BLS never published October 2025 CPI during the government shutdown.
- **Nothing is filtered out** except in `recipient_fy`, which skips aggregate assistance records (payments to individuals that have no company).
- **Fiscal year:** October–December belong to the next year (October 2023 is FY2024). `fiscal_month`: October = 1 … September = 12.

## Tables

| Table | One row per | Highlights |
|---|---|---|
| `cpi_fy` | fiscal year | `cpi_avg`, `months`, `to_fy2026_factor` |
| `contract_awards` | contract award, all years combined | starting and final value, growth ratio, base, option, funding-only and **scope-change** obligations, deobligated, ever terminated and first termination date, base-award competition and bids, `base_in_data` (false if the award began before FY2007), `is_idv_vehicle` (umbrella contract), `value_consistent` |
| `assistance_awards` | assistance award | program (CFDA), category, aggregate flag, recipient type, new-award date, totals, loan face value |
| `agency_fy` | agency × fiscal year × category | obligations (nominal and FY2026 dollars), transactions, new awards, deobligated, terminated awards |
| `agency_month` | agency × month × category | `fiscal_month`, obligations, terminations, **`last_week_obligations`** (September 24–30) |
| `state_fy` | place-of-performance state × fiscal year × category | obligations, population, **`fy2026usd_per_person`** (FY2026 uses 2025 population) |
| `recipient_fy` | company (`recipient_key`) × fiscal year × category | obligations, awards, agencies, `share_of_category` |
| `industry_fy` | NAICS code × fiscal year (contracts) | sector, title (NAICS edition in force that year), vendors, **`hhi`**, top firm and its share |

**Definitions to keep in mind:**
- **Starting value:** the base award's `base_and_all_options_value`.
- **Final value:** the sum of every action's `base_and_all_options_value` (each action records a *change*).
- **`value_consistent`:** final value matches USAspending's own award-level `award_potential_value`. Filter on it, and on `base_in_data` and `NOT is_idv_vehicle`, for clean cost-growth analysis.
- **Scope-change obligations:** change orders, in-scope supplemental agreements, additional work and definitized change orders.

## Querying in Athena

- **Filter by year:** large tables are partitioned (`contract_awards` and `assistance_awards` by `first_fy`; `recipient_fy` by `fy`), so filtering on those columns skips data.
- **Select only the columns you need.**
- **Scan limit:** each query is capped at 10 GB scanned (about $0.05).

```sql
-- Contract spending by agency, FY2026 dollars, last five years
SELECT awarding_agency_name, fy, ROUND(obligations_fy2026usd / 1e9, 1) AS billions
FROM fedspend_gold.agency_fy
WHERE category = 'contract' AND fy >= 2022
ORDER BY fy, billions DESC;

-- Most concentrated large federal markets in FY2024
SELECT naics_code, naics_title, ROUND(obligations / 1e9, 1) AS billions, vendors, ROUND(hhi) AS hhi,
       top_recipient_name, ROUND(top_share * 100, 1) AS top_pct
FROM fedspend_gold.industry_fy
WHERE fy = 2024 AND obligations > 1e9
ORDER BY hhi DESC LIMIT 10;

-- Iceberg time travel: the table as it was at a past moment (pin the report's numbers)
SELECT SUM(obligations) FROM fedspend_gold.agency_fy FOR TIMESTAMP AS OF TIMESTAMP '2026-12-01 06:00:00 UTC';

-- Iceberg history: every snapshot (rebuild) of a table
SELECT * FROM "fedspend_gold"."agency_fy$history";
```

## Rebuilding

```bash
aws glue start-job-run --job-name fedspend-gold --arguments '{"--tables":"all"}'
aws glue start-job-run --job-name fedspend-gold --arguments '{"--tables":"agency_fy,state_fy"}'
```

Each run reconciles every table it writes with silver to the cent, writes a report to `s3://fedspend/_quality/gold/`, and fails if anything doesn't match.

## Files

| File | Purpose |
|---|---|
| `transform.py` | Pure functions, silver → gold (unit-tested with hand-built rows) |
| `quality.py` | Reconciliation checks |
| `glue_gold.py` | Glue entry point; writes Iceberg with `createOrReplace()` |
| `aws/glue-gold-s3-policy.json` | Role permissions: read silver, write gold |
