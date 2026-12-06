# fedspend

Final project for **CS-GY 6513 Big Data (NYU, Fall 2026)**: a big-data pipeline and analysis of U.S. federal spending using USAspending.gov federal contract transactions, FY2007–FY2026.

> **Status:** setting up. The research question is being finalized; current findings and candidate framings are in [`docs/meeting-brief.html`](docs/meeting-brief.html). Presentation: Wed 9 Dec 2026, 7:15 PM.

## Architecture

A lakehouse on AWS (region **us-east-2**), staying within the AWS Free plan:

```
USAspending Award Data Archive
        │  ingest/  (temporary EC2 machine streams files into S3)
        ▼
S3  raw/       bronze: unzipped CSV.gz exactly as published, never edited
        │  clean/   (Spark on AWS Glue)
        ▼
S3  silver/    cleaned transactions, Parquet partitioned by fiscal year
        │  gold/    (Spark on AWS Glue)
        ▼
S3  gold/      award-level rollups, summary tables, ML features
        │  ml/      (Spark MLlib on AWS Glue)
        ▼
S3  gold/      model predictions
        │
        ▼
Glue Data Catalog + Athena (SQL)  →  notebooks/ charts  →  report and slides
```

| Layer | Technology | Why |
|---|---|---|
| Storage | Amazon S3 | Cheap, shared by the whole team, no cluster needed |
| Processing | Apache Spark on AWS Glue | ~20 years / hundreds of GB of raw CSV is beyond one machine |
| File format | Parquet, partitioned by `fy` | Columnar: queries read only the columns and years they need |
| Machine learning | Spark MLlib | Trains on the full dataset in the same Spark jobs |
| Table catalog | Glue Data Catalog (Hive-compatible metastore) | Lets Athena and Spark see the same tables |
| SQL access | Amazon Athena | Anyone on the team can query from the browser |

## Repository layout

| Folder | Contents |
|---|---|
| `ingest/` | Download USAspending archive files into S3 (bronze) |
| `clean/` | Spark jobs: raw CSV → cleaned Parquet (silver) |
| `gold/` | Spark jobs: silver → business-ready summary tables (gold) |
| `ml/` | Spark MLlib feature engineering, training, evaluation |
| `notebooks/` | Exploration and charts for the report |
| `exploration/` | First-pass Spark queries run on NYU Dataproc, with their output |
| `docs/` | Meeting brief, report and slide drafts |

## Data

- **Source:** [USAspending.gov Award Data Archive](https://www.usaspending.gov/download_center/award_data_archive): one zip per fiscal year of contract transactions, 297 columns. (Assistance, i.e. grants and loans, was pulled at first and later dropped: the project covers contracts only.)
- **Unit:** each row is one *transaction*: an original award or a modification to it. Sum `federal_action_obligation` for dollars; count distinct `*_award_unique_key` for awards.
- **Data files are never committed to git.** They live in S3 (see `.gitignore`).

## Getting access

1. **AWS:** accept the "team member" invitation email for the project, then sign in to the AWS Management Console. Use region **US East (Ohio), us-east-2** for everything.
2. **GitHub:** accept the collaborator invitation to this repo.
3. **AWS CLI (optional):** `aws login --region us-east-2 --profile <your-profile-name>`.
