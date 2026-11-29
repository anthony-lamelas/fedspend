# clean

Spark jobs (AWS Glue) that turn raw CSV into the cleaned **silver** layer:
select columns, fix types, merge company-name variants, remove duplicate transactions, write Parquet partitioned by fiscal year, and run data-quality checks.
