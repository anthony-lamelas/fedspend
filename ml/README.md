# ml

Spark MLlib models that flag contracts likely to run into trouble, using only what is known on the day a contract is awarded. Trained on earlier years, tested on later years, predictions written back as a gold table.

## What is predicted

All from what is known on the day of award. The job writes one row per contract to `fedspend_gold.contract_risk_predictions`:

| Question | Column | Meaning |
|---|---|---|
| Will it be terminated within two years? | `p_terminated` | Any termination |
| | `p_terminated_convenience` | The government cancelled it |
| | `p_terminated_default` | Terminated for default or cause (the contractor failed) |
| Will its value go down? | `p_value_down` | Final value ends below the starting value |
| When? | `days_to_1pct_termination_risk` | Days after award until the chance of termination reaches 1%; 36,500 (100 years) means it never does |
| How much? | `predicted_value_ratio` | Final value / starting value: 1.0 = no change, 0.8 = ends 20% lower |

- **Rows:** ordinary contracts from `fedspend_gold.contract_awards` with `base_in_data`, `NOT is_idv_vehicle` and a positive starting value. The convenience/default split comes from the termination actions in silver contracts.
- **Features:** agency and sub-agency, NAICS, product/service code, award type, competition, set-aside, pricing type, state, small business, award month, starting value, base obligation, number of bids. Outcome columns are never features (a test enforces it).
- **Models:** feature hashing, then logistic regression for the four `p_*` scores (the rare "yes" class is weighted up, so they rank contracts by risk and are not calibrated rates), Weibull survival regression for "when", and linear regression on the log value ratio for "how much".
- **Why "when" is not a date:** under 1% of contracts are terminated, so a predicted termination date would be "never" for almost all of them. How quickly the risk reaches 1% is the number that differs between contracts.
- **Split:** train on awards made before FY2022, test on FY2022 onward. Awards too recent to have a two-year outcome are scored but not used for testing; the survival model also learns from them.
- **Value columns** are limited to awards where `value_consistent`.

## Running

On AWS Glue (job `fedspend-ml`, same settings, role and code package as `fedspend-gold`, script `ml/glue_ml.py`):

```bash
aws glue start-job-run --job-name fedspend-ml
```

It writes `fedspend_gold.contract_risk_predictions` and a report with the test metrics (area under the precision-recall and ROC curves; RMSE, MAE and R² for the value ratio) to `s3://fedspend/_quality/ml/`.

On NYU JupyterHub or Dataproc, with copies of the `contract_awards` and silver `contracts` tables and this repo on the Python path:

```python
from pyspark.sql import functions as F
from ml import glue_ml

awards = spark.read.parquet("contract_awards/")
contracts = spark.read.parquet("silver_contracts/")  # only termination actions are used
as_of = awards.agg(F.max("last_action_date")).first()[0]
predictions, metrics = glue_ml.run(awards, contracts, as_of)
print(metrics)
```

## Files

| File | Purpose |
|---|---|
| `transform.py` | Pure functions: features, labels, year split, and fit / score / evaluate for each model (unit-tested) |
| `glue_ml.py` | Glue entry point; `run()` also works in a notebook |
