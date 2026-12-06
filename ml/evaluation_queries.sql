-- Athena queries used to check the contract-risk models against real outcomes (run 3 Dec 2026).
-- Database: fedspend_gold, region us-east-2. Each query joins the model's scores
-- (contract_risk_predictions) to what actually happened (contract_awards).
--
-- "terminated" = first termination within 730 days of award, the same rule the model was trained on.
-- "flagged"    = the 1% of contracts the model scored riskiest.
--
-- To run from CloudShell, paste this helper once, then:  q <<'SQL' ... SQL
--   q() {
--     local id s
--     id=$(aws athena start-query-execution --region us-east-2 --work-group primary \
--       --query-string "$(cat)" --query QueryExecutionId --output text) || return
--     while s=$(aws athena get-query-execution --region us-east-2 --query-execution-id "$id" \
--       --query QueryExecution.Status.State --output text); [ "$s" = RUNNING ] || [ "$s" = QUEUED ]; do sleep 3; done
--     [ "$s" = SUCCEEDED ] || { aws athena get-query-execution --region us-east-2 --query-execution-id "$id" \
--       --query QueryExecution.Status.StateChangeReason --output text; return 1; }
--     aws athena get-query-results --region us-east-2 --query-execution-id "$id" \
--       --query 'ResultSet.Rows[*].Data[*].VarCharValue' --output text --no-cli-pager
--   }


-- 0. How many contracts the models see (result: 74,884,257)
SELECT COUNT(*) FROM fedspend_gold.contract_awards
WHERE base_in_data AND NOT is_idv_vehicle;


-- 1. Termination: does the signal survive without GSA? (tested awards, FY2022-2024)
WITH t AS (
  SELECT a.awarding_agency_name AS agency, p.p_terminated,
         COALESCE(a.first_termination_date <= date_add('day', 730, a.first_action_date), false) AS terminated
  FROM fedspend_gold.contract_risk_predictions p
  JOIN fedspend_gold.contract_awards a USING (contract_award_unique_key)
  WHERE p.first_fy >= 2022 AND a.first_fy >= 2022
    AND date_add('day', 730, a.first_action_date) <= DATE '2026-09-30'
),
g AS (
  SELECT 'all agencies' AS grp, * FROM t
  UNION ALL
  SELECT 'without GSA' AS grp, * FROM t WHERE COALESCE(agency, '') NOT LIKE 'General Services%'
),
c AS (SELECT grp, approx_percentile(p_terminated, 0.99) AS cut FROM g GROUP BY grp)
SELECT g.grp,
       count(*) AS contracts,
       round(100.0 * count_if(terminated) / count(*), 2) AS base_pct,
       count_if(p_terminated >= c.cut) AS flagged,
       round(100.0 * count_if(terminated AND p_terminated >= c.cut) / count_if(p_terminated >= c.cut), 2) AS flagged_terminated_pct,
       round(100.0 * count_if(terminated AND p_terminated >= c.cut) / count_if(terminated), 1) AS pct_of_terminations_caught
FROM g JOIN c ON g.grp = c.grp
GROUP BY g.grp, c.cut
ORDER BY g.grp;


-- 2. Termination by agency: the 15 agencies with the most terminations
WITH t AS (
  SELECT a.awarding_agency_name AS agency, p.p_terminated,
         COALESCE(a.first_termination_date <= date_add('day', 730, a.first_action_date), false) AS terminated
  FROM fedspend_gold.contract_risk_predictions p
  JOIN fedspend_gold.contract_awards a USING (contract_award_unique_key)
  WHERE p.first_fy >= 2022 AND a.first_fy >= 2022
    AND date_add('day', 730, a.first_action_date) <= DATE '2026-09-30'
),
c AS (SELECT approx_percentile(p_terminated, 0.99) AS cut FROM t)
SELECT agency,
       count(*) AS contracts,
       count_if(terminated) AS terminated,
       round(100.0 * count_if(terminated) / count(*), 2) AS base_pct,
       count_if(p_terminated >= cut) AS flagged,
       round(100.0 * count_if(terminated AND p_terminated >= cut) / NULLIF(count_if(p_terminated >= cut), 0), 2) AS flagged_terminated_pct
FROM t CROSS JOIN c
GROUP BY agency
ORDER BY terminated DESC
LIMIT 15;


-- 3. Value reduced, FY2026 awards only ("so far": these contracts are under a year old)
WITH t AS (
  SELECT p.p_value_down, (a.final_value < a.starting_value) AS went_down
  FROM fedspend_gold.contract_risk_predictions p
  JOIN fedspend_gold.contract_awards a USING (contract_award_unique_key)
  WHERE p.first_fy = 2026 AND a.first_fy = 2026 AND a.value_consistent
),
c AS (SELECT approx_percentile(p_value_down, 0.99) AS cut FROM t)
SELECT count(*) AS contracts,
       round(100.0 * count_if(went_down) / count(*), 2) AS base_pct,
       count_if(p_value_down >= cut) AS flagged,
       round(100.0 * count_if(went_down AND p_value_down >= cut) / NULLIF(count_if(p_value_down >= cut), 0), 2) AS flagged_went_down_pct,
       round(100.0 * count_if(went_down AND p_value_down >= cut) / NULLIF(count_if(went_down), 0), 1) AS pct_of_drops_caught
FROM t CROSS JOIN c;


-- 4. Termination and value reduced by award year, FY2022-2026 (FY2025 and FY2026 are "so far")
WITH t AS (
  SELECT p.first_fy AS fy, p.p_terminated, p.p_value_down, a.value_consistent,
         COALESCE(a.first_termination_date <= date_add('day', 730, a.first_action_date), false) AS terminated,
         COALESCE(a.final_value < a.starting_value, false) AS went_down
  FROM fedspend_gold.contract_risk_predictions p
  JOIN fedspend_gold.contract_awards a USING (contract_award_unique_key)
  WHERE p.first_fy >= 2022 AND a.first_fy >= 2022
),
c AS (
  SELECT fy, approx_percentile(p_terminated, 0.99) AS cut_t,
         approx_percentile(p_value_down, 0.99) AS cut_v
  FROM t GROUP BY fy
)
SELECT t.fy,
       count(*) AS contracts,
       round(100.0 * count_if(terminated) / count(*), 2) AS terminated_pct,
       round(100.0 * count_if(terminated AND p_terminated >= cut_t) / NULLIF(count_if(p_terminated >= cut_t), 0), 2) AS flagged_terminated_pct,
       round(100.0 * count_if(went_down AND value_consistent) / NULLIF(count_if(value_consistent), 0), 2) AS value_down_pct,
       round(100.0 * count_if(went_down AND value_consistent AND p_value_down >= cut_v) / NULLIF(count_if(value_consistent AND p_value_down >= cut_v), 0), 2) AS flagged_value_down_pct
FROM t JOIN c ON t.fy = c.fy
GROUP BY t.fy
ORDER BY t.fy;


-- 5. Share of terminations caught in the riskiest 1%, 5%, 10% and 25%, by award year
WITH t AS (
  SELECT p.first_fy AS fy, p.p_terminated,
         COALESCE(a.first_termination_date <= date_add('day', 730, a.first_action_date), false) AS terminated
  FROM fedspend_gold.contract_risk_predictions p
  JOIN fedspend_gold.contract_awards a USING (contract_award_unique_key)
  WHERE p.first_fy >= 2022 AND a.first_fy >= 2022
),
c AS (
  SELECT fy, approx_percentile(p_terminated, ARRAY[0.99, 0.95, 0.90, 0.75]) AS cut
  FROM t GROUP BY fy
)
SELECT t.fy,
       count_if(terminated) AS terminated,
       round(100.0 * count_if(terminated AND p_terminated >= cut[1]) / NULLIF(count_if(terminated), 0), 1) AS caught_top1_pct,
       round(100.0 * count_if(terminated AND p_terminated >= cut[2]) / NULLIF(count_if(terminated), 0), 1) AS caught_top5_pct,
       round(100.0 * count_if(terminated AND p_terminated >= cut[3]) / NULLIF(count_if(terminated), 0), 1) AS caught_top10_pct,
       round(100.0 * count_if(terminated AND p_terminated >= cut[4]) / NULLIF(count_if(terminated), 0), 1) AS caught_top25_pct
FROM t JOIN c ON t.fy = c.fy
GROUP BY t.fy
ORDER BY t.fy;
