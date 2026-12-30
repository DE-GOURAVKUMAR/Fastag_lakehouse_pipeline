-- Select the fastag-lakehouse-lab workgroup and AWS region ap-south-1.
-- Table names below assume Glue database fastag_lakehouse.

-- 1. Daily toll performance
SELECT event_date, toll_plaza_id, vehicle_class,
       transaction_count, successful_count, failed_count,
       reversed_count, total_amount
FROM fastag_lakehouse.gold_toll_daily
ORDER BY event_date DESC, toll_plaza_id;

-- 2. Payment success rate by toll plaza
SELECT toll_plaza_id,
       SUM(successful_count) AS successful_transactions,
       SUM(transaction_count) AS total_transactions,
       ROUND(100.0 * SUM(successful_count) / NULLIF(SUM(transaction_count), 0), 2) AS success_pct
FROM fastag_lakehouse.gold_toll_daily
GROUP BY toll_plaza_id
ORDER BY success_pct DESC;

-- 3. Rejected events and reasons
SELECT rejection_reason, COUNT(*) AS rejected_records
FROM fastag_lakehouse.quarantine_transactions
GROUP BY rejection_reason
ORDER BY rejected_records DESC;

-- 4. Data quality trends
SELECT evaluated_date, rule_name,
       SUM(passed_count) AS passed,
       SUM(failed_count) AS failed,
       ROUND(100.0 * SUM(passed_count) /
             NULLIF(SUM(passed_count) + SUM(failed_count), 0), 2) AS pass_rate_pct
FROM fastag_lakehouse.data_quality_results
GROUP BY evaluated_date, rule_name
ORDER BY evaluated_date DESC, rule_name;

-- 5. Pipeline batch audit
SELECT run_id, batch_id, started_at, finished_at,
       input_count, valid_count, quarantine_count,
       deduplicated_count, min_kafka_offset, max_kafka_offset, status
FROM fastag_lakehouse.pipeline_runs
ORDER BY started_at DESC;

-- 6. Silver-level duplicate check (should return no rows)
SELECT transaction_id, COUNT(*) AS copies
FROM fastag_lakehouse.silver_transactions
GROUP BY transaction_id
HAVING COUNT(*) > 1;
