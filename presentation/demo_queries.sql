-- Live demo, step 3: show that the run we just started is stored in PostgreSQL.
-- Run from the repository root:
--   docker compose exec -T postgres psql -U etl -d nasa_etl < presentation/demo_queries.sql
-- Every query reads the most recent successful run, so no run ID has to be typed.

\pset footer off
\echo
\echo '1. The run (etl.etl_run): pipeline, batch size, batches, average batch size, runtime, records'
SELECT run_id, pipeline, batch_size, num_batches, avg_batch_size,
       round(runtime_ms / 1000.0, 2) AS runtime_s, total_records, malformed_records
FROM etl.etl_run
WHERE status = 'succeeded'
ORDER BY finished_at DESC
LIMIT 1;

\echo '2. Its batches (etl.etl_batch): IDs from 1, records, valid, malformed, time'
SELECT batch_id, record_count, valid_records, malformed_records,
       round(duration_ms / 1000.0, 2) AS batch_s
FROM etl.etl_batch
WHERE run_id = (SELECT run_id FROM etl.etl_run WHERE status = 'succeeded'
                ORDER BY finished_at DESC LIMIT 1)
ORDER BY batch_id;

\echo '3. Stored whole-run Q2 result (top 5 of 20): every row carries pipeline, run ID, batch ID and time'
SELECT pipeline, rank, resource_path, request_count, distinct_host_count, executed_at
FROM etl.v_q2_final
WHERE run_id = (SELECT run_id FROM etl.etl_run WHERE status = 'succeeded'
                ORDER BY finished_at DESC LIMIT 1)
ORDER BY rank
LIMIT 5;

\echo '4. Rows stored for this run, per result table (batch rows + whole-run rows)'
SELECT 'q1_daily_traffic' AS result_table, count(*) AS rows FROM etl.q1_daily_traffic
 WHERE run_id = (SELECT run_id FROM etl.etl_run WHERE status = 'succeeded' ORDER BY finished_at DESC LIMIT 1)
UNION ALL
SELECT 'q2_top_resources', count(*) FROM etl.q2_top_resources
 WHERE run_id = (SELECT run_id FROM etl.etl_run WHERE status = 'succeeded' ORDER BY finished_at DESC LIMIT 1)
UNION ALL
SELECT 'q3_hourly_errors', count(*) FROM etl.q3_hourly_errors
 WHERE run_id = (SELECT run_id FROM etl.etl_run WHERE status = 'succeeded' ORDER BY finished_at DESC LIMIT 1);
