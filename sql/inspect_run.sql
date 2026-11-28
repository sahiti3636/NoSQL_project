-- Show everything stored in PostgreSQL for one run.
-- Run from the repository root (the database runs in Docker):
--   docker compose exec -T postgres psql -U etl -d nasa_etl -v run_id=RUN_ID < sql/inspect_run.sql
-- RUN_ID comes from: .venv/bin/python -m etl report --list
-- Leave out -v run_id=... to inspect the most recent successful run.

\set QUIET on
\pset footer off
\set ON_ERROR_STOP on
SET search_path TO etl;

\if :{?run_id}
\else
SELECT run_id AS run_id FROM etl_run WHERE status = 'succeeded'
 ORDER BY finished_at DESC LIMIT 1 \gset
\endif

\echo
\echo '== 1. etl_run: one row per run (metadata and totals) =='
SELECT run_id, pipeline, status, batch_size, num_batches, avg_batch_size,
       total_records, valid_records, malformed_records,
       round(runtime_ms / 1000.0, 2) AS runtime_s, started_at, finished_at, input_sha256
FROM etl_run WHERE run_id = :'run_id';

\echo '== 2. etl_batch: one row per batch (IDs start at 1; line range in the input) =='
SELECT batch_id, record_count, valid_records, malformed_records,
       first_line_no, last_line_no, round(duration_ms / 1000.0, 2) AS batch_s, source_pieces
FROM etl_batch WHERE run_id = :'run_id' ORDER BY batch_id;

\echo '== 3. query_execution: one row per query per batch, plus the final whole-run result (batch_id empty) =='
SELECT query_id, coalesce(batch_id::text, 'final') AS scope, row_count,
       round(duration_ms / 1000.0, 2) AS query_s, left(fingerprint, 16) AS fingerprint_prefix, executed_at
FROM query_execution WHERE run_id = :'run_id'
ORDER BY query_id, batch_id NULLS LAST;

\echo '== 4. Rows stored per result table (per-batch results + final results) =='
SELECT 'q1_daily_traffic' AS result_table, coalesce(batch_id::text, 'final') AS scope, count(*) AS rows
  FROM q1_daily_traffic WHERE run_id = :'run_id' GROUP BY batch_id
UNION ALL
SELECT 'q2_top_resources', coalesce(batch_id::text, 'final'), count(*)
  FROM q2_top_resources WHERE run_id = :'run_id' GROUP BY batch_id
UNION ALL
SELECT 'q3_hourly_errors', coalesce(batch_id::text, 'final'), count(*)
  FROM q3_hourly_errors WHERE run_id = :'run_id' GROUP BY batch_id
ORDER BY 1, 2;

\echo '== 5. q1_daily_traffic, final result (first 10 of the rows) =='
SELECT pipeline, batch_id, executed_at, log_date, status_code, request_count, total_bytes
FROM q1_daily_traffic WHERE run_id = :'run_id' AND batch_id IS NULL
ORDER BY log_date, status_code LIMIT 10;

\echo '== 6. q2_top_resources, final result (all 20, ranked by the view v_q2_final) =='
SELECT rank, resource_path, request_count, total_bytes, distinct_host_count
FROM v_q2_final WHERE run_id = :'run_id' ORDER BY rank;

\echo '== 7. q3_hourly_errors, final result (first 10 rows) =='
SELECT pipeline, batch_id, executed_at, log_date, log_hour, error_request_count,
       total_request_count, round(error_rate::numeric, 6) AS error_rate, distinct_error_hosts
FROM q3_hourly_errors WHERE run_id = :'run_id' AND batch_id IS NULL
ORDER BY log_date, log_hour LIMIT 10;

\echo '== 8. q1_daily_traffic for batch 1 only (a per-batch result, first 5 rows) =='
SELECT pipeline, batch_id, executed_at, log_date, status_code, request_count, total_bytes
FROM q1_daily_traffic WHERE run_id = :'run_id' AND batch_id = 1
ORDER BY log_date, status_code LIMIT 5;

\echo '== 9. malformed_record: lines that failed parsing, stored raw with their batch =='
SELECT batch_id, length(raw_line) AS chars, raw_line
FROM malformed_record WHERE run_id = :'run_id' ORDER BY batch_id;

\echo '== 10. v_run_integrity: batch totals add up to the run totals =='
SELECT pipeline, total_records, batch_records, num_batches, batch_rows, batch_malformed, consistent
FROM v_run_integrity WHERE run_id = :'run_id';
