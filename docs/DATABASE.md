# Relational schema and load scripts (PostgreSQL)

Every engine's results end up in one PostgreSQL database, `nasa_etl`, schema `etl`. This page explains the schema and how results are loaded into it.

| File | What it is |
| --- | --- |
| [`sql/schema.sql`](../sql/schema.sql) | The full schema: 8 tables, their keys and checks, and 8 report views. Docker runs it automatically when the database is first created. |
| [`etl/loader.py`](../etl/loader.py) | The load script: copies each batch's output files into the tables, one transaction per batch. |
| [`sql/inspect_run.sql`](../sql/inspect_run.sql) | Shows everything stored for one run. |
| [`sql/compare_runs.sql`](../sql/compare_runs.sql) | Compares two runs row by row, inside PostgreSQL (used by `python -m etl.compare`). |
| [`presentation/demo_queries.sql`](../presentation/demo_queries.sql) | The short version of `inspect_run.sql` used in the video demo. |
| [`schema_er.png`](schema_er.png) | ER diagram (source: [`schema_er.tex`](schema_er.tex)). |
| [Sample output](sample_outputs/postgres_mapreduce_batch500k.txt) | `inspect_run.sql` on the MapReduce run at 500,000 lines per batch; also [Pig, no batching](sample_outputs/postgres_pig_nobatch.txt). |

## ER diagram

![ER diagram of the etl schema](schema_er.png)

## Tables

| Table | One row per | Key | Notes |
| --- | --- | --- | --- |
| `etl_run` | run of the tool | `run_id` (uuid) | Pipeline, batch size, status (`running` → `succeeded` or `failed`), start and finish time, runtime, record counts, number of batches, average batch size (computed by PostgreSQL), hash of the input files. |
| `etl_batch` | batch of a run | (`run_id`, `batch_id`) | Batch IDs start at 1. Line range in the input, the 1–2 file pieces it came from, record counts and time. |
| `query_def` | query | `query_id` | The three queries: `q1` Daily Traffic Summary, `q2` Top Requested Resources, `q3` Hourly Error Analysis. |
| `query_execution` | query run on one batch, or on the whole run | unique (`run_id`, `query_id`, `batch_id`) | Execution time, row count, and a SHA-256 fingerprint of the sorted result rows (used to check that engines agree). |
| `q1_daily_traffic` | (date, status code) | unique (`run_id`, `batch_id`, `log_date`, `status_code`) | Request count and total bytes. |
| `q2_top_resources` | top-20 path | unique (`run_id`, `batch_id`, `resource_path`) | Request count, total bytes, distinct hosts. |
| `q3_hourly_errors` | (date, hour) | unique (`run_id`, `batch_id`, `log_date`, `log_hour`) | Error requests (status 400–599), total requests, error rate, distinct error hosts. |
| `malformed_record` | line that failed parsing | (`run_id`, `batch_id`) | The raw line, unchanged. |

**Batch results and whole-run results share one table.** In the three result tables, `batch_id` 1..n is that batch's own result, and `batch_id IS NULL` is the exact result over the whole run, computed by the engine's `finalize` step. Every result row also stores `pipeline`, `run_id`, `batch_id` and `executed_at`, as the project statement requires.

## Constraints that guard the data

- **Foreign keys** tie every batch to its run, and every result row and malformed line to its run and batch. `ON DELETE CASCADE` means deleting a run removes all of its data.
- **`(run_id, pipeline)` is a composite foreign key** from each result table to `etl_run`, so a result row can never claim a different pipeline than its run.
- **Count checks:** valid + malformed = total, for every run and every batch; `last_line_no − first_line_no + 1 = record_count`.
- **Value checks:** status codes 100–999, hours 0–23, error rate between 0 and 1 and equal to errors ÷ total, distinct hosts never more than requests.
- **A run can only be marked `succeeded`** once its finish time, runtime, totals and number of batches are all filled in.
- **`UNIQUE NULLS NOT DISTINCT`** stops the same whole-run result (where `batch_id` is NULL) from being loaded twice.

## Views (what the report reads)

| View | Shows |
| --- | --- |
| `v_run_report` | Run metadata and each query's whole-run execution time. |
| `v_batch_report` | Every batch: ID, size, valid and malformed records, time. |
| `v_q1_final`, `v_q2_final`, `v_q3_final` | Whole-run results in the project statement's column order; `v_q2_final` adds the rank 1–20. |
| `v_run_integrity` | Checks that the batch totals add up to the run totals. |
| `v_equivalence` | For the same input and batch size: how many different answers the engines gave per query (should be 1). |
| `v_pipeline_comparison` | Average and best runtime per pipeline and batch size. |

All views except `v_run_integrity` show successful runs only, and the report views hide the test-only `reference` engine.

## How results are loaded (`etl/loader.py`)

Every engine writes the same tab-separated files for each batch: `q1.tsv`, `q2.tsv`, `q3.tsv` and `malformed.tsv`, with columns fixed by [`contracts/outputs.json`](../contracts/outputs.json). The loader never parses log lines; it only copies these files into PostgreSQL.

1. **Start of the run:** insert the `etl_run` row with status `running`. A run that never finishes stays visible as `running` or `failed`, never as a result.
2. **Setup:** create four temporary staging tables shaped exactly like the output files (`ON COMMIT DELETE ROWS`).
3. **After each batch, in one transaction:**
   ```sql
   INSERT INTO etl.etl_batch (run_id, batch_id, record_count, valid_records, malformed_records,
                              first_line_no, last_line_no, source_pieces, started_at, finished_at, duration_ms)
   VALUES (...);
   -- for q1, q2, q3:
   COPY stage_q1 FROM STDIN;                        -- the engine's q1.tsv, sent unchanged
   INSERT INTO etl.q1_daily_traffic (run_id, pipeline, batch_id, executed_at, log_date, status_code, request_count, total_bytes)
   SELECT $run_id, $pipeline, $batch_id, $executed_at, log_date, status_code, request_count, total_bytes FROM stage_q1;
   INSERT INTO etl.query_execution (run_id, query_id, batch_id, executed_at, duration_ms, row_count, fingerprint)
   VALUES (...);
   -- malformed lines:
   COPY stage_malformed FROM STDIN;
   INSERT INTO etl.malformed_record (run_id, batch_id, raw_line) SELECT $run_id, $batch_id, raw_line FROM stage_malformed;
   COMMIT;
   ```
   If any check fails, the whole batch rolls back and the run is marked `failed`. Half a batch is never stored.
4. **After `finalize`:** the same steps for the whole-run result files, with `batch_id = NULL`, in one transaction.
5. **End of the run:** one short transaction sets the status to `succeeded` and fills in the runtime, totals and number of batches. The clock stops when this commit returns, so the runtime includes loading.

`COPY` is PostgreSQL's bulk-load command: it is much faster than inserting row by row, and the text is passed through unchanged, so request paths with unusual characters are stored exactly. Before loading, the runner checks that each batch's valid and malformed counts add up to the number of lines in the batch.

## Commands

Create (or reset) the schema. Docker already does this the first time the database starts. Running it again **deletes every stored run**:
```bash
docker compose exec -T postgres psql -U etl -d nasa_etl -v ON_ERROR_STOP=1 < sql/schema.sql
```
List the tables and views:
```bash
docker compose exec -T postgres psql -U etl -d nasa_etl -c '\dt etl.*' -c '\dv etl.*'
```
List the runs, to get a run ID:
```bash
.venv/bin/python -m etl report --list
```
Show everything stored for one run (leave out `-v run_id=…` for the most recent successful run):
```bash
docker compose exec -T postgres psql -U etl -d nasa_etl -v run_id=RUN_ID < sql/inspect_run.sql
```
Open a PostgreSQL shell:
```bash
docker compose exec postgres psql -U etl -d nasa_etl
```
