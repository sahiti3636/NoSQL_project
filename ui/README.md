# Demo UI

A web front end for the ETL tool, for the video demo. It runs the **same command** as the terminal (`.venv/bin/python -m etl run …`) and reads the **same PostgreSQL tables and views** as `python -m etl report`. It never parses a log line or computes a query itself.

Built with Next.js 15, TypeScript, Tailwind and shadcn. The look comes from the "glassy dashboard" template, in [components/ui/glassy-dashboard.tsx](components/ui/glassy-dashboard.tsx). The ETL views are in [components/etl/etl-dashboard.tsx](components/etl/etl-dashboard.tsx).

## Start it

You need the Docker services and the Python venv from [SETUP.md](../SETUP.md), plus Node.js 20 or later.

```bash
cd ui
npm install
npm run dev
```

Then open http://localhost:3000.

## Views

| View | What it shows |
| --- | --- |
| How it works | The steps of one run (extract, transform, query, load), the four engines, the service status |
| Run pipeline | Pick an engine, an input and a batch size, start the run, and watch its output and batch progress live |
| Runs & results | Every run in PostgreSQL. A run's report: runtime, batches, average batch size, time per batch, query times, Q1–Q3 and malformed rows (CSV export) |
| PostgreSQL | Each `etl` table with its row count and columns, the views, and the latest run as stored |
| Compare pipelines | `etl.v_equivalence` (one answer per query at each batch size) and `etl.v_pipeline_comparison` |
| Runtime experiments | Runtime by batch size for each engine, from the full-data runs |

## Inputs and databases

| Input | Records | Results go to |
| --- | ---: | --- |
| Full NASA logs | 3,461,613 | `nasa_etl`, the project database (same as the CLI) |
| Sample (`data/samples/input/edge_sample.log`) | 2,038 | `nasa_etl_scratch` |
| Edge cases (`data/samples/input/bytes_cases.log`, from `tests/bytes_cases.py`) | 16 | `nasa_etl_scratch` |

Sample runs go to a separate scratch database, created with `sql/schema.sql` on the first sample run. This keeps them from becoming the "latest run" in `etl report --pipeline …` and from changing the `--compare` numbers. The two sample files are built by the project's own scripts the first time they are needed.

Only one run can go at a time, because all four engines share the Docker containers.

## Settings

| Variable | Default |
| --- | --- |
| `ETL_PROJECT_ROOT` | the folder above `ui/` |
| `ETL_PYTHON` | `<project>/.venv/bin/python` |
| `PG_HOST`, `PG_PORT` | `localhost`, `5433` |
