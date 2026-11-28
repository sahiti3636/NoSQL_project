# Screenshots

Real output of the tool, captured on 28 Nov 2026 from one MapReduce run at 500,000 lines per batch (run `244e22a6-3001-4ca9-a8fc-f4fa607cd49e`, 67.16 s). The terminal output is shown in a terminal-style frame; the command at the top of each image is the one that produced it. Run every command from the project folder.

| # | Screenshot | Shows | Command |
| --- | --- | --- | --- |
| 1 | [01_pipeline_selection.png](01_pipeline_selection.png) | Interface: the pipelines the user can choose from | `.venv/bin/python -m etl pipelines` |
| 2 | [02_run_execution.png](02_run_execution.png) | A full run: every batch, then the run summary | `.venv/bin/python -m etl run --pipeline mapreduce --batch-size 500000` |
| 3 | [03_postgres_tables.png](03_postgres_tables.png) | The tables and views in PostgreSQL | `docker compose exec -T postgres psql -U etl -d nasa_etl -c '\dt etl.*' -c '\dv etl.*'` |
| 4 | [04_postgres_stored_run.png](04_postgres_stored_run.png) | The run, its batches and its results stored in PostgreSQL | `docker compose exec -T postgres psql -U etl -d nasa_etl < presentation/demo_queries.sql` |
| 5 | [05_report_terminal.png](05_report_terminal.png) | The report: runtime, batch statistics, query times, Q1–Q3 | `.venv/bin/python -m etl report --run-id 244e22a6-3001-4ca9-a8fc-f4fa607cd49e` |
| 6 | [06_report_html.png](06_report_html.png) | The same report as a web page (top of the page) | `.venv/bin/python -m etl report --pipeline mapreduce --html runs/reports/mapreduce.html && open runs/reports/mapreduce.html` |
| 7 | [07_compare_all_engines.png](07_compare_all_engines.png) | Runtime of all four engines at every batch size, and whether their answers agree | `.venv/bin/python -m etl report --compare` |
| 8 | [08_equivalence_check.png](08_equivalence_check.png) | Row-by-row check: this MapReduce run against the Pig run at 500k, every batch and the final result | `.venv/bin/python -m etl.compare --left-run 244e22a6-3001-4ca9-a8fc-f4fa607cd49e --right-run 18ab2f24-0256-43a0-8604-7bf313b03151` |

Also: the ER diagram of the database, [../schema_er.png](../schema_er.png), and the text and HTML reports for every engine in [../sample_outputs/](../sample_outputs/).
