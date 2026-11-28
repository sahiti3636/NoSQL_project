# Video presentation: run sheet and live demo script

15 minutes, all four members on webcam the whole time. Slides: [NASA_ETL_Final_Presentation.pptx](NASA_ETL_Final_Presentation.pptx); each slide's speaker notes hold the exact words to say. The live demo is slide 17 (3 minutes). The pipeline diagrams on slides 10–13 are drawn in LaTeX: sources in [diagrams/](diagrams/).

## Run of show

| Time | Slide | Speaker |
| --- | --- | --- |
| 0:00 – 0:15 | 1 Title | Sahiti |
| 0:15 – 0:50 | 2 Team and work division | each member |
| 0:50 – 1:20 | 3 The problem | Sahiti |
| 1:20 – 1:55 | 4 The three queries | Sahiti |
| 1:55 – 3:05 | 5 Architecture | Tushaar |
| 3:05 – 3:40 | 6 Shared parsing rules | Aman |
| 3:40 – 4:10 | 7 Anatomy of a log line | Aman |
| 4:10 – 4:45 | 8 ETL workflow | Sahiti |
| 4:45 – 5:15 | 9 Batching strategy | Sahiti |
| 5:15 – 6:00 | 10 MongoDB pipeline (diagram) | Sahiti + Tushaar |
| 6:00 – 6:45 | 11 Hive pipeline (diagram) | Aman + Prajwal |
| 6:45 – 7:30 | 12 MapReduce pipeline (diagram) | Sahiti + Tushaar |
| 7:30 – 8:15 | 13 Pig pipeline (diagram) | Aman + Prajwal |
| 8:15 – 8:45 | 14 Relational schema | Prajwal |
| 8:45 – 9:05 | 15 Reporting module | Prajwal |
| 9:05 – 9:40 | 16 Equivalence | Tushaar |
| **9:40 – 12:40** | **17 Live demo** | **Sahiti → Tushaar → Aman → Prajwal** |
| 12:40 – 13:10 | 18 Runtime results | Sahiti |
| 13:10 – 13:40 | 19 Fixed cost per batch | Prajwal |
| 13:40 – 14:15 | 20 Comparing the pipelines | Aman |
| 14:15 – 14:40 | 21 Improvements and lessons | Prajwal |
| 14:40 – 15:00 | 22 Thank you | one line each |

On the pipeline slides (10–13), walk the diagram left to right: input → ingest → parse → what is kept → Q1, Q2, Q3 → outputs and finalize. The first speaker covers the top row and Q1; the second covers Q2, Q3 and the bottom bar.

## Before recording (Sahiti's laptop, which runs the demo)

1. Plug in the charger and turn **Low Power Mode off** (it made every engine 1.5–10× slower). Close other heavy apps.
2. Start the services and wait until all four are healthy:
   ```bash
   docker compose -f docker-compose.yml -f compose.lock.yml up -d --build --wait --wait-timeout 600
   ```
3. Warm-up check (about 2 minutes, before recording, so the live run is not the first run of the day):
   ```bash
   .venv/bin/python scripts/check_phase2.py
   ```
   It must print `PHASE 2 SETUP OK`.
4. Open one terminal in the project folder; enlarge the font and clear it.
5. Start the call (Zoom or Google Meet) with all four webcams on and display names set to real names. Record "speaker view + shared screen", so faces stay visible during the demo.
6. Share the screen: slides first, then switch to the terminal at slide 17.

## Live demo (slide 17, 3 minutes), commands and words

Run every command from the project folder; copy them from here to avoid typos.

### Step 01: Select a pipeline (Sahiti, about 25 s)

```bash
.venv/bin/python -m etl pipelines
```
> "This is the interface: the four pipelines a user can choose. The user picks one, with a batch size or no batching."

```bash
.venv/bin/python -m etl run --pipeline mapreduce --batch-size 500000
```
> "We run MapReduce on the full input, 500,000 lines per batch."

### Step 02: Watch it run (Tushaar, about 65 s, while the batches print)

> "The run has started and the clock is running. Each line is one batch of 500,000 lines, parsed and queried inside MapReduce, and its counts are checked before it is stored. Batch 4 has the one malformed line, the truncated end of July. Batch 7 is shorter, 461,613 lines. Then finalize computes the whole-run results, and the clock stops at the final commit. We are showing MapReduce live because it finishes in about a minute, but the other three engines work exactly the same way: only the pipeline name changes, to mongodb, hive or pig, and they go through the same batches, the same checks and the same PostgreSQL tables."

When it finishes, point at the summary: 3,461,613 records with 1 malformed, 7 batches, average 494,516.14, runtime about 65 s.

### Step 03: Stored in PostgreSQL (Aman, about 40 s)

```bash
docker compose exec -T postgres psql -U etl -d nasa_etl < presentation/demo_queries.sql
```
> "Here it is in PostgreSQL: the run with its batch size, seven batches, average and runtime; its batches from ID 1; and the stored Q2 rows, each with pipeline, run ID, batch ID and time."

### Step 04: Report and compare (Prajwal, about 50 s)

```bash
.venv/bin/python -m etl report --pipeline mapreduce
```
> "The report shows the pipeline, runtime, batch size, number of batches, average batch size, each query's time, every batch, and the Q1 to Q3 results."

```bash
.venv/bin/python -m etl report --compare
```
> "And here are all four engines, from our earlier runs of MongoDB, Hive, MapReduce and Pig: at every batch size, each query has exactly one answer."

Switch back to the slides (slide 18).

## If something goes wrong during the demo

- **The run fails or hangs:** say "this is the failure handling we described: the run is rolled back and marked failed", then show the saved benchmark run instead:
  ```bash
  .venv/bin/python -m etl report --run-id 0e1e6acd-ead3-4466-9003-573a44a13a08
  ```
  (`0e1e6acd…` is the MapReduce run at 500k, 65.6 s.)
- **Ahead of time:** also show the HTML report, every row as a web page:
  ```bash
  .venv/bin/python -m etl report --pipeline mapreduce --html runs/reports/mapreduce.html && open runs/reports/mapreduce.html
  ```

## What the brief requires, and where the video shows it

| Requirement | Where |
| --- | --- |
| Interface for pipeline selection | Demo step 01 (`etl pipelines`, then `etl run --pipeline …`) |
| Execution of at least one run | Demo steps 01–02 (live MapReduce run on the full data) |
| Generation of results | Demo step 02 (batches and run summary) and step 04 (Q1–Q3) |
| Storage in PostgreSQL | Demo step 03 (`psql` on the run, batch and result tables) |
| Reporting output with runtime and batch statistics | Demo step 04 (`etl report`, `--compare`) |
| Architecture, design choices, pipeline-specific decisions, schema, batching, comparison | Slides 4–16 and 18–21 |
| All members visible, named, with webcams | Whole call on webcam; slide 2; every member speaks on several slides and one demo step |

## Regenerating the pipeline diagrams

```bash
.venv/bin/python presentation/diagrams/make_diagrams.py
```
Needs `tectonic` (a LaTeX engine). Writes `mongodb`, `hive`, `mapreduce` and `pig` as `.tex`, `.pdf` and `.png` into `presentation/diagrams/`.
