"""Full-data regression for the bytes change: run one engine on both complete NASA files at
1,000,000 lines per batch (no PostgreSQL loading) and compare every batch result, the whole-run
result and the malformed lines with the saved run of that engine in PostgreSQL (read only), with
reference/reference_results.json and with docs/validation/mongodb-final/.

    .venv/bin/python scripts/bytes_full_regression.py mongodb      # or hive, pig, mapreduce, reference

Needs that engine's Docker service and PostgreSQL holding the saved runs of final-runs.json."""
import json, shutil, sys, time, uuid
from pathlib import Path
P = Path(__file__).resolve().parent.parent; sys.path.insert(0, str(P))
import psycopg
from etl import config, outputs
from etl.batcher import Batcher
from etl.engine import BatchSpec, RunContext, load_engine

name = sys.argv[1]; SIZE = 1_000_000
saved = [r for r in json.load(open(P / "docs/validation/final-runs.json"))
         if r["pipeline"] == name and r["size"] == str(SIZE)]
saved_id = saved[0]["run_id"] if saved else None
if name == "reference":   # no saved 1M reference run in final-runs.json: use the latest one in the DB
    with psycopg.connect(config.PG_DSN) as c:
        saved_id = str(c.execute("select run_id from etl.etl_run where pipeline='reference' and status='succeeded' "
                                 "and batch_size=%s order by finished_at desc limit 1", (SIZE,)).fetchone()[0])
run_id = str(uuid.uuid4()); run_dir = P / "runs" / f"regress_{name}"
shutil.rmtree(run_dir, ignore_errors=True); run_dir.mkdir(parents=True)
eng = load_engine(name); ctx = RunContext(run_id, name, SIZE, run_dir)
t0 = time.monotonic(); ok = True; counts = [0, 0, 0]
COLS = {"q1": "log_date, status_code, request_count, total_bytes",
        "q2": "resource_path, request_count, total_bytes, distinct_host_count",
        "q3": "log_date, log_hour, error_request_count, total_request_count, error_rate, distinct_error_hosts"}
TABLE = {"q1": "q1_daily_traffic", "q2": "q2_top_resources", "q3": "q3_hourly_errors"}

def norm(q, rows):
    out = []
    for r in rows:
        r = [str(v) for v in r]
        if q == "q3": r[4] = f"{float(r[4]):.12f}"
        out.append(tuple(str(int(v)) if v.isdigit() else v for v in r))
    return sorted(out)

def db_rows(c, q, batch_id):
    cond = "batch_id is null" if batch_id is None else f"batch_id = {batch_id}"
    return c.execute(f"select {COLS[q]} from etl.{TABLE[q]} where run_id=%s and {cond}", (saved_id,)).fetchall()

try:
    eng.prepare(ctx)
    b = Batcher(config.DEFAULT_INPUT_FILES, SIZE, run_dir)
    with psycopg.connect(config.PG_DSN) as c:
        for batch in b.batches():
            spec = BatchSpec(run_id, name, batch.batch_id, SIZE, batch.first_line_no, batch.last_line_no,
                             batch.record_count, batch.input_dir, batch.output_dir, pieces=[p.as_json() for p in batch.pieces])
            res = eng.process_batch(spec); ctx.batch_ids.append(batch.batch_id)
            counts[0] += res.records_read; counts[1] += res.valid_records; counts[2] += res.malformed_records
            line = f"batch {batch.batch_id}: {res.records_read:,} read, {res.valid_records:,} valid, {res.malformed_records} malformed;"
            for q in ("q1", "q2", "q3"):
                same = norm(q, outputs.read_rows(batch.output_dir / f"{q}.tsv")) == norm(q, db_rows(c, q, batch.batch_id))
                ok &= same; line += f" {q} {'same' if same else 'DIFFERENT'}"
            mal = sorted(r[0] for r in outputs.read_rows(batch.output_dir / "malformed.tsv"))
            dbm = sorted(r[0] for r in c.execute("select raw_line from etl.malformed_record where run_id=%s and batch_id=%s",
                                                (saved_id, batch.batch_id)).fetchall())
            ok &= mal == dbm; line += f" malformed {'same' if mal == dbm else 'DIFFERENT'} {mal}"
            print(line, flush=True)
            shutil.rmtree(batch.input_dir, ignore_errors=True)
        ctx.final_output_dir.mkdir(parents=True, exist_ok=True)
        fin = eng.finalize(ctx)
        line = f"final: {fin.records_read:,} read, {fin.valid_records:,} valid, {fin.malformed_records} malformed;"
        for q in ("q1", "q2", "q3"):
            got = norm(q, outputs.read_rows(ctx.final_output_dir / f"{q}.tsv"))
            same = got == norm(q, db_rows(c, q, None)); ok &= same
            line += f" {q} {len(got)} rows {'same' if same else 'DIFFERENT'}"
        print(line)
        # also against the plain-text baselines kept in the repo
        ref = json.load(open(P / "reference/reference_results.json"))
        for q in ("q1", "q2", "q3"):
            got = norm(q, outputs.read_rows(ctx.final_output_dir / f"{q}.tsv"))
            same_ref = got == norm(q, ref[q]); ok &= same_ref
            same_mf = got == norm(q, outputs.read_rows(P / f"docs/validation/mongodb-final/{q}.tsv")); ok &= same_mf
            print(f"  final {q} vs reference_results.json: {'same' if same_ref else 'DIFFERENT'}; vs docs/validation/mongodb-final: {'same' if same_mf else 'DIFFERENT'}")
    tot = (counts[0], counts[1], counts[2]); fint = (fin.records_read, fin.valid_records, fin.malformed_records)
    exp = (3_461_613, 3_461_612, 1); ok &= tot == exp and fint == exp
    print(f"totals batches {tot} final {fint} expected {exp}")
finally:
    try: eng.cleanup(ctx)
    except Exception: pass
print(f"{name} vs saved run {saved_id}: {'IDENTICAL' if ok else 'DIFFERENT'}  ({time.monotonic() - t0:.0f} s)")
shutil.rmtree(run_dir, ignore_errors=True)
sys.exit(0 if ok else 1)
