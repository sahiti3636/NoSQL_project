"""Runs the bytes-field cases (tests/bytes_cases.py) through the real engines: one batch, then
finalize(), and checks counts, Q1, Q2, Q3 and malformed rows against the hand-written answers.

    .venv/bin/python tests/integration/bytes_backends.py                  # all four
    .venv/bin/python tests/integration/bytes_backends.py pig mapreduce    # some

Needs the Docker services of each engine (docker compose up -d --wait). An engine whose service
cannot be reached is reported as SKIPPED (not run), never as passed. Does not touch PostgreSQL.
Ends with BYTES BACKEND CHECK PASSED when every engine that ran passed.
"""
import shutil
import sys
import traceback
import uuid
from pathlib import Path

P = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(P), str(P / "tests")]

import bytes_cases as C                                    # noqa: E402
from etl import outputs                                     # noqa: E402
from etl.engine import BatchSpec, RunContext, load_engine   # noqa: E402

ENGINES = sys.argv[1:] or ["mongodb", "hive", "pig", "mapreduce"]


def service_up(name: str) -> bool:
    import subprocess
    service = {"mongodb": "mongodb", "hive": "hive", "pig": "hadoop", "mapreduce": "hadoop"}[name]
    r = subprocess.run(["docker", "compose", "ps", "--status", "running", "--services"],
                       cwd=P, capture_output=True, text=True)
    return r.returncode == 0 and service in r.stdout.split()


def rows(folder: Path, name: str):
    return [[str(int(v)) if v.isdigit() else v for v in r] for r in outputs.read_rows(folder / name)]


def check(name: str) -> bool:
    run_id = str(uuid.uuid4())
    run_dir = P / "runs" / f"bytes_check_{name}"
    shutil.rmtree(run_dir, ignore_errors=True)
    (run_dir / "batch/input").mkdir(parents=True)
    (run_dir / "batch/output").mkdir(parents=True)
    (run_dir / "batch/input/piece_1").write_bytes(("\n".join(C.LINES) + "\n").encode())
    n = len(C.LINES)
    eng = load_engine(name)
    ctx = RunContext(run_id, name, n, run_dir)
    ok = True
    try:
        eng.prepare(ctx)
        spec = BatchSpec(run_id, name, 1, n, 1, n, n, run_dir / "batch/input", run_dir / "batch/output",
                         pieces=[{"file": "piece_1", "first_line_no": 1, "last_line_no": n}])
        res = eng.process_batch(spec)
        ctx.batch_ids.append(1)
        ctx.final_output_dir.mkdir(parents=True, exist_ok=True)   # the runner does this too
        fin = eng.finalize(ctx)
        got_counts = (res.records_read, res.valid_records, res.malformed_records)
        fin_counts = (fin.records_read, fin.valid_records, fin.malformed_records)
        for label, got in (("batch counts", got_counts), ("final counts", fin_counts)):
            same = got == C.EXPECTED_COUNTS
            ok &= same
            print(f"  {label:14s} {got}  expected {C.EXPECTED_COUNTS}  {'OK' if same else 'MISMATCH'}")
        for where, folder in (("batch", run_dir / "batch/output"), ("final", ctx.final_output_dir)):
            for q, exp in (("q1", C.EXPECTED_Q1), ("q2", C.EXPECTED_Q2), ("q3", C.EXPECTED_Q3),
                           ("malformed", C.EXPECTED_MALFORMED)):
                if q == "malformed" and where == "final":
                    continue                     # malformed lines are written per batch only
                got = rows(folder, f"{q}.tsv")
                if q == "q3":
                    got = [r[:4] + r[5:] for r in got]       # error_rate checked by the schema
                same = sorted(got) == exp
                ok &= same
                print(f"  {where} {q:9s} {len(got):2d} rows  {'OK' if same else 'MISMATCH'}")
                if not same:
                    print("    expected:", exp)
                    print("    got:     ", sorted(got))
    except Exception:
        traceback.print_exc()
        ok = False
    finally:
        try:
            eng.cleanup(ctx)
        except Exception:
            pass
    return ok


results = {}
for name in ENGINES:
    print(f"== {name}")
    if not service_up(name):
        print("  SKIPPED: its Docker service is not running")
        results[name] = "SKIPPED"
        continue
    results[name] = "PASSED" if check(name) else "FAILED"
    print(f"  {name}: {results[name]}")

print("summary:", ", ".join(f"{k} {v}" for k, v in results.items()))
ran = [v for v in results.values() if v != "SKIPPED"]
print("BYTES BACKEND CHECK", "PASSED" if ran and all(v == "PASSED" for v in ran) else "FAILED",
      "" if len(ran) == len(results) else f"({len(results) - len(ran)} skipped)")
sys.exit(0 if ran and all(v == "PASSED" for v in ran) else 1)
