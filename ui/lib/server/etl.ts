// Server-only helpers: run the Python ETL controller, read PostgreSQL, check the Docker services.
// The UI never parses a log line or computes a query: it starts `python -m etl run` exactly as the
// terminal does and reads what the controller stored in PostgreSQL.
import "server-only";

import { spawn, execFile } from "node:child_process";
import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { promisify } from "node:util";
import { Pool } from "pg";

export const PROJECT_ROOT = process.env.ETL_PROJECT_ROOT ?? path.resolve(process.cwd(), "..");
const PYTHON = process.env.ETL_PYTHON ?? path.join(PROJECT_ROOT, ".venv", "bin", "python");
const run = promisify(execFile);

// ---------------------------------------------------------------------------------------------
// Databases. Full-data runs go to the project database (nasa_etl), exactly like the CLI.
// Sample and edge-case runs go to a scratch copy (same schema), so they never become the
// "latest run" of `etl report --pipeline …` or change the `--compare` numbers.
// ---------------------------------------------------------------------------------------------
export type Db = "main" | "scratch";
const DB_NAME: Record<Db, string> = { main: "nasa_etl", scratch: "nasa_etl_scratch" };
const PG = {
  host: process.env.PG_HOST ?? "localhost",
  port: Number(process.env.PG_PORT ?? 5433),
  user: "etl",
  password: "etl",
};

const g = globalThis as unknown as { __etlPools?: Partial<Record<Db, Pool>>; __etlJob?: Job };

export function pool(db: Db): Pool {
  g.__etlPools ??= {};
  return (g.__etlPools[db] ??= new Pool({ ...PG, database: DB_NAME[db], max: 4 }));
}

export function dsn(db: Db) {
  return `host=${PG.host} port=${PG.port} dbname=${DB_NAME[db]} user=${PG.user} password=${PG.password}`;
}

export async function ensureScratchDb() {
  const main = pool("main");
  const exists = await main.query("SELECT 1 FROM pg_database WHERE datname = $1", [DB_NAME.scratch]);
  if (exists.rowCount === 0) await main.query(`CREATE DATABASE ${DB_NAME.scratch}`);
  const scratch = pool("scratch");
  const schema = await scratch.query("SELECT 1 FROM information_schema.schemata WHERE schema_name = 'etl'");
  if (schema.rowCount === 0) {
    await scratch.query(readFileSync(path.join(PROJECT_ROOT, "sql", "schema.sql"), "utf8"));
  }
}

export async function scratchReady() {
  const r = await pool("main").query("SELECT 1 FROM pg_database WHERE datname = $1", [DB_NAME.scratch]);
  return (r.rowCount ?? 0) > 0;
}

// ---------------------------------------------------------------------------------------------
// Inputs
// ---------------------------------------------------------------------------------------------
export type InputId = "full" | "sample" | "edge";
const SAMPLE_DIR = path.join(PROJECT_ROOT, "data", "samples", "input");

export const INPUTS: Record<InputId, { label: string; files: string[]; note: string; db: Db }> = {
  full: {
    label: "Full NASA logs",
    files: ["data/NASA_access_log_Jul95", "data/NASA_access_log_Aug95"],
    note: "July then August 1995, as downloaded",
    db: "main",
  },
  sample: {
    label: "Sample",
    files: ["data/samples/input/edge_sample.log"],
    note: "First 2,000 July lines plus every odd real line",
    db: "scratch",
  },
  edge: {
    label: "Edge cases",
    files: ["data/samples/input/bytes_cases.log"],
    note: "Hand-written bytes and malformed cases",
    db: "scratch",
  },
};

/** Builds the two small inputs from the project's own scripts when they are missing. */
async function ensureInput(id: InputId) {
  if (id === "sample" && !existsSync(path.join(SAMPLE_DIR, "edge_sample.log"))) {
    await run(PYTHON, ["tests/smoke/make_sample.py", PROJECT_ROOT], { cwd: PROJECT_ROOT });
  }
  if (id === "edge" && !existsSync(path.join(SAMPLE_DIR, "bytes_cases.log"))) {
    await run(PYTHON, ["-c",
      "import sys, pathlib; sys.path.insert(0, 'tests'); import bytes_cases as C; "
      + "p = pathlib.Path('data/samples/input/bytes_cases.log'); p.parent.mkdir(parents=True, exist_ok=True); "
      + "p.write_text('\\n'.join(C.LINES) + '\\n')"], { cwd: PROJECT_ROOT });
  }
}

const recordCache: Partial<Record<InputId, number>> = {};

/** Records in an input = lines, counting a last line without a newline (like the batcher). */
function countRecords(files: string[]) {
  let total = 0;
  for (const f of files) {
    const buf = readFileSync(path.join(PROJECT_ROOT, f));
    let n = 0;
    for (let i = buf.indexOf(10); i !== -1; i = buf.indexOf(10, i + 1)) n++;
    if (buf.length > 0 && buf[buf.length - 1] !== 10) n++;
    total += n;
  }
  return total;
}

export async function listInputs() {
  const out = [];
  for (const id of Object.keys(INPUTS) as InputId[]) {
    const def = INPUTS[id];
    let records: number | null = null;
    let error: string | undefined;
    try {
      if (id !== "full") await ensureInput(id);
      records = recordCache[id] ??= countRecords(def.files);
    } catch (e) {
      error = e instanceof Error ? e.message : String(e);
    }
    out.push({ id, label: def.label, note: def.note, files: def.files, db: def.db, records, error });
  }
  return out;
}

// ---------------------------------------------------------------------------------------------
// Docker services
// ---------------------------------------------------------------------------------------------
export async function services() {
  try {
    const { stdout } = await run("docker", ["compose", "ps", "--all", "--format", "json"], { cwd: PROJECT_ROOT, timeout: 8000 });
    const rows = stdout.trim().split("\n").filter(Boolean).map(line => JSON.parse(line));
    return { docker: true, services: rows.map(r => ({ name: r.Service as string, state: r.State as string, health: (r.Health || r.State) as string })) };
  } catch {
    return { docker: false, services: [] as { name: string; state: string; health: string }[] };
  }
}

// ---------------------------------------------------------------------------------------------
// One run at a time: the four engines share the Docker containers.
// ---------------------------------------------------------------------------------------------
export type Job = {
  id: string;
  pipeline: string;
  input: InputId;
  db: Db;
  batchSize: number | null;      // null = no batching
  records: number | null;
  totalBatches: number | null;
  batchesDone: number;
  runId: string | null;
  status: "starting" | "running" | "succeeded" | "failed";
  startedAt: number;
  endedAt: number | null;
  command: string;
  lines: string[];
};

export const PIPELINES = ["mongodb", "hive", "mapreduce", "pig"] as const;

export function currentJob() {
  return g.__etlJob ?? null;
}

export async function startJob(opts: { pipeline: string; input: InputId; batchSize: number | null }): Promise<Job> {
  const active = g.__etlJob;
  if (active && (active.status === "running" || active.status === "starting")) {
    throw new Error(`A ${active.pipeline} run is still in progress`);
  }
  if (!PIPELINES.includes(opts.pipeline as (typeof PIPELINES)[number])) throw new Error("Unknown pipeline");
  const def = INPUTS[opts.input];
  if (!def) throw new Error("Unknown input");
  if (opts.batchSize !== null && (!Number.isInteger(opts.batchSize) || opts.batchSize < 1)) {
    throw new Error("Batch size must be a whole number of at least 1");
  }
  if (opts.input !== "full") {
    await ensureInput(opts.input);
    await ensureScratchDb();
  }
  const records = recordCache[opts.input] ??= countRecords(def.files);

  const args = ["-u", "-m", "etl", "run", "--pipeline", opts.pipeline];
  if (opts.batchSize === null) args.push("--no-batch");
  else args.push("--batch-size", String(opts.batchSize));
  if (opts.input !== "full") args.push("--input", ...def.files);

  const job: Job = {
    id: crypto.randomUUID(),
    pipeline: opts.pipeline,
    input: opts.input,
    db: def.db,
    batchSize: opts.batchSize,
    records,
    totalBatches: opts.batchSize === null ? 1 : Math.ceil(records / opts.batchSize),
    batchesDone: 0,
    runId: null,
    status: "starting",
    startedAt: Date.now(),
    endedAt: null,
    command: `.venv/bin/python -m etl ${args.slice(3).join(" ")}`,
    lines: [],
  };
  g.__etlJob = job;

  const child = spawn(PYTHON, args, {
    cwd: PROJECT_ROOT,
    env: { ...process.env, ETL_PG_DSN: dsn(def.db), PYTHONUNBUFFERED: "1" },
  });
  job.status = "running";

  const take = (chunk: Buffer, buffer: { rest: string }) => {
    const text = buffer.rest + chunk.toString("utf8");
    const parts = text.split(/\r?\n/);
    buffer.rest = parts.pop() ?? "";
    for (const line of parts) push(line);
  };
  const push = (line: string) => {
    job.lines.push(line);
    if (job.lines.length > 4000) job.lines.splice(0, job.lines.length - 4000);
    const start = line.match(/^run ([0-9a-f-]{36}) {2}pipeline=/);
    if (start) job.runId = start[1];
    if (/^\s+batch\s+\d+\s+lines/.test(line)) job.batchesDone++;
  };
  const out = { rest: "" };
  const err = { rest: "" };
  child.stdout.on("data", c => take(c, out));
  child.stderr.on("data", c => take(c, err));
  child.on("close", code => {
    if (out.rest) push(out.rest);
    if (err.rest) push(err.rest);
    job.status = code === 0 ? "succeeded" : "failed";
    job.endedAt = Date.now();
  });
  child.on("error", e => {
    push(`could not start Python: ${e.message}`);
    job.status = "failed";
    job.endedAt = Date.now();
  });
  return job;
}

// ---------------------------------------------------------------------------------------------
// Reading PostgreSQL (same views the CLI report reads)
// ---------------------------------------------------------------------------------------------
const num = (v: unknown) => (v === null || v === undefined ? null : Number(v));

export async function listRuns(db: Db) {
  if (db === "scratch" && !(await scratchReady())) return [];
  const r = await pool(db).query(
    `SELECT run_id, pipeline, status, batch_size, num_batches, avg_batch_size, runtime_ms,
            total_records, valid_records, malformed_records, started_at, finished_at, error_message,
            (environment->>'batching') AS batching
       FROM etl.etl_run WHERE pipeline <> 'reference'
      ORDER BY started_at DESC LIMIT 200`);
  return r.rows.map(row => ({
    ...row,
    batch_size: num(row.batch_size),
    num_batches: num(row.num_batches),
    avg_batch_size: num(row.avg_batch_size),
    runtime_ms: num(row.runtime_ms),
    total_records: num(row.total_records),
    valid_records: num(row.valid_records),
    malformed_records: num(row.malformed_records),
  }));
}

export async function runReport(db: Db, runId: string) {
  const p = pool(db);
  const run = (await p.query("SELECT * FROM etl.etl_run WHERE run_id = $1", [runId])).rows[0];
  if (!run) return null;
  const queries = (await p.query(
    `SELECT e.query_id, d.query_name, d.description, e.duration_ms, e.row_count, e.fingerprint
       FROM etl.query_execution e JOIN etl.query_def d USING (query_id)
      WHERE e.run_id = $1 AND e.batch_id IS NULL ORDER BY e.query_id`, [runId])).rows;
  const batches = (await p.query(
    `SELECT b.batch_id, b.record_count, b.valid_records, b.malformed_records, b.first_line_no,
            b.last_line_no, b.duration_ms, b.source_pieces,
            max(e.duration_ms) FILTER (WHERE e.query_id = 'q1') AS q1_ms,
            max(e.duration_ms) FILTER (WHERE e.query_id = 'q2') AS q2_ms,
            max(e.duration_ms) FILTER (WHERE e.query_id = 'q3') AS q3_ms
       FROM etl.etl_batch b LEFT JOIN etl.query_execution e ON e.run_id = b.run_id AND e.batch_id = b.batch_id
      WHERE b.run_id = $1 GROUP BY b.run_id, b.batch_id ORDER BY b.batch_id`, [runId])).rows;
  const q1 = (await p.query(
    `SELECT to_char(log_date, 'YYYY-MM-DD') AS log_date, status_code, request_count, total_bytes
       FROM etl.q1_daily_traffic WHERE run_id = $1 AND batch_id IS NULL ORDER BY log_date, status_code`, [runId])).rows;
  const q2 = (await p.query(
    `SELECT row_number() OVER (ORDER BY request_count DESC, resource_path COLLATE "C") AS rank,
            resource_path, request_count, total_bytes, distinct_host_count
       FROM etl.q2_top_resources WHERE run_id = $1 AND batch_id IS NULL
      ORDER BY request_count DESC, resource_path COLLATE "C"`, [runId])).rows;
  const q3 = (await p.query(
    `SELECT to_char(log_date, 'YYYY-MM-DD') AS log_date, log_hour, error_request_count,
            total_request_count, error_rate, distinct_error_hosts
       FROM etl.q3_hourly_errors WHERE run_id = $1 AND batch_id IS NULL ORDER BY log_date, log_hour`, [runId])).rows;
  const malformed = (await p.query(
    "SELECT batch_id, raw_line FROM etl.malformed_record WHERE run_id = $1 ORDER BY batch_id LIMIT 500", [runId])).rows;
  const toNum = <T extends Record<string, unknown>>(rows: T[], keys: string[]) =>
    rows.map(r => Object.fromEntries(Object.entries(r).map(([k, v]) => [k, keys.includes(k) ? num(v) : v])));
  return {
    run: {
      ...run,
      batch_size: num(run.batch_size), num_batches: num(run.num_batches), avg_batch_size: num(run.avg_batch_size),
      runtime_ms: num(run.runtime_ms), total_records: num(run.total_records), valid_records: num(run.valid_records),
      malformed_records: num(run.malformed_records),
    },
    queries: toNum(queries, ["duration_ms", "row_count"]),
    batches: toNum(batches, ["record_count", "valid_records", "malformed_records", "first_line_no", "last_line_no", "duration_ms", "q1_ms", "q2_ms", "q3_ms"]),
    q1: toNum(q1, ["status_code", "request_count", "total_bytes"]),
    q2: toNum(q2, ["rank", "request_count", "total_bytes", "distinct_host_count"]),
    q3: toNum(q3, ["log_hour", "error_request_count", "total_request_count", "error_rate", "distinct_error_hosts"]),
    malformed,
  };
}

export async function comparison() {
  const p = pool("main");
  const runtimes = (await p.query(
    `SELECT pipeline, batch_size, runs, avg_runtime_ms, best_runtime_ms, num_batches, avg_batch_size
       FROM etl.v_pipeline_comparison ORDER BY batch_size, pipeline`)).rows;
  const equivalence = (await p.query(
    `SELECT batch_size, query_id, pipelines, pipelines_compared, distinct_answers, all_agree
       FROM etl.v_equivalence ORDER BY batch_size, query_id`)).rows;
  // v_equivalence includes the test-only reference engine; count only the four pipelines here.
  return {
    runtimes: runtimes.map(r => ({
      pipeline: r.pipeline as string, batch_size: Number(r.batch_size), runs: Number(r.runs),
      avg_runtime_ms: Number(r.avg_runtime_ms), best_runtime_ms: Number(r.best_runtime_ms),
      num_batches: Number(r.num_batches), avg_batch_size: Number(r.avg_batch_size),
    })),
    equivalence: equivalence.map(r => ({
      batch_size: Number(r.batch_size), query_id: r.query_id as string,
      pipelines: (r.pipelines as string).split(", ").filter(x => x !== "reference"),
      distinct_answers: Number(r.distinct_answers), all_agree: r.all_agree as boolean,
    })),
  };
}

const TABLE_NOTES: Record<string, string> = {
  etl_run: "One row per run: pipeline, batch size, status, runtime, counts, input hash",
  etl_batch: "One row per batch: line range, counts, duration",
  query_def: "The three queries: Q1, Q2, Q3",
  query_execution: "One row per query per batch and per whole run: time, rows, fingerprint",
  q1_daily_traffic: "Q1 rows: requests and bytes per date and status",
  q2_top_resources: "Q2 rows: top 20 paths with bytes and distinct hosts",
  q3_hourly_errors: "Q3 rows: errors, total, error rate, error hosts per hour",
  malformed_record: "Every malformed line, with its run and batch",
};

export async function postgresOverview(db: Db) {
  if (db === "scratch" && !(await scratchReady())) return { db, ready: false, tables: [], views: [], latest: null };
  const p = pool(db);
  const tables = [];
  for (const name of Object.keys(TABLE_NOTES)) {
    const r = await p.query(`SELECT count(*)::bigint AS n FROM etl.${name}`);
    const cols = await p.query(
      `SELECT column_name, data_type FROM information_schema.columns
        WHERE table_schema = 'etl' AND table_name = $1 ORDER BY ordinal_position`, [name]);
    tables.push({ name, rows: Number(r.rows[0].n), note: TABLE_NOTES[name], columns: cols.rows });
  }
  const views = (await p.query(
    "SELECT table_name FROM information_schema.views WHERE table_schema = 'etl' ORDER BY table_name")).rows.map(r => r.table_name as string);
  const latest = (await p.query(
    `SELECT run_id, pipeline, status, batch_size, num_batches, avg_batch_size, runtime_ms, total_records,
            valid_records, malformed_records, started_at, finished_at, input_sha256
       FROM etl.etl_run WHERE pipeline <> 'reference' ORDER BY started_at DESC LIMIT 1`)).rows[0] ?? null;
  return { db, ready: true, tables, views, latest };
}
