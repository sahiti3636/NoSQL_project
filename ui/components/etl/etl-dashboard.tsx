"use client";

import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  Activity, ArrowDownToLine, ArrowRight, Bell, Boxes, Check, CheckCheck, Clock3, Database, FileWarning,
  Filter, Gauge, GitCompareArrows, Layers, ListChecks, Play, RefreshCw, Rows3, Search, Server, Split,
  Table2, Timer, Waypoints, Zap, Satellite, Scale, Workflow,
} from "lucide-react";
import {
  Badge, BarList, Dialog, GlassyDashboard, Legend, LineChart, Metric, Panel, StackChart, fmt, saveCsv,
  type ChartTone, type ViewDef,
} from "@/components/ui/glassy-dashboard";

// ---------------------------------------------------------------------------------------------
// Static facts about the project (from docs/*_engine.md and the shared contracts)
// ---------------------------------------------------------------------------------------------
type PipelineId = "mongodb" | "pig" | "hive" | "mapreduce";

const ENGINES: { id: PipelineId; name: string; abbr: string; logo: string; bg: string; tone: ChartTone; version: string; desc: string; team: string }[] = [
  { id: "mongodb", logo: "/engines/mongodb.png", bg: "#071c2a", name: "MongoDB", abbr: "Mo", tone: "ink", version: "MongoDB 7",
    desc: "Aggregation pipeline: $regexFind, $group", team: "Sahiti + Tushaar" },
  { id: "pig", logo: "/engines/pig.png", bg: "#ddd0e6", name: "Apache Pig", abbr: "Pig", tone: "coral", version: "Pig 0.18",
    desc: "Pig Latin: REGEX_EXTRACT_ALL, SPLIT, GROUP", team: "Aman + Prajwal" },
  { id: "hive", logo: "/engines/hive.png", bg: "#ffffff", name: "Apache Hive", abbr: "Hv", tone: "teal", version: "Hive 4.0.1",
    desc: "HiveQL: ORC partitions, GROUP BY", team: "Aman + Prajwal" },
  { id: "mapreduce", logo: "/engines/mapreduce.png", bg: "#ffffff", name: "MapReduce", abbr: "MR", tone: "ochre", version: "Hadoop 3.3.6",
    desc: "Java jobs with combiners", team: "Sahiti + Tushaar" },
];
const engine = (id: string) => ENGINES.find(e => e.id === id);

/** The engine's own logo in a rounded tile. */
function EngineLogo({ id, size = 40 }: { id: string; size?: number }) {
  const e = engine(id);
  if (!e) return null;
  return <span className="gd-engine-logo" style={{ inlineSize: size, blockSize: size, background: e.bg }} title={e.name}>
    {/* eslint-disable-next-line @next/next/no-img-element */}
    <img src={e.logo} alt={`${e.name} logo`} />
  </span>;
}

const FULL_RECORDS = 3_461_613;
const SIZE_CHIPS = [
  { label: "100K", value: 100_000 },
  { label: "500K", value: 500_000 },
  { label: "1M", value: 1_000_000 },
];
const BENCH_SIZES = [
  { label: "100K", value: 100_000 },
  { label: "500K", value: 500_000 },
  { label: "1M", value: 1_000_000 },
  { label: "No batching", value: FULL_RECORDS },
];
const sizeLabel = (size: number, total?: number | null) =>
  size === FULL_RECORDS || (total && size === total) ? "No batching" : size >= 1_000_000 && size % 1_000_000 === 0 ? `${size / 1_000_000}M` : size >= 1000 && size % 1000 === 0 ? `${size / 1000}K` : fmt.int(size);

const SERVICE_NAMES: Record<string, string> = { postgres: "PostgreSQL 15", mongodb: "MongoDB 7", hive: "Hive 4.0.1", hadoop: "Pig 0.18 + Hadoop 3.3.6" };

// ---------------------------------------------------------------------------------------------
// Data types returned by the API routes
// ---------------------------------------------------------------------------------------------
type Db = "main" | "scratch";
type InputInfo = { id: "full" | "sample" | "edge"; label: string; note: string; files: string[]; db: Db; records: number | null; error?: string };
type Service = { name: string; state: string; health: string };
type SystemInfo = { docker: boolean; services: Service[] };
type Job = {
  id: string; pipeline: PipelineId; input: InputInfo["id"]; db: Db; batchSize: number | null; records: number | null;
  totalBatches: number | null; batchesDone: number; runId: string | null; status: "starting" | "running" | "succeeded" | "failed";
  startedAt: number; endedAt: number | null; command: string; lineCount: number; lines: string[];
};
type RunRow = {
  run_id: string; pipeline: PipelineId; status: string; batch_size: number; num_batches: number | null; avg_batch_size: number | null;
  runtime_ms: number | null; total_records: number | null; valid_records: number | null; malformed_records: number | null;
  started_at: string; finished_at: string | null; error_message: string | null; batching: string | null;
};
type Report = {
  run: RunRow & { input_sha256: string | null; input_manifest: { file?: string; name?: string; lines?: number }[] | Record<string, unknown> };
  queries: { query_id: string; query_name: string; description: string; duration_ms: number; row_count: number; fingerprint: string }[];
  batches: { batch_id: number; record_count: number; valid_records: number; malformed_records: number; first_line_no: number; last_line_no: number; duration_ms: number; q1_ms: number | null; q2_ms: number | null; q3_ms: number | null }[];
  q1: { log_date: string; status_code: number; request_count: number; total_bytes: number }[];
  q2: { rank: number; resource_path: string; request_count: number; total_bytes: number; distinct_host_count: number }[];
  q3: { log_date: string; log_hour: number; error_request_count: number; total_request_count: number; error_rate: number; distinct_error_hosts: number }[];
  malformed: { batch_id: number; raw_line: string }[];
};
type Comparison = {
  runtimes: { pipeline: PipelineId; batch_size: number; runs: number; avg_runtime_ms: number; best_runtime_ms: number; num_batches: number; avg_batch_size: number }[];
  equivalence: { batch_size: number; query_id: string; pipelines: string[]; distinct_answers: number; all_agree: boolean }[];
};
type PgOverview = {
  db: Db; ready: boolean;
  tables: { name: string; rows: number; note: string; columns: { column_name: string; data_type: string }[] }[];
  views: string[];
  latest: (RunRow & { input_sha256: string | null }) | null;
};
type Notice = { id: string; title: string; detail: string; ok: boolean; runId: string | null; db: Db };

async function getJson<T>(url: string): Promise<T> {
  const r = await fetch(url, { cache: "no-store" });
  const body = await r.json();
  if (!r.ok) throw new Error(body?.error ?? `${r.status}`);
  return body as T;
}

const isNoBatch = (r: { batch_size: number; num_batches: number | null; total_records: number | null }) =>
  r.num_batches === 1 && r.total_records !== null && r.batch_size === r.total_records;
const shortId = (id: string) => id.slice(0, 8);
const time = (iso: string | null) => (iso ? new Date(iso).toLocaleString("en-GB", { day: "2-digit", month: "short", hour: "2-digit", minute: "2-digit", second: "2-digit" }) : "—");

// ---------------------------------------------------------------------------------------------
// Views
// ---------------------------------------------------------------------------------------------
const VIEWS: ViewDef[] = [
  { id: "how", label: "How it works", short: "How", icon: Workflow, description: "One controller, four engines, three queries.", prompt: "How does one run work?" },
  { id: "run", label: "Run pipeline", short: "Run", icon: Play, description: "Pick an engine, input and batch size.", prompt: "Run a pipeline on the NASA logs" },
  { id: "results", label: "Runs & results", short: "Results", icon: Rows3, description: "Every stored run and its results.", prompt: "Show the latest run's report" },
  { id: "postgres", label: "PostgreSQL", short: "Postgres", icon: Database, description: "Tables and row counts.", prompt: "What is stored in PostgreSQL?" },
  { id: "compare", label: "Compare pipelines", short: "Compare", icon: GitCompareArrows, description: "Do the four engines give the same answers?", prompt: "Do all four engines agree?" },
  { id: "experiments", label: "Runtime experiments", short: "Runtime", icon: Gauge, description: "Runtime by engine and batch size.", prompt: "Which engine is fastest?" },
];

export default function EtlDashboard() {
  const [system, setSystem] = useState<SystemInfo | null>(null);
  const [inputs, setInputs] = useState<InputInfo[] | null>(null);
  const [compare, setCompare] = useState<Comparison | null>(null);
  const [compareError, setCompareError] = useState<string | null>(null);
  const [job, setJob] = useState<Job | null>(null);
  const [db, setDb] = useState<Db>("main");
  const [runs, setRuns] = useState<Record<Db, RunRow[] | null>>({ main: null, scratch: null });
  const [runsError, setRunsError] = useState<string | null>(null);
  const [selected, setSelected] = useState<Record<Db, string | null>>({ main: null, scratch: null });
  const [notices, setNotices] = useState<Notice[]>([]);
  const [unread, setUnread] = useState(false);
  const [dialog, setDialog] = useState<"services" | "notices" | null>(null);
  const [benchSize, setBenchSize] = useState(500_000);
  const [refreshTick, setRefreshTick] = useState(0);

  // System status every 10 s
  useEffect(() => {
    let live = true;
    const load = () => getJson<SystemInfo>("/api/system").then(s => live && setSystem(s)).catch(() => live && setSystem({ docker: false, services: [] }));
    load();
    const t = setInterval(load, 10_000);
    return () => { live = false; clearInterval(t); };
  }, []);

  useEffect(() => { getJson<InputInfo[]>("/api/inputs").then(setInputs).catch(() => setInputs([])); }, []);

  const loadCompare = useCallback(() => {
    getJson<Comparison>("/api/compare").then(c => { setCompare(c); setCompareError(null); }).catch(e => setCompareError(String(e.message ?? e)));
  }, []);
  useEffect(loadCompare, [loadCompare, refreshTick]);

  const loadRuns = useCallback((which: Db) => {
    getJson<RunRow[]>(`/api/history?db=${which}`).then(rows => {
      setRuns(prev => ({ ...prev, [which]: rows }));
      setRunsError(null);
      setSelected(prev => prev[which] && rows.some(r => r.run_id === prev[which]) ? prev
        : { ...prev, [which]: rows.find(r => r.status === "succeeded")?.run_id ?? rows[0]?.run_id ?? null });
    }).catch(e => setRunsError(String(e.message ?? e)));
  }, []);
  useEffect(() => loadRuns(db), [db, loadRuns, refreshTick]);

  // Poll the UI's run once a second while it is going; finishing refreshes runs and comparison.
  const lineCount = useRef(0);
  const jobId = useRef<string | null>(null);
  const lastStatus = useRef<string | null>(null);
  const pollNow = useRef<() => void>(() => undefined);
  useEffect(() => {
    let live = true;
    let timer: ReturnType<typeof setTimeout>;
    const poll = async () => {
      try {
        const next = await getJson<Job | null>(`/api/run?id=${jobId.current ?? ""}&from=${lineCount.current}`);
        if (!live) return;
        if (next) {
          const fresh = jobId.current !== next.id;
          jobId.current = next.id;
          lineCount.current = next.lineCount;
          setJob(prev => ({ ...next, lines: fresh || !prev ? next.lines : [...prev.lines, ...next.lines] }));
          const was = lastStatus.current;
          if (was && (was === "running" || was === "starting") && (next.status === "succeeded" || next.status === "failed")) {
            const e = engine(next.pipeline);
            setNotices(n => [{
              id: next.id, ok: next.status === "succeeded", runId: next.runId, db: next.db,
              title: `${e?.name ?? next.pipeline} run ${next.status}`,
              detail: `${next.input === "full" ? "Full NASA logs" : next.input === "sample" ? "Sample" : "Edge cases"} · ${next.batchSize === null ? "no batching" : `${fmt.int(next.batchSize)} lines per batch`} · ${fmt.sec((next.endedAt ?? Date.now()) - next.startedAt)}`,
            }, ...n]);
            setUnread(true);
            setRefreshTick(t => t + 1);
            loadRuns(next.db);
          }
          lastStatus.current = next.status;
        }
        const running = next && (next.status === "running" || next.status === "starting");
        timer = setTimeout(poll, running ? 1000 : 4000);
      } catch {
        timer = setTimeout(poll, 4000);
      }
    };
    pollNow.current = () => { clearTimeout(timer); poll(); };
    poll();
    return () => { live = false; clearTimeout(timer); };
  }, [loadRuns]);

  const startRun = async (opts: { pipeline: PipelineId; input: InputInfo["id"]; batchSize: number | null }) => {
    const r = await fetch("/api/run", { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(opts) });
    const body = await r.json();
    if (!r.ok) throw new Error(body.error ?? "Could not start the run");
    lastStatus.current = "starting";
    pollNow.current();
  };

  const openRun = (which: Db, runId: string, select: (v: string) => void) => {
    setDb(which);
    setSelected(prev => ({ ...prev, [which]: runId }));
    select("results");
  };

  const servicesOk = system ? system.docker && ["postgres", "mongodb", "hive", "hadoop"].every(n => system.services.find(s => s.name === n)?.health === "healthy") : null;
  const healthyCount = system?.services.filter(s => s.health === "healthy").length ?? 0;

  const animateKey = [compare ? "c" : "", runs[db] ? `r${db}` : "", selected[db] ?? "", db, benchSize].join("|");

  return <>
    <GlassyDashboard
      views={VIEWS}
      workspaceName="NASA LOG ETL"
      backgroundImage="/background.webp"
      workspaceSubtitle="DAS 839 · multi-pipeline"
      logo={<Satellite />}
      animateKey={animateKey}
      topActions={<>
        <button type="button" className="gd-services-button" onClick={() => setDialog("services")} aria-label="Docker services">
          <i data-ok={servicesOk === null ? undefined : servicesOk} aria-hidden="true" />
          <span>{system ? (system.docker ? `${healthyCount}/4 services` : "Docker off") : "Checking…"}</span>
        </button>
        <button type="button" className="gd-icon-button gd-notices" aria-label="Run notifications" onClick={() => { setUnread(false); setDialog("notices"); }}>
          <Bell aria-hidden="true" />{unread && <i aria-hidden="true" />}
        </button>
      </>}
      headActions={view => {
        if (view === "results" || view === "postgres") return <>
          <div className="gd-period" role="group" aria-label="Database">
            <button type="button" aria-pressed={db === "main"} onClick={() => setDb("main")}>Full-data runs</button>
            <button type="button" aria-pressed={db === "scratch"} onClick={() => setDb("scratch")}>Sample runs</button>
          </div>
          <button type="button" className="gd-secondary" onClick={() => setRefreshTick(t => t + 1)}><RefreshCw aria-hidden="true" />Refresh</button>
        </>;
        if (view === "experiments") return <div className="gd-period" role="group" aria-label="Batch size">
          {BENCH_SIZES.map(s => <button type="button" key={s.value} aria-pressed={benchSize === s.value} onClick={() => setBenchSize(s.value)}>{s.label}</button>)}
        </div>;
        if (view === "compare") return <button type="button" className="gd-secondary" onClick={() => setRefreshTick(t => t + 1)}><RefreshCw aria-hidden="true" />Refresh</button>;
        return null;
      }}
      footer={<span>Team: Sahiti · Tushaar · Aman · Prajwal</span>}
      render={(view, select) => {
        if (view === "how") return <HowView system={system} compare={compare} open={select} />;
        if (view === "run") return <RunView inputs={inputs} compare={compare} job={job} system={system} start={startRun}
          openReport={(which, id) => openRun(which, id, select)} />;
        if (view === "results") return <ResultsView db={db} runs={runs[db]} error={runsError} selected={selected[db]}
          select={id => setSelected(prev => ({ ...prev, [db]: id }))} />;
        if (view === "postgres") return <PostgresView db={db} tick={refreshTick} />;
        if (view === "compare") return <CompareView compare={compare} error={compareError} />;
        return <ExperimentsView compare={compare} error={compareError} size={benchSize} />;
      }}
    />
    {dialog === "services" && <Dialog title="Docker services" close={() => setDialog(null)}>
      <div className="gd-quick-list">
        {!system?.docker && <p className="gd-error">Docker is not reachable. Start Docker Desktop, then run<br />
          <code>docker compose -f docker-compose.yml -f compose.lock.yml up -d --wait</code></p>}
        {["postgres", "mongodb", "hive", "hadoop"].map(name => {
          const s = system?.services.find(x => x.name === name);
          return <div className="gd-quick-row" key={name}>
            <Server aria-hidden="true" /><div><strong>{SERVICE_NAMES[name]}</strong><small>service “{name}”</small></div>
            <Badge status={s ? s.health : "not running"} tone={s?.health === "healthy" ? "teal" : s ? "ochre" : "coral"} />
          </div>;
        })}
      </div>
    </Dialog>}
    {dialog === "notices" && <Dialog title="Runs from this page" close={() => setDialog(null)}>
      <div className="gd-quick-list">
        {notices.map(n => <div className="gd-quick-row" key={n.id}>
          {n.ok ? <CheckCheck aria-hidden="true" /> : <FileWarning aria-hidden="true" />}
          <div><strong>{n.title}</strong><small>{n.detail}</small></div>
          {n.runId && n.ok && <button type="button" className="gd-secondary" style={{ width: "auto" }} onClick={() => {
            setDialog(null); setDb(n.db); setSelected(prev => ({ ...prev, [n.db]: n.runId })); location.hash = "results";
          }}>Open</button>}
        </div>)}
        {notices.length === 0 && <p className="gd-empty">No runs finished yet in this session.</p>}
      </div>
    </Dialog>}
  </>;
}

// ---------------------------------------------------------------------------------------------
// How it works
// ---------------------------------------------------------------------------------------------
const STEPS: { lane: string; tone: ChartTone; icon: React.ReactNode; items: { title: string; detail: string; meta: [string, string]; more: string }[] }[] = [
  { lane: "Extract", tone: "ochre", icon: <Split />, items: [
    { title: "Read the raw logs", detail: "July, then August, unchanged.", meta: ["Controller", "3,461,613 lines"],
      more: "The controller hashes both files and records a manifest (name, size, SHA-256, line count) with the run, so two runs can only be compared when they read the same input. The two files are never joined: July ends with a truncated line, alyssa.p, that would otherwise merge with the first August line." },
    { title: "Cut batches of N lines", detail: "N lines each; the last may be shorter.", meta: ["Batcher", "or no batching"],
      more: "A batch that crosses from July into August holds two separate pieces. The average batch size is total records divided by the number of batches: 494,516.14 at 500,000 lines per batch (7 batches). With no batching the whole input is one batch." },
  ] },
  { lane: "Transform", tone: "teal", icon: <Layers />, items: [
    { title: "Parse inside the engine", detail: "Same regexes for every engine.", meta: ["Engine", "9 fields"],
      more: "Python never parses a field. MongoDB uses $regexFind, Hive regexp_extract, Pig REGEX_EXTRACT_ALL and MapReduce java.util.regex, all with the same pattern text. Dates, hours and timestamps are sliced from the text. A dash, a missing or an empty bytes field is 0." },
    { title: "Keep malformed lines", detail: "Counted and stored, never dropped.", meta: ["Engine", "1 in the NASA data"],
      more: "The only malformed line in the NASA data is the last line of July, alyssa.p. Every engine stores its raw text, and it reaches PostgreSQL in malformed_record with its run and batch." },
  ] },
  { lane: "Query", tone: "coral", icon: <ListChecks />, items: [
    { title: "Q1 · Daily traffic", detail: "Requests and bytes per date and status.", meta: ["Per batch", "and whole run"],
      more: "Computed per batch and again over every parsed row in finalize(), so the whole-run result is exact." },
    { title: "Q2 · Top 20 resources", detail: "Most requested paths.", meta: ["Per batch", "and whole run"],
      more: "Distinct hosts and top-20 lists cannot be added across batches, which is why finalize() recomputes the whole-run results over all parsed rows instead of summing batch results." },
    { title: "Q3 · Hourly errors", detail: "Errors (400–599) per hour.", meta: ["Per batch", "and whole run"],
      more: "Hours with no errors are included, with 0 errors and an error rate of 0." },
  ] },
  { lane: "Load", tone: "ink", icon: <Database />, items: [
    { title: "Check and load each batch", detail: "Counts checked, one transaction per batch.", meta: ["Loader", "COPY"],
      more: "If a check fails or an engine errors, the run is rolled back and marked failed with the reason, so a half-finished run is never reported as a result." },
    { title: "Finalize and stop the clock", detail: "Whole-run results; clock stops.", meta: ["Controller", "runtime_ms"],
      more: "The runtime is measured from the first byte read until the last PostgreSQL commit returns, the same for every engine." },
  ] },
];

function HowView({ system, compare, open }: { system: SystemInfo | null; compare: Comparison | null; open: (v: string) => void }) {
  const [item, setItem] = useState<(typeof STEPS)[number]["items"][number] | null>(null);
  const agree = compare?.equivalence.filter(e => e.pipelines.length === 4) ?? [];
  return <div className="gd-analytics">
    <div className="gd-metric-grid">
      <Metric title="Input records" icon={<Rows3 />} value={FULL_RECORDS} tone="teal" detail="Jul + Aug 1995" />
      <Metric title="Engines" icon={<Boxes />} value={4} detail="" />
      <Metric title="Queries" icon={<ListChecks />} value={3} detail="per batch + whole run" />
      <Metric title="Malformed lines" icon={<FileWarning />} value={1} detail="alyssa.p" />
    </div>
    <Panel title="One run, step by step" subtitle="Click a card for details">
      <div className="gd-lanes">
        {STEPS.map(lane => <section className="gd-lane" key={lane.lane} aria-label={lane.lane}>
          <header><i data-tone={lane.tone} aria-hidden="true">{lane.icon}</i><h3>{lane.lane}</h3><span>{lane.items.length}</span></header>
          {lane.items.map(it => <button className="gd-work-item" type="button" key={it.title} onClick={() => setItem(it)}>
            <span className="gd-work-titlerow"><strong>{it.title}</strong><ArrowRight aria-hidden="true" /></span>
            <span className="gd-work-detail">{it.detail}</span>
          </button>)}
        </section>)}
      </div>
    </Panel>
    <div className="gd-two">
      <Panel title="The four engines">
        {ENGINES.map(e => <div className="gd-approval-content" key={e.id} data-tone={e.tone}>
          <EngineLogo id={e.id} size={38} />
          <div><strong>{e.name} <span className="gd-note">· {e.version}</span></strong><small>{e.desc}</small></div>
        </div>)}
      </Panel>
      <div className="gd-stack-gap">
        <Panel title="System" action={<button type="button" className="gd-secondary" onClick={() => open("run")}>Run a pipeline <ArrowRight aria-hidden="true" /></button>}>
          <div className="gd-pill-row">
            {["postgres", "mongodb", "hive", "hadoop"].map(name => {
              const s = system?.services.find(x => x.name === name);
              return <span className="gd-service" key={name} data-ok={system ? s?.health === "healthy" : undefined}><i aria-hidden="true" />{SERVICE_NAMES[name]}
                <span className="gd-note">{s ? s.health : system ? "not running" : "…"}</span></span>;
            })}
          </div>
        </Panel>
        <Panel title="Engines agree">
          <div className="gd-approval-content"><span className="gd-list-icon"><Scale aria-hidden="true" /></span>
            <div><strong>{compare ? `${agree.filter(e => e.all_agree).length} of ${agree.length} checks agree` : "Loading…"}</strong>
              <small>Q1–Q3, every batch size</small></div>
            <button type="button" className="gd-icon-button" aria-label="Open Compare pipelines" onClick={() => open("compare")}><ArrowRight aria-hidden="true" /></button></div>
        </Panel>
      </div>
    </div>
    {item && <Dialog title={item.title} close={() => setItem(null)}>
      <Badge status={item.meta[0]} />
      <p className="gd-work-dialog-description">{item.more}</p>
    </Dialog>}
  </div>;
}

// ---------------------------------------------------------------------------------------------
// Run pipeline
// ---------------------------------------------------------------------------------------------
function RunView({ inputs, compare, job, system, start, openReport }: {
  inputs: InputInfo[] | null; compare: Comparison | null; job: Job | null; system: SystemInfo | null;
  start: (o: { pipeline: PipelineId; input: InputInfo["id"]; batchSize: number | null }) => Promise<void>;
  openReport: (db: Db, runId: string) => void;
}) {
  const [pipeline, setPipeline] = useState<PipelineId>("mapreduce");
  const [input, setInput] = useState<InputInfo["id"]>("full");
  const [size, setSize] = useState("500000");
  const [noBatch, setNoBatch] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const running = job?.status === "running" || job?.status === "starting";

  const inputInfo = inputs?.find(i => i.id === input);
  const records = inputInfo?.records ?? (input === "full" ? FULL_RECORDS : null);
  const n = Number(size);
  const validSize = noBatch || (Number.isInteger(n) && n >= 1);
  const batches = records === null ? null : noBatch ? 1 : validSize ? Math.ceil(records / n) : null;
  const avg = records !== null && batches ? records / batches : null;
  const effectiveSize = noBatch ? records ?? FULL_RECORDS : n;

  const estimate = (id: PipelineId) => {
    if (input !== "full" || !compare) return input === "full" ? "…" : "Small input: a few seconds";
    const target = noBatch ? FULL_RECORDS : n;
    const row = compare.runtimes.find(r => r.pipeline === id && r.batch_size === target);
    return row ? `≈ ${(row.avg_runtime_ms / 1000).toFixed(0)} s @ ${sizeLabel(target)}` : "No run at this size yet";
  };

  const servicesDown = system && (!system.docker || !["postgres", "mongodb", "hive", "hadoop"].every(nm => system.services.find(s => s.name === nm)?.health === "healthy"));

  const go = async () => {
    setError(null);
    setBusy(true);
    try {
      await start({ pipeline, input, batchSize: noBatch ? null : n });
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  };

  return <div className="gd-analytics">
    <Panel title="New run">
      <div className="gd-stack-gap">
        <div>
          <div className="gd-step-head"><span className="gd-step">1</span><div><h2>Pipeline</h2></div></div>
          <div className="gd-engine-grid">
            {ENGINES.map(e => <button type="button" key={e.id} className="gd-engine" data-tone={e.tone} aria-pressed={pipeline === e.id}
              disabled={running} onClick={() => setPipeline(e.id)}>
              <span className="gd-engine-check" aria-hidden="true">{pipeline === e.id && <Check />}</span>
              <span className="gd-engine-top"><EngineLogo id={e.id} size={44} /><strong>{e.name}</strong></span>
              <p>{e.desc}</p>
              <small>{estimate(e.id)}</small>
            </button>)}
          </div>
        </div>
        <div>
          <div className="gd-step-head"><span className="gd-step">2</span><div><h2>Input logs</h2><p>{input === "full" ? "Saved to nasa_etl" : "Saved to nasa_etl_scratch"}</p></div></div>
          <div className="gd-seg" role="group" aria-label="Input logs">
            {(inputs ?? [{ id: "full", label: "Full NASA logs", records: FULL_RECORDS }, { id: "sample", label: "Sample", records: null }, { id: "edge", label: "Edge cases", records: null }] as InputInfo[]).map(i =>
              <button type="button" key={i.id} aria-pressed={input === i.id} disabled={running} onClick={() => setInput(i.id)} title={i.note}>
                <strong>{i.label}</strong><small>{i.records === null ? (i.error ? "unavailable" : "…") : `${fmt.int(i.records)} records`}</small>
              </button>)}
          </div>
        </div>
        <div>
          <div className="gd-step-head"><span className="gd-step">3</span><div><h2>Batch size</h2></div></div>
          <div className="gd-batch-row">
            <label className="gd-number"><span className="gd-sr">Lines per batch</span>
              <input type="number" min={1} step={1} inputMode="numeric" value={noBatch ? String(records ?? "") : size} disabled={noBatch || running}
                onChange={ev => setSize(ev.target.value)} aria-invalid={!validSize} /></label>
            <div className="gd-period" role="group" aria-label="Batch size presets">
              {SIZE_CHIPS.map(c => <button type="button" key={c.value} disabled={running} aria-pressed={!noBatch && n === c.value}
                onClick={() => { setNoBatch(false); setSize(String(c.value)); }}>{c.label}</button>)}
              <button type="button" disabled={running} aria-pressed={noBatch} onClick={() => setNoBatch(!noBatch)}>No batching</button>
            </div>
          </div>
        </div>
        <div className="gd-plan">
          <div><span>Records</span><strong>{fmt.int(records)}</strong></div>
          <div><span>Batches</span><strong>{batches === null ? "—" : fmt.int(batches)}</strong></div>
          <div><span>Average batch size</span><strong>{avg === null ? "—" : fmt.dec(avg)}</strong></div>
          <div><span>Batch size</span><strong>{noBatch ? "No batching" : validSize ? fmt.int(effectiveSize) : "—"}</strong></div>
          <button type="button" className="gd-primary" disabled={!validSize || running || busy || !!servicesDown} onClick={go}>
            <Play aria-hidden="true" />{running ? "Running…" : busy ? "Starting…" : `Run ${engine(pipeline)?.name}`}
          </button>
        </div>
        {servicesDown && <p className="gd-error">Some Docker services are down.</p>}
        {error && <p className="gd-error" role="alert">{error}</p>}
      </div>
    </Panel>
    <LiveRun job={job} openReport={openReport} />
  </div>;
}

function LiveRun({ job, openReport }: { job: Job | null; openReport: (db: Db, runId: string) => void }) {
  const [now, setNow] = useState(() => Date.now());
  const running = job?.status === "running" || job?.status === "starting";
  useEffect(() => {
    if (!running) return;
    const t = setInterval(() => setNow(Date.now()), 500);
    return () => clearInterval(t);
  }, [running]);
  const pre = useRef<HTMLPreElement>(null);
  const stick = useRef(true);
  useEffect(() => {
    const el = pre.current;
    if (el && stick.current) el.scrollTop = el.scrollHeight;
  }, [job?.lines.length]);
  const [summary, setSummary] = useState<Report["run"] | null>(null);
  useEffect(() => {
    setSummary(null);
    if (job?.status === "succeeded" && job.runId) {
      getJson<Report>(`/api/history/${job.runId}?db=${job.db}`).then(r => setSummary(r.run)).catch(() => undefined);
    }
  }, [job?.status, job?.runId, job?.db]);

  if (!job) return <Panel title="Live run">
    <p className="gd-empty">No run yet.</p>
  </Panel>;

  const e = engine(job.pipeline);
  const elapsed = ((job.endedAt ?? now) - job.startedAt);
  const total = job.totalBatches ?? 0;
  const pct = total ? Math.min(100, job.batchesDone / total * 100) : 0;
  const lineClass = (l: string) => /succeeded/.test(l) ? "gd-ok" : /FAILED|Traceback|Error|error:/.test(l) ? "gd-bad" : /^\s+batch/.test(l) ? "" : "gd-dim";

  return <Panel title={<>Live run · {e?.name ?? job.pipeline}</>} subtitle={<span className="gd-mono">{job.command}</span>}
    action={<Badge status={job.status} tone={job.status === "succeeded" ? "teal" : job.status === "failed" ? "coral" : "ochre"} />}>
    <div className="gd-run-head">
      <span className="gd-capacity-track" role="progressbar" aria-label="Batches done" aria-valuenow={job.batchesDone} aria-valuemin={0} aria-valuemax={total}>
        <span className="gd-fill" style={{ width: `${job.status === "succeeded" ? 100 : pct}%` }} /></span>
      <span className="gd-note"><strong>{job.batchesDone}</strong> of {total} batches{job.status === "running" && job.batchesDone === total ? " · finalizing" : ""}</span>
      <span className="gd-note"><Timer style={{ display: "inline", width: 12, height: 12, verticalAlign: "-2px" }} aria-hidden="true" /> {fmt.sec(elapsed)}</span>
      {job.runId && <span className="gd-note">run <code>{shortId(job.runId)}</code></span>}
    </div>
    <pre className="gd-console" ref={pre} aria-live="polite" onScroll={ev => {
      const el = ev.currentTarget;
      stick.current = el.scrollHeight - el.scrollTop - el.clientHeight < 24;
    }}>
      <span className="gd-cmd">$ {job.command}{"\n"}</span>
      {job.lines.map((l, i) => <span key={i} className={lineClass(l)}>{l}{"\n"}</span>)}
      {running && <span className="gd-dim">▍</span>}
    </pre>
    {summary && <div className="gd-metric-grid" style={{ marginTop: 12 }}>
      <Metric title="Runtime" icon={<Clock3 />} value={(summary.runtime_ms ?? 0) / 1000} format="seconds" tone="teal" detail="" />
      <Metric title="Records" icon={<Rows3 />} value={summary.total_records} detail={`${fmt.int(summary.valid_records)} valid · ${fmt.int(summary.malformed_records)} malformed`} />
      <Metric title="Batches" icon={<Layers />} value={summary.num_batches} detail={isNoBatch(summary) ? "no batching" : `${fmt.int(summary.batch_size)} lines each`} />
      <Metric title="Average batch size" icon={<Activity />} value={summary.avg_batch_size} format="decimal" detail="" />
    </div>}
    {job.status === "succeeded" && job.runId && <div style={{ marginTop: 12, display: "flex", gap: 8, flexWrap: "wrap" }}>
      <button type="button" className="gd-primary" onClick={() => openReport(job.db, job.runId!)}>Open the full report <ArrowRight aria-hidden="true" /></button>
      
    </div>}
  </Panel>;
}

// ---------------------------------------------------------------------------------------------
// Runs & results
// ---------------------------------------------------------------------------------------------
function ResultsView({ db, runs, error, selected, select }: {
  db: Db; runs: RunRow[] | null; error: string | null; selected: string | null; select: (id: string) => void;
}) {
  const [query, setQuery] = useState("");
  const [pipe, setPipe] = useState("All pipelines");
  const shown = (runs ?? []).filter(r => (pipe === "All pipelines" || engine(r.pipeline)?.name === pipe)
    && `${r.run_id} ${r.pipeline} ${r.status} ${sizeLabel(r.batch_size, r.total_records)}`.toLowerCase().includes(query.trim().toLowerCase()));

  return <div className="gd-analytics">
    {error && <p className="gd-error">Could not read PostgreSQL: {error}</p>}
    <Panel title={`Runs in ${db === "main" ? "nasa_etl" : "nasa_etl_scratch"}`} subtitle={runs ? `${runs.length} runs` : "Loading…"}
      action={<div className="gd-table-tools">
        <label className="gd-search"><Search aria-hidden="true" /><input type="search" placeholder="Search runs" aria-label="Search runs" value={query} onChange={e => setQuery(e.target.value)} /></label>
        <label className="gd-filter"><Filter aria-hidden="true" /><select aria-label="Filter by pipeline" value={pipe} onChange={e => setPipe(e.target.value)}>
          {["All pipelines", ...ENGINES.map(e => e.name)].map(p => <option key={p}>{p}</option>)}
        </select></label>
      </div>}>
      <div className="gd-table-scroll gd-tall" style={{ maxBlockSize: 280 }}>
        <table><thead><tr><th>Run</th><th>Pipeline</th><th>Status</th><th>Batch size</th><th>Batches</th><th>Runtime</th><th>Records</th><th>Malformed</th><th>Started</th></tr></thead>
          <tbody>{shown.map(r => <tr key={r.run_id} className="gd-row-button" aria-selected={r.run_id === selected} tabIndex={0}
            onClick={() => select(r.run_id)} onKeyDown={e => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); select(r.run_id); } }}>
            <td className="gd-mono">{shortId(r.run_id)}</td>
            <td><span className="gd-legend"><span><i data-tone={engine(r.pipeline)?.tone} aria-hidden="true" />{engine(r.pipeline)?.name ?? r.pipeline}</span></span></td>
            <td><Badge status={r.status} tone={r.status === "succeeded" ? "teal" : r.status === "failed" ? "coral" : "ochre"} /></td>
            <td>{isNoBatch(r) ? "No batching" : fmt.int(r.batch_size)}</td>
            <td>{fmt.int(r.num_batches)}</td>
            <td>{fmt.sec(r.runtime_ms)}</td>
            <td>{fmt.int(r.total_records)}</td>
            <td>{fmt.int(r.malformed_records)}</td>
            <td>{time(r.started_at)}</td>
          </tr>)}</tbody>
        </table>
      </div>
      {runs && shown.length === 0 && <p className="gd-empty" role="status">{runs.length ? "No matching runs." : db === "scratch" ? "No sample runs yet." : "No runs yet."}</p>}
    </Panel>
    {selected && <RunReport key={`${db}-${selected}`} db={db} runId={selected} />}
  </div>;
}

function RunReport({ db, runId }: { db: Db; runId: string }) {
  const [rep, setRep] = useState<Report | null>(null);
  const [err, setErr] = useState<string | null>(null);
  const [tab, setTab] = useState<"q1" | "q2" | "q3" | "malformed" | "batches">("q2");
  const [all, setAll] = useState(false);
  useEffect(() => {
    getJson<Report>(`/api/history/${runId}?db=${db}`).then(setRep).catch(e => setErr(String(e.message ?? e)));
  }, [db, runId]);

  if (err) return <p className="gd-error">Could not load run {shortId(runId)}: {err}</p>;
  if (!rep) return <Panel title="Report" subtitle="Loading…"><p className="gd-empty">Reading PostgreSQL…</p></Panel>;
  const r = rep.run;
  const e = engine(r.pipeline);
  const qTime = (id: string) => rep.queries.find(q => q.query_id === id);

  const tables = {
    q1: { head: ["Date", "Status", "Requests", "Total bytes"], rows: rep.q1.map(x => [x.log_date, x.status_code, fmt.int(x.request_count), fmt.int(x.total_bytes)]),
      csv: [["log_date", "status_code", "request_count", "total_bytes"], ...rep.q1.map(x => [x.log_date, x.status_code, x.request_count, x.total_bytes])] },
    q2: { head: ["Rank", "Resource path", "Requests", "Total bytes", "Distinct hosts"], rows: rep.q2.map(x => [x.rank, x.resource_path, fmt.int(x.request_count), fmt.int(x.total_bytes), fmt.int(x.distinct_host_count)]),
      csv: [["rank", "resource_path", "request_count", "total_bytes", "distinct_host_count"], ...rep.q2.map(x => [x.rank, x.resource_path, x.request_count, x.total_bytes, x.distinct_host_count])] },
    q3: { head: ["Date", "Hour", "Errors", "Total", "Error rate", "Error hosts"], rows: rep.q3.map(x => [x.log_date, x.log_hour, fmt.int(x.error_request_count), fmt.int(x.total_request_count), `${(x.error_rate * 100).toFixed(2)}%`, fmt.int(x.distinct_error_hosts)]),
      csv: [["log_date", "log_hour", "error_request_count", "total_request_count", "error_rate", "distinct_error_hosts"], ...rep.q3.map(x => [x.log_date, x.log_hour, x.error_request_count, x.total_request_count, x.error_rate, x.distinct_error_hosts])] },
    malformed: { head: ["Batch", "Raw line"], rows: rep.malformed.map(x => [x.batch_id, x.raw_line]),
      csv: [["batch_id", "raw_line"], ...rep.malformed.map(x => [x.batch_id, x.raw_line])] },
    batches: { head: ["Batch", "Lines", "Records", "Valid", "Malformed", "Batch time", "Q1", "Q2", "Q3"],
      rows: rep.batches.map(b => [b.batch_id, `${fmt.int(b.first_line_no)}–${fmt.int(b.last_line_no)}`, fmt.int(b.record_count), fmt.int(b.valid_records), fmt.int(b.malformed_records), fmt.sec(b.duration_ms), fmt.sec(b.q1_ms), fmt.sec(b.q2_ms), fmt.sec(b.q3_ms)]),
      csv: [["batch_id", "first_line_no", "last_line_no", "record_count", "valid_records", "malformed_records", "duration_ms", "q1_ms", "q2_ms", "q3_ms"], ...rep.batches.map(b => [b.batch_id, b.first_line_no, b.last_line_no, b.record_count, b.valid_records, b.malformed_records, b.duration_ms, b.q1_ms, b.q2_ms, b.q3_ms])] },
  };
  const t = tables[tab];
  const limit = all ? t.rows.length : 60;
  const tabs: [typeof tab, string, number][] = [["q1", "Q1 · Daily traffic", rep.q1.length], ["q2", "Q2 · Top 20", rep.q2.length], ["q3", "Q3 · Hourly errors", rep.q3.length], ["malformed", "Malformed", rep.malformed.length], ["batches", "Batches", rep.batches.length]];

  return <div className="gd-analytics">
    {r.status !== "succeeded" && <p className="gd-error">This run {r.status === "failed" ? `failed: ${r.error_message ?? "no reason recorded"}` : "has not finished"}.</p>}
    <div className="gd-metric-grid">
      <Metric title="Runtime" icon={<Clock3 />} value={r.runtime_ms === null ? null : r.runtime_ms / 1000} format="seconds" tone="teal"
        detail={`${e?.name ?? r.pipeline} · ${time(r.started_at)}`} />
      <Metric title="Batches" icon={<Layers />} value={r.num_batches} detail={isNoBatch(r) ? "no batching" : `${fmt.int(r.batch_size)} lines each`} />
      <Metric title="Average batch size" icon={<Activity />} value={r.avg_batch_size} format="decimal" detail="" />
      <Metric title="Records" icon={<Rows3 />} value={r.total_records} detail={`${fmt.int(r.valid_records)} valid · ${fmt.int(r.malformed_records)} malformed`} />
    </div>
    <div className="gd-analytics-grid">
      <Panel title="Time per batch">
        {rep.batches.length ? <StackChart title="Time per batch" labels={["Q1–Q3", "Parse + write"]} tones={["ink", "teal"]}
          format={v => fmt.sec(v)}
          items={rep.batches.map(b => {
            const q = (b.q1_ms ?? 0) + (b.q2_ms ?? 0) + (b.q3_ms ?? 0);
            return { label: rep.batches.length > 12 ? String(b.batch_id) : `B${b.batch_id}`, lower: Math.min(q, b.duration_ms), upper: Math.max(0, b.duration_ms - q) };
          })} /> : <p className="gd-empty">No batches stored.</p>}
      </Panel>
      <Panel title="Whole-run queries">
        <BarList label="Whole-run query times" format={v => fmt.sec(v)} items={["q1", "q2", "q3"].map((id, i) => ({
          label: id.toUpperCase(), tone: (["ink", "coral", "teal"] as ChartTone[])[i], value: qTime(id)?.duration_ms ?? null,
        }))} />
        <dl className="gd-kv" style={{ marginTop: 10 }}>
          {rep.queries.map(q => <div key={q.query_id}><dt>{q.query_name}</dt><dd>{fmt.int(q.row_count)} rows</dd><dd className="gd-mono" title="SHA-256 of the sorted rows">{q.fingerprint.slice(0, 16)}…</dd></div>)}
        </dl>
      </Panel>
    </div>
    <Panel title="Results" subtitle={<code>{r.run_id}</code>}
      action={<div className="gd-table-tools">
        <div className="gd-period" role="group" aria-label="Result table">
          {tabs.map(([id, label, count]) => <button type="button" key={id} aria-pressed={tab === id} onClick={() => { setTab(id); setAll(false); }}>{label} <span className="gd-note">{count}</span></button>)}
        </div>
        <button type="button" className="gd-primary gd-export" onClick={() => saveCsv(`${r.pipeline}-${shortId(r.run_id)}-${tab}.csv`, t.csv)}><ArrowDownToLine aria-hidden="true" />Export CSV</button>
      </div>}>
      <div className="gd-table-scroll gd-tall">
        <table><thead><tr>{t.head.map(h => <th key={h}>{h}</th>)}</tr></thead>
          <tbody>{t.rows.slice(0, limit).map((row, i) => <tr key={i}>{row.map((c, j) => <td key={j} className={tab === "malformed" && j === 1 ? "gd-mono" : undefined}>{c}</td>)}</tr>)}</tbody>
        </table>
      </div>
      {t.rows.length === 0 && <p className="gd-empty">No rows.</p>}
      {t.rows.length > limit && <button type="button" className="gd-secondary" style={{ marginTop: 10 }} onClick={() => setAll(true)}>Show all {fmt.int(t.rows.length)} rows</button>}
    </Panel>
  </div>;
}

// ---------------------------------------------------------------------------------------------
// PostgreSQL
// ---------------------------------------------------------------------------------------------
const VIEW_NOTES: Record<string, string> = {
  v_run_report: "Run metadata with each whole-run query's time (what the report shows)",
  v_batch_report: "Per-batch size, counts and time",
  v_q1_final: "Whole-run Q1 rows", v_q2_final: "Whole-run Q2 rows with rank", v_q3_final: "Whole-run Q3 rows",
  v_run_integrity: "Batch totals must add up to the run totals",
  v_equivalence: "Same input and batch size: number of distinct answers per query",
  v_pipeline_comparison: "Average and best runtime per engine and batch size",
};

function PostgresView({ db, tick }: { db: Db; tick: number }) {
  const [data, setData] = useState<PgOverview | null>(null);
  const [err, setErr] = useState<string | null>(null);
  const [table, setTable] = useState<PgOverview["tables"][number] | null>(null);
  useEffect(() => {
    setData(null);
    getJson<PgOverview>(`/api/postgres?db=${db}`).then(d => { setData(d); setErr(null); }).catch(e => setErr(String(e.message ?? e)));
  }, [db, tick]);
  const dbName = db === "main" ? "nasa_etl" : "nasa_etl_scratch";
  if (err) return <p className="gd-error">Could not read PostgreSQL: {err}</p>;
  if (!data) return <Panel title={dbName} subtitle="Loading…"><p className="gd-empty">Reading PostgreSQL…</p></Panel>;
  if (!data.ready) return <Panel title={dbName} subtitle="Not created yet"><p className="gd-empty">Created on the first sample run.</p></Panel>;
  const rows = (name: string) => data.tables.find(t => t.name === name)?.rows ?? 0;
  const latest = data.latest;
  return <div className="gd-analytics">
    <div className="gd-metric-grid">
      <Metric title="Runs stored" icon={<Database />} value={rows("etl_run")} tone="teal" detail={dbName} />
      <Metric title="Batches stored" icon={<Layers />} value={rows("etl_batch")} detail="" />
      <Metric title="Result rows" icon={<Table2 />} value={rows("q1_daily_traffic") + rows("q2_top_resources") + rows("q3_hourly_errors")} detail="Q1 + Q2 + Q3" />
      <Metric title="Malformed lines" icon={<FileWarning />} value={rows("malformed_record")} detail="all runs" />
    </div>
    <div className="gd-analytics-grid">
      <Panel title="Tables" subtitle="Click a table for its columns">
        <div className="gd-table-scroll">
          <table><thead><tr><th>Table</th><th>Rows</th><th>What it holds</th></tr></thead>
            <tbody>{data.tables.map(t => <tr key={t.name} className="gd-row-button" tabIndex={0} onClick={() => setTable(t)}
              onKeyDown={e => { if (e.key === "Enter") setTable(t); }}>
              <td className="gd-mono">{t.name}</td><td>{fmt.int(t.rows)}</td><td style={{ whiteSpace: "normal" }}>{t.note}</td></tr>)}</tbody>
          </table>
        </div>
      </Panel>
      <Panel title="Views">
        <div className="gd-quick-list">
          {data.views.map(v => <div className="gd-quick-row" key={v}><Waypoints aria-hidden="true" /><div><strong className="gd-mono">{v}</strong><small>{VIEW_NOTES[v] ?? ""}</small></div></div>)}
        </div>
      </Panel>
    </div>
    <div>
      <Panel title="Latest run in etl_run" subtitle={latest ? <code>{latest.run_id}</code> : "No runs yet"}>
        {latest && <dl className="gd-kv">
          <div><dt>pipeline</dt><dd>{latest.pipeline}</dd></div>
          <div><dt>status</dt><dd>{latest.status}</dd></div>
          <div><dt>batch_size</dt><dd>{fmt.int(latest.batch_size)}</dd></div>
          <div><dt>num_batches</dt><dd>{fmt.int(latest.num_batches)}</dd></div>
          <div><dt>avg_batch_size</dt><dd>{fmt.dec(latest.avg_batch_size)}</dd></div>
          <div><dt>runtime_ms</dt><dd>{fmt.int(latest.runtime_ms)}</dd></div>
          <div><dt>total_records</dt><dd>{fmt.int(latest.total_records)}</dd></div>
          <div><dt>malformed_records</dt><dd>{fmt.int(latest.malformed_records)}</dd></div>
          <div><dt>started_at</dt><dd>{time(latest.started_at)}</dd></div>
          <div><dt>input_sha256</dt><dd className="gd-mono">{latest.input_sha256?.slice(0, 16) ?? "—"}…</dd></div>
        </dl>}
      </Panel>
    </div>
    {table && <Dialog title={`etl.${table.name}`} close={() => setTable(null)}>
      <p className="gd-note" style={{ marginBottom: 10 }}>{table.note} · {fmt.int(table.rows)} rows</p>
      <div className="gd-table-scroll" style={{ maxBlockSize: 360 }}>
        <table><thead><tr><th>Column</th><th>Type</th></tr></thead>
          <tbody>{table.columns.map(c => <tr key={c.column_name}><td className="gd-mono">{c.column_name}</td><td>{c.data_type}</td></tr>)}</tbody></table>
      </div>
    </Dialog>}
  </div>;
}

// ---------------------------------------------------------------------------------------------
// Compare pipelines
// ---------------------------------------------------------------------------------------------
function CompareView({ compare, error }: { compare: Comparison | null; error: string | null }) {
  if (error) return <p className="gd-error">Could not read PostgreSQL: {error}</p>;
  if (!compare) return <Panel title="Comparison" subtitle="Loading…"><p className="gd-empty">Reading PostgreSQL…</p></Panel>;
  const sizes = [...new Set(compare.equivalence.map(e => e.batch_size))].sort((a, b) => a - b);
  const four = compare.equivalence.filter(e => e.pipelines.length === 4);
  const agreeing = four.filter(e => e.all_agree).length;
  const runsTotal = compare.runtimes.reduce((s, r) => s + r.runs, 0);
  const at500 = compare.runtimes.filter(r => r.batch_size === 500_000).sort((a, b) => a.avg_runtime_ms - b.avg_runtime_ms)[0];
  const runtimeSizes = [...new Set(compare.runtimes.map(r => r.batch_size))].sort((a, b) => a - b);

  return <div className="gd-analytics">
    <div className="gd-metric-grid">
      <Metric title="Agreement checks" icon={<CheckCheck />} value={agreeing} tone="teal" detail={`of ${four.length} agree`} />
      <Metric title="Batch sizes compared" icon={<Layers />} value={sizes.length} detail={sizes.map(s => sizeLabel(s)).join(" · ")} />
      <Metric title="Runs compared" icon={<Database />} value={runsTotal} detail="" />
      <Metric title="Fastest at 500K" icon={<Zap />} value={at500 ? at500.avg_runtime_ms / 1000 : null} format="seconds" detail={at500 ? engine(at500.pipeline)?.name : "no runs"} />
    </div>
    <div>
      <Panel title="Do the answers match?" subtitle="Distinct answers per query">
        <div className="gd-table-scroll">
          <table className="gd-matrix"><thead><tr><th>Batch size</th><th>Q1 · Daily traffic</th><th>Q2 · Top 20</th><th>Q3 · Hourly errors</th><th>Engines</th></tr></thead>
            <tbody>{sizes.map(size => {
              const rows = ["q1", "q2", "q3"].map(q => compare.equivalence.find(e => e.batch_size === size && e.query_id === q));
              const pipes = rows[0]?.pipelines ?? [];
              return <tr key={size}><td>{sizeLabel(size)}</td>
                {rows.map((e, i) => <td key={i}>{e ? <Badge status={e.all_agree ? "1 answer" : `${e.distinct_answers} answers`} tone={e.all_agree ? "teal" : "coral"} /> : "—"}</td>)}
                <td><span className="gd-legend" style={{ justifyContent: "center" }}>{pipes.map(p => <EngineLogo key={p} id={p} size={24} />)}</span></td></tr>;
            })}</tbody>
          </table>
        </div>
      </Panel>
    </div>
    <Panel title="Average runtime" action={<Legend entries={ENGINES.map(e => ({ label: e.name, tone: e.tone }))} />}>
      <div className="gd-table-scroll">
        <table><thead><tr><th>Batch size</th><th>Batches</th>{ENGINES.map(e => <th key={e.id}>{e.name}</th>)}</tr></thead>
          <tbody>{runtimeSizes.map(size => {
            const row = (id: PipelineId) => compare.runtimes.find(r => r.batch_size === size && r.pipeline === id);
            const best = Math.min(...ENGINES.map(e => row(e.id)?.avg_runtime_ms ?? Infinity));
            const nb = compare.runtimes.find(r => r.batch_size === size)?.num_batches;
            return <tr key={size}><td>{sizeLabel(size)}</td><td>{fmt.int(nb)}</td>
              {ENGINES.map(e => {
                const x = row(e.id);
                return <td key={e.id}>{x ? <>{x.avg_runtime_ms === best ? <strong>{fmt.sec(x.avg_runtime_ms)}</strong> : fmt.sec(x.avg_runtime_ms)}
                  {" "}<span className="gd-note">×{x.runs}</span>{x.avg_runtime_ms === best && <> <Badge status="fastest" tone="teal" /></>}</> : "—"}</td>;
              })}</tr>;
          })}</tbody>
        </table>
      </div>
    </Panel>
  </div>;
}

// ---------------------------------------------------------------------------------------------
// Runtime experiments
// ---------------------------------------------------------------------------------------------
function ExperimentsView({ compare, error, size }: { compare: Comparison | null; error: string | null; size: number }) {
  const series = useMemo(() => ENGINES.map(e => ({
    label: e.name, tone: e.tone,
    values: BENCH_SIZES.map(s => {
      const r = compare?.runtimes.find(x => x.pipeline === e.id && x.batch_size === s.value);
      return r ? r.avg_runtime_ms / 1000 : null;
    }),
  })), [compare]);
  if (error) return <p className="gd-error">Could not read PostgreSQL: {error}</p>;
  if (!compare) return <Panel title="Runtime" subtitle="Loading…"><p className="gd-empty">Reading PostgreSQL…</p></Panel>;
  const at = ENGINES.map(e => ({ e, r: compare.runtimes.find(x => x.pipeline === e.id && x.batch_size === size) }));
  const best = Math.min(...at.map(a => a.r?.avg_runtime_ms ?? Infinity));
  const label = BENCH_SIZES.find(s => s.value === size)?.label ?? sizeLabel(size);

  return <div className="gd-analytics">
    <div className="gd-metric-grid">
      {at.map(({ e, r }) => <Metric key={e.id} title={e.name} icon={<Timer />} value={r ? r.avg_runtime_ms / 1000 : null} format="seconds"
        tone={r && r.avg_runtime_ms === best ? "teal" : undefined}
        detail={r ? `@ ${label}` : "no run"} />)}
    </div>
    <div className="gd-analytics-grid">
      <Panel title="Runtime by batch size" action={<Legend entries={ENGINES.map(e => ({ label: e.name, tone: e.tone }))} />}>
        <LineChart title="Runtime by batch size and engine" labels={BENCH_SIZES.map(s => s.label)} series={series} format={v => `${Math.round(v)} s`} />
      </Panel>
      <Panel title={`At ${label}`}>
        <BarList label={`Runtime at ${label}`} format={v => fmt.sec(v)}
          items={[...at].sort((a, b) => (a.r?.avg_runtime_ms ?? Infinity) - (b.r?.avg_runtime_ms ?? Infinity))
            .map(({ e, r }) => ({ label: e.name, tone: e.tone, value: r ? r.avg_runtime_ms : null }))} />
      </Panel>
    </div>
    <Panel title="Takeaways">
      <div className="gd-lanes">
        {[
          { t: "Cost per batch", d: "Hive, Pig and MapReduce pay a startup cost per batch.", tone: "coral" as ChartTone, icon: <Clock3 /> },
          { t: "MapReduce wins big batches", d: "Fastest at 500K and above.", tone: "ochre" as ChartTone, icon: <Zap /> },
          { t: "MongoDB wins small batches", d: "Flat at ~97 s; fastest at 100K.", tone: "ink" as ChartTone, icon: <Activity /> },
          { t: "MapReduce fix", d: "Poll interval 5 s → 100 ms: 34–66% faster.", tone: "teal" as ChartTone, icon: <Gauge /> },
        ].map(n => <section className="gd-lane" key={n.t}>
          <header><i data-tone={n.tone} aria-hidden="true">{n.icon}</i><h3>{n.t}</h3></header>
          <p className="gd-work-detail" style={{ padding: "0 4px 4px" }}>{n.d}</p>
        </section>)}
      </div>
    </Panel>
  </div>;
}
