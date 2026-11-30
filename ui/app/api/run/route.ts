import { NextResponse } from "next/server";
import { currentJob, startJob, type InputId } from "@/lib/server/etl";

export const dynamic = "force-dynamic";

/** The current (or last) run started from the UI; `from` returns only the log lines after it. */
export async function GET(req: Request) {
  const job = currentJob();
  if (!job) return NextResponse.json(null);
  const params = new URL(req.url).searchParams;
  // `from` only applies to the job the client already has; any other job comes back whole.
  const from = params.get("id") === job.id ? Number(params.get("from") ?? 0) : 0;
  const { lines, ...rest } = job;
  return NextResponse.json({ ...rest, lineCount: lines.length, lines: lines.slice(Math.max(0, from)) });
}

export async function POST(req: Request) {
  const body = await req.json();
  try {
    const job = await startJob({
      pipeline: String(body.pipeline),
      input: body.input as InputId,
      batchSize: body.batchSize === null ? null : Number(body.batchSize),
    });
    return NextResponse.json({ id: job.id });
  } catch (e) {
    return NextResponse.json({ error: e instanceof Error ? e.message : String(e) }, { status: 409 });
  }
}
