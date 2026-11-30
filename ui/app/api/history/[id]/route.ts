import { NextResponse } from "next/server";
import { runReport, type Db } from "@/lib/server/etl";

export const dynamic = "force-dynamic";

export async function GET(req: Request, { params }: { params: Promise<{ id: string }> }) {
  const { id } = await params;
  if (!/^[0-9a-f-]{36}$/.test(id)) return NextResponse.json({ error: "Bad run ID" }, { status: 400 });
  const db = (new URL(req.url).searchParams.get("db") === "scratch" ? "scratch" : "main") as Db;
  try {
    const report = await runReport(db, id);
    return report ? NextResponse.json(report) : NextResponse.json({ error: "Run not found" }, { status: 404 });
  } catch (e) {
    return NextResponse.json({ error: e instanceof Error ? e.message : String(e) }, { status: 503 });
  }
}
