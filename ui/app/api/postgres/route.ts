import { NextResponse } from "next/server";
import { postgresOverview, type Db } from "@/lib/server/etl";

export const dynamic = "force-dynamic";

export async function GET(req: Request) {
  const db = (new URL(req.url).searchParams.get("db") === "scratch" ? "scratch" : "main") as Db;
  try {
    return NextResponse.json(await postgresOverview(db));
  } catch (e) {
    return NextResponse.json({ error: e instanceof Error ? e.message : String(e) }, { status: 503 });
  }
}
