import { NextResponse } from "next/server";
import { comparison } from "@/lib/server/etl";

export const dynamic = "force-dynamic";

export async function GET() {
  try {
    return NextResponse.json(await comparison());
  } catch (e) {
    return NextResponse.json({ error: e instanceof Error ? e.message : String(e) }, { status: 503 });
  }
}
