import type { NextRequest } from "next/server";
import { isView, loadView } from "@/lib/stats";

// GET /api/stats?view=region_daily_weather
export async function GET(request: NextRequest) {
  const view = request.nextUrl.searchParams.get("view");
  if (!isView(view)) {
    return Response.json({ error: "Unknown view" }, { status: 400 });
  }

  return Response.json(await loadView(view), {
    // Vercel's CDN keeps the answer for 30 minutes, so visitors don't wake the warehouse.
    headers: { "Cache-Control": "public, s-maxage=1800, stale-while-revalidate=86400" },
  });
}
