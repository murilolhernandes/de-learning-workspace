import type { NextRequest } from "next/server";
import { isView, loadView } from "@/lib/stats";

// A sleeping warehouse can take most of a minute to answer.
export const maxDuration = 60;

// GET /api/stats?view=region_daily_weather
export async function GET(request: NextRequest) {
  const view = request.nextUrl.searchParams.get("view");
  if (!isView(view)) {
    return Response.json({ error: "Unknown view" }, { status: 400 });
  }

  const stats = await loadView(view);
  // Vercel's CDN keeps live data for 30 minutes, so visitors don't wake the warehouse.
  // The snapshot is kept for 5 minutes, so the site recovers soon after Databricks does.
  const cache =
    stats.source === "live"
      ? "public, s-maxage=1800, stale-while-revalidate=86400"
      : "public, s-maxage=300";
  return Response.json(stats, { headers: { "Cache-Control": cache } });
}
