import regionDailyWeather from "@/data/region-daily-weather.json";

/** One row of the gold table `gold_region_daily_weather`. */
export type RegionDay = {
  region: string;
  txn_date: string; // YYYY-MM-DD
  txn_count: number;
  revenue: number;
  temp_f: number;
  precip_in: number;
};

export type StatsResponse = {
  source: "sample" | "live";
  updatedAt: string | null; // ISO time of the last Databricks read, null for sample data
  rows: RegionDay[];
};

// Allow-list: the only views a visitor can ask for. Never build SQL from the URL.
export const VIEWS = ["region_daily_weather"] as const;
export type View = (typeof VIEWS)[number];

export function isView(value: string | null): value is View {
  return VIEWS.some((view) => view === value);
}

const SAMPLE: Record<View, RegionDay[]> = {
  region_daily_weather: regionDailyWeather,
};

// TODO (Murilo, step 5 of PORTFOLIO_DASHBOARD_PLAN.md): read the gold table from
// Databricks here and return source "live". Keep SAMPLE as the fallback.
// The token comes from a server-side environment variable: never prefix its name
// with NEXT_PUBLIC_, which would send it to the browser.
export async function loadView(view: View): Promise<StatsResponse> {
  return { source: "sample", updatedAt: null, rows: SAMPLE[view] };
}
