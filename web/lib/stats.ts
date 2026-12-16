import regionDailyWeather from "@/data/region-daily-weather.json";
import { fetchRegionDays, readConfig, type Config } from "./databricks";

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
  updatedAt: string | null; // ISO time of the Databricks read, null for sample data
  rows: RegionDay[];
};

// Allow-list: the only views a visitor can ask for. Never build SQL from the URL.
export const VIEWS = ["region_daily_weather"] as const;
export type View = (typeof VIEWS)[number];

export function isView(value: string | null): value is View {
  return VIEWS.some((view) => view === value);
}

const SOURCES: Record<View, { live: (config: Config) => Promise<RegionDay[]>; sample: RegionDay[] }> = {
  region_daily_weather: { live: fetchRegionDays, sample: regionDailyWeather },
};

/** Live rows when Databricks is set up and answers, otherwise the saved snapshot. */
export async function loadView(view: View): Promise<StatsResponse> {
  const { live, sample } = SOURCES[view];
  const config = readConfig();
  if (config) {
    try {
      return { source: "live", updatedAt: new Date().toISOString(), rows: await live(config) };
    } catch (error) {
      console.error("Databricks read failed, using the snapshot:", (error as Error).message);
    }
  }
  return { source: "sample", updatedAt: null, rows: sample };
}
