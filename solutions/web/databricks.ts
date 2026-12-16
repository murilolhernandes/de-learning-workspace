// Reads a gold table through the Databricks SQL Statement Execution API.
// Runs on the server only: the token must never reach the browser.
// Docs: https://docs.databricks.com/aws/en/dev-tools/sql-execution-tutorial
//
// Your part is the three TODOs. Check them with `make web-test`.
import type { RegionDay } from "./stats";

export type Config = { host: string; warehouseId: string; token: string };

/** What Databricks sends back. Every value in data_array is a string or null, even numbers. */
export type StatementResponse = {
  status: { state: string; error?: { message?: string } };
  result?: { data_array?: (string | null)[][] };
};

// TODO 1: write the SQL for the region chart.
// Read workspace.retail.gold_region_daily_weather and name the columns in this order
// (no SELECT *, because toRegionDays depends on the order):
//   region, txn_date, txn_count, revenue, temp_f, precip_in
// Sort by date, then region.
export const REGION_DAILY_SQL = `
  SELECT region, txn_date, txn_count, revenue, temp_f, precip_in
  FROM workspace.retail.gold_region_daily_weather
  ORDER BY txn_date, region
`;

// TODO 2: describe the HTTP request. This function sends nothing; it returns the pieces for fetch().
//   url:     https://<host>/api/2.0/sql/statements
//   method:  POST
//   headers: Authorization ("Bearer <token>") and Content-Type ("application/json")
//   body:    JSON text with
//              warehouse_id
//              statement
//              wait_timeout: "50s"          (a sleeping warehouse needs time to start)
//              on_wait_timeout: "CANCEL"    (give up after that, don't keep running)
export function buildRequest(config: Config, statement: string): { url: string; init: RequestInit } {
  return {
    url: `https://${config.host}/api/2.0/sql/statements`,
    init: {
      method: "POST",
      headers: { Authorization: `Bearer ${config.token}`, "Content-Type": "application/json" },
      body: JSON.stringify({
        warehouse_id: config.warehouseId,
        statement,
        wait_timeout: "50s",
        on_wait_timeout: "CANCEL",
      }),
    },
  };
}

// TODO 3: turn the response into typed rows.
//   - If status.state is not "SUCCEEDED", throw an Error that includes the state.
//   - Turn each array in result.data_array into a RegionDay object.
//   - txn_count, revenue, temp_f and precip_in must be numbers, not strings.
export function toRegionDays(response: StatementResponse): RegionDay[] {
  const { state, error } = response.status;
  if (state !== "SUCCEEDED") throw new Error(`Query ${state}: ${error?.message ?? "no details"}`);
  return (response.result?.data_array ?? []).map(
    ([region, txn_date, txn_count, revenue, temp_f, precip_in]) => ({
      region: String(region),
      txn_date: String(txn_date),
      txn_count: Number(txn_count),
      revenue: Number(revenue),
      temp_f: Number(temp_f),
      precip_in: Number(precip_in),
    }),
  );
}

// ---- Given: no changes needed below ----

/** Settings from environment variables, or null when they are not all set. */
export function readConfig(): Config | null {
  const host = process.env.DATABRICKS_HOST?.trim().replace(/^https?:\/\//, "").replace(/\/.*$/, "");
  const warehouseId = process.env.DATABRICKS_WAREHOUSE_ID?.trim();
  const token = process.env.DATABRICKS_TOKEN?.trim();
  return host && warehouseId && token ? { host, warehouseId, token } : null;
}

export async function fetchRegionDays(config: Config): Promise<RegionDay[]> {
  const { url, init } = buildRequest(config, REGION_DAILY_SQL);
  const response = await fetch(url, { ...init, signal: AbortSignal.timeout(58_000) });
  if (!response.ok) throw new Error(`Databricks answered with HTTP ${response.status}`);
  return toRegionDays(await response.json());
}
