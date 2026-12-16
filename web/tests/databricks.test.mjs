// Run with `make web-test`. Nothing here contacts Databricks.
import assert from "node:assert/strict";
import { test } from "node:test";
import { buildRequest, REGION_DAILY_SQL, toRegionDays } from "../lib/databricks.ts";

const config = { host: "example.cloud.databricks.com", warehouseId: "abc123", token: "not-a-real-token" };
const COLUMNS = ["region", "txn_date", "txn_count", "revenue", "temp_f", "precip_in"];

test("TODO 1: the SQL reads the gold table, with named columns in order", () => {
  const sql = REGION_DAILY_SQL.toLowerCase().replace(/\s+/g, " ");
  assert.match(sql, /from workspace\.retail\.gold_region_daily_weather/, "read the gold table by its full name");
  const selected = sql.match(/select (.*?) from /)?.[1].split(",").map((column) => column.trim());
  assert.deepEqual(selected, COLUMNS, "select these six columns, in this order");
  assert.match(sql, /order by txn_date( asc)?, region/, "sort by date, then region");
});

test("TODO 2: the request has the right address, method and headers", () => {
  const { url, init } = buildRequest(config, "SELECT 1");
  assert.equal(url, "https://example.cloud.databricks.com/api/2.0/sql/statements");
  assert.equal(init.method, "POST");
  const headers = new Headers(init.headers);
  assert.equal(headers.get("authorization"), "Bearer not-a-real-token");
  assert.equal(headers.get("content-type"), "application/json");
});

test("TODO 2: the body is JSON text with the four settings", () => {
  const { init } = buildRequest(config, "SELECT 1");
  assert.equal(typeof init.body, "string", "fetch needs text here: use JSON.stringify");
  assert.deepEqual(JSON.parse(init.body), {
    warehouse_id: "abc123",
    statement: "SELECT 1",
    wait_timeout: "50s",
    on_wait_timeout: "CANCEL",
  });
});

test("TODO 3: rows become objects with real numbers", () => {
  const rows = toRegionDays({
    status: { state: "SUCCEEDED" },
    result: { data_array: [["South", "2025-03-15", "437", "19371.86", "63.2", "0.0"]] },
  });
  assert.deepEqual(rows, [
    { region: "South", txn_date: "2025-03-15", txn_count: 437, revenue: 19371.86, temp_f: 63.2, precip_in: 0 },
  ]);
});

test("TODO 3: a failed or cancelled query throws, so the site can fall back", () => {
  for (const state of ["FAILED", "CANCELED"]) {
    assert.throws(() => toRegionDays({ status: { state } }), new RegExp(state), "put the state in the error message");
  }
});
