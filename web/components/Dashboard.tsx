"use client";

import { useEffect, useMemo, useState } from "react";
import type { RegionDay, StatsResponse } from "@/lib/stats";
import { dateLabel, money, number } from "@/lib/format";
import RevenueChart from "./RevenueChart";
import WeatherChart from "./WeatherChart";

const PERIODS = [
  { label: "All dates", days: Infinity },
  { label: "Last 90 days", days: 90 },
  { label: "Last 30 days", days: 30 },
];

const DAY_MS = 86_400_000;

export default function Dashboard() {
  const [stats, setStats] = useState<StatsResponse | null>(null);
  const [failed, setFailed] = useState(false);
  const [attempt, setAttempt] = useState(0);
  const [days, setDays] = useState(Infinity);
  const [region, setRegion] = useState("All");

  useEffect(() => {
    const controller = new AbortController();
    fetch("/api/stats?view=region_daily_weather", { signal: controller.signal })
      .then((response) => {
        if (!response.ok) throw new Error(`Stats request failed: ${response.status}`);
        return response.json();
      })
      .then(setStats)
      .catch(() => {
        if (!controller.signal.aborted) setFailed(true);
      });
    return () => controller.abort();
  }, [attempt]);

  // Fixed order, so a region keeps its color whatever the filters say.
  const regions = useMemo(
    () => [...new Set(stats?.rows.map((row) => row.region))].sort(),
    [stats],
  );

  const rows = useMemo(() => {
    const all = stats?.rows ?? [];
    const latest = Math.max(...all.map((row) => Date.parse(row.txn_date)));
    return all.filter(
      (row) =>
        (region === "All" || row.region === region) &&
        latest - Date.parse(row.txn_date) < days * DAY_MS,
    );
  }, [stats, days, region]);

  if (failed) {
    return (
      <div className="message" role="alert">
        <p>The sales data didn&rsquo;t load.</p>
        <button
          className="button"
          onClick={() => {
            setFailed(false);
            setAttempt(attempt + 1);
          }}
        >
          Try again
        </button>
      </div>
    );
  }
  if (!stats) return <p className="message">Loading sales data&hellip;</p>;
  if (stats.rows.length === 0) return <p className="message">There is no sales data yet.</p>;

  const revenue = rows.reduce((sum, row) => sum + row.revenue, 0);
  const transactions = rows.reduce((sum, row) => sum + row.txn_count, 0);
  const dates = rows.map((row) => row.txn_date).sort();

  return (
    <>
      <p className="source">
        {stats.source === "live" ? (
          <>
            <strong>Live from Databricks.</strong>{" "}
            {stats.updatedAt && `Last updated ${new Date(stats.updatedAt).toLocaleString()}.`}
          </>
        ) : (
          <>
            <strong>Sample data.</strong> A saved snapshot of the same tables, shown when the live
            Databricks connection is off.
          </>
        )}
      </p>

      <div className="filters">
        <label>
          Dates
          <select value={days} onChange={(event) => setDays(Number(event.target.value))}>
            {PERIODS.map((period) => (
              <option key={period.label} value={period.days}>
                {period.label}
              </option>
            ))}
          </select>
        </label>
        <label>
          Region
          <select value={region} onChange={(event) => setRegion(event.target.value)}>
            {["All", ...regions].map((name) => (
              <option key={name} value={name}>
                {name === "All" ? "All regions" : name}
              </option>
            ))}
          </select>
        </label>
        <p className="range">
          {dateLabel(dates[0], true)} to {dateLabel(dates[dates.length - 1], true)}
        </p>
      </div>

      <dl className="tiles">
        <Tile label="Revenue" value={money(revenue, true)} />
        <Tile label="Transactions" value={number(transactions)} />
        <Tile label="Average sale" value={`$${(revenue / transactions).toFixed(2)}`} />
      </dl>

      <div className="charts">
        <RevenueChart rows={rows} regions={regions} />
        <WeatherChart rows={rows} regions={regions} />
      </div>

      <DataTable rows={rows} />
    </>
  );
}

function Tile({ label, value }: { label: string; value: string }) {
  return (
    <div>
      <dt>{label}</dt>
      <dd>{value}</dd>
    </div>
  );
}

function DataTable({ rows }: { rows: RegionDay[] }) {
  return (
    <details className="data-table">
      <summary>View the data as a table ({number(rows.length)} rows)</summary>
      <div className="scroll" tabIndex={0} role="region" aria-label="Daily sales and weather">
        <table>
          <thead>
            <tr>
              <th>Date</th>
              <th>Region</th>
              <th className="num">Transactions</th>
              <th className="num">Revenue</th>
              <th className="num">Temp (°F)</th>
              <th className="num">Rain (in)</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((row) => (
              <tr key={row.region + row.txn_date}>
                <td>{row.txn_date}</td>
                <td>{row.region}</td>
                <td className="num">{number(row.txn_count)}</td>
                <td className="num">{money(row.revenue)}</td>
                <td className="num">{row.temp_f.toFixed(1)}</td>
                <td className="num">{row.precip_in.toFixed(2)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </details>
  );
}
