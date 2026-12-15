"use client";

import { useMemo, useState } from "react";
import type { RegionDay } from "@/lib/stats";
import { CHART_HEIGHT, MARGIN, scale, stepIndex, ticks, useWidth } from "@/lib/chart";
import { dateLabel, money } from "@/lib/format";
import { Legend, RevenueAxis, seriesColor, Tooltip } from "./ChartParts";

type Week = { start: string; average: Record<string, number> };

const MIN_DAYS = 4;

/** Average per day, not a weekly total. Skips weeks with only a few days, which would look like a jump or a drop. */
function averageByWeek(rows: RegionDay[]): Week[] {
  const weeks = new Map<string, Record<string, number[]>>();
  for (const row of rows) {
    const date = new Date(row.txn_date);
    date.setUTCDate(date.getUTCDate() - ((date.getUTCDay() + 6) % 7)); // back to Monday
    const start = date.toISOString().slice(0, 10);
    const week = weeks.get(start) ?? {};
    (week[row.region] ??= []).push(row.revenue);
    weeks.set(start, week);
  }
  const all = [...weeks];
  const full = all.filter(([, week]) =>
    Object.values(week).every((values) => values.length >= MIN_DAYS),
  );
  return (full.length > 0 ? full : all)
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([start, week]) => ({
      start,
      average: Object.fromEntries(
        Object.entries(week).map(([region, values]) => [
          region,
          values.reduce((sum, value) => sum + value, 0) / values.length,
        ]),
      ),
    }));
}

export default function RevenueChart({ rows, regions }: { rows: RegionDay[]; regions: string[] }) {
  const [ref, width] = useWidth();
  const [active, setActive] = useState<number | null>(null);
  const weeks = useMemo(() => averageByWeek(rows), [rows]);

  const shown = regions.filter((region) => weeks.some((week) => region in week.average));
  const yTicks = ticks(0, Math.max(...weeks.flatMap((week) => Object.values(week.average))));
  const bottom = CHART_HEIGHT - MARGIN.bottom;
  const x = scale([0, weeks.length - 1], [MARGIN.left + 4, width - MARGIN.right - 4]);
  const y = scale([0, yTicks[yTicks.length - 1]], [bottom, MARGIN.top]);
  const labelEvery = Math.ceil(weeks.length / Math.max(2, Math.floor(width / 90)));
  const week = active === null ? undefined : weeks[active];

  return (
    <figure className="card">
      <figcaption>
        <h3>Average daily revenue</h3>
        <p>For each week, by region</p>
      </figcaption>
      <Legend regions={regions} shown={shown} />
      <div className="plot" ref={ref}>
        {width > 0 && (
          <svg
            width={width}
            height={CHART_HEIGHT}
            role="img"
            aria-label="Line chart of average daily revenue per week for each region. Use the left and right arrow keys to read each week."
            tabIndex={0}
            onPointerMove={(event) => {
              const pointer = event.clientX - event.currentTarget.getBoundingClientRect().left;
              const step = weeks.length > 1 ? x(1) - x(0) : 1;
              const index = Math.round((pointer - x(0)) / step);
              setActive(Math.min(Math.max(index, 0), weeks.length - 1));
            }}
            onPointerLeave={() => setActive(null)}
            onBlur={() => setActive(null)}
            onKeyDown={(event) => {
              const next = stepIndex(event.key, active, weeks.length);
              if (next === undefined) return;
              event.preventDefault();
              setActive(next);
            }}
          >
            <RevenueAxis values={yTicks} y={y} width={width} />
            {weeks.map(
              (item, i) =>
                i % labelEvery === 0 && (
                  <text
                    key={item.start}
                    x={x(i)}
                    y={bottom + 18}
                    textAnchor={i === 0 ? "start" : i === weeks.length - 1 ? "end" : "middle"}
                  >
                    {dateLabel(item.start)}
                  </text>
                ),
            )}
            {week && active !== null && (
              <line x1={x(active)} x2={x(active)} y1={MARGIN.top} y2={bottom} className="crosshair" />
            )}
            {shown.map((region) => (
              <polyline
                key={region}
                className="series"
                stroke={seriesColor(regions, region)}
                points={weeks
                  .map((item, i) => (region in item.average ? `${x(i)},${y(item.average[region])}` : ""))
                  .join(" ")}
              />
            ))}
            {week &&
              active !== null &&
              shown.map(
                (region) =>
                  region in week.average && (
                    <circle
                      key={region}
                      className="dot"
                      cx={x(active)}
                      cy={y(week.average[region])}
                      r={5}
                      fill={seriesColor(regions, region)}
                    />
                  ),
              )}
          </svg>
        )}
        {week && active !== null && (
          <Tooltip x={x(active)} width={width}>
            <p>Week of {dateLabel(week.start)}</p>
            {shown.map(
              (region) =>
                region in week.average && (
                  <p key={region}>
                    <i style={{ background: seriesColor(regions, region) }} />
                    <strong>{money(week.average[region])}</strong> {region}
                  </p>
                ),
            )}
          </Tooltip>
        )}
      </div>
    </figure>
  );
}
