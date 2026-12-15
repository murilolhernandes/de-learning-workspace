"use client";

import { useMemo, useState } from "react";
import type { RegionDay } from "@/lib/stats";
import { CHART_HEIGHT, MARGIN, scale, stepIndex, ticks, useWidth } from "@/lib/chart";
import { dateLabel, money } from "@/lib/format";
import { Legend, RevenueAxis, seriesColor, Tooltip } from "./ChartParts";

const HOVER_RADIUS = 24;

export default function WeatherChart({ rows, regions }: { rows: RegionDay[]; regions: string[] }) {
  const [ref, width] = useWidth();
  const [active, setActive] = useState<number | null>(null);
  // Coldest first, so the arrow keys move from left to right.
  const points = useMemo(() => [...rows].sort((a, b) => a.temp_f - b.temp_f), [rows]);

  const shown = regions.filter((region) => points.some((point) => point.region === region));
  const yTicks = ticks(0, Math.max(...points.map((point) => point.revenue)));
  const xTicks = ticks(points[0].temp_f, points[points.length - 1].temp_f);
  const bottom = CHART_HEIGHT - MARGIN.bottom;
  const x = scale(
    [xTicks[0], xTicks[xTicks.length - 1]],
    [MARGIN.left + 4, width - MARGIN.right - 4],
  );
  const y = scale([0, yTicks[yTicks.length - 1]], [bottom, MARGIN.top]);
  const point = active === null ? undefined : points[active];

  return (
    <figure className="card">
      <figcaption>
        <h3>Daily revenue and temperature</h3>
        <p>Each dot is one day in one region</p>
      </figcaption>
      <Legend regions={regions} shown={shown} />
      <div className="plot" ref={ref}>
        {width > 0 && (
          <svg
            width={width}
            height={CHART_HEIGHT}
            role="img"
            aria-label="Scatter chart of daily revenue against temperature for each region. Use the left and right arrow keys to read each day."
            tabIndex={0}
            onPointerMove={(event) => {
              const box = event.currentTarget.getBoundingClientRect();
              const px = event.clientX - box.left;
              const py = event.clientY - box.top;
              let nearest: number | null = null;
              let best = HOVER_RADIUS;
              points.forEach((item, i) => {
                const distance = Math.hypot(x(item.temp_f) - px, y(item.revenue) - py);
                if (distance < best) {
                  best = distance;
                  nearest = i;
                }
              });
              setActive(nearest);
            }}
            onPointerLeave={() => setActive(null)}
            onBlur={() => setActive(null)}
            onKeyDown={(event) => {
              const next = stepIndex(event.key, active, points.length);
              if (next === undefined) return;
              event.preventDefault();
              setActive(next);
            }}
          >
            <RevenueAxis values={yTicks} y={y} width={width} />
            {xTicks.map((value) => (
              <text key={value} x={x(value)} y={bottom + 18} textAnchor="middle">
                {value}°
              </text>
            ))}
            <text x={(MARGIN.left + width - MARGIN.right) / 2} y={CHART_HEIGHT - 6} textAnchor="middle">
              Average temperature (°F)
            </text>
            {points.map((item) => (
              <circle
                key={item.region + item.txn_date}
                className="dot"
                cx={x(item.temp_f)}
                cy={y(item.revenue)}
                r={4}
                fill={seriesColor(regions, item.region)}
              />
            ))}
            {point && (
              <circle
                className="dot"
                cx={x(point.temp_f)}
                cy={y(point.revenue)}
                r={7}
                fill={seriesColor(regions, point.region)}
              />
            )}
          </svg>
        )}
        {point && (
          <Tooltip x={x(point.temp_f)} width={width}>
            <p>
              {point.region}, {dateLabel(point.txn_date)}
            </p>
            <p>
              <strong>{money(point.revenue)}</strong> revenue
            </p>
            <p>
              <strong>{point.temp_f.toFixed(1)}°F</strong>, {point.precip_in.toFixed(2)} in of rain
            </p>
          </Tooltip>
        )}
      </div>
    </figure>
  );
}
