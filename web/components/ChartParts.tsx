import type { ReactNode } from "react";
import { MARGIN } from "@/lib/chart";
import { money } from "@/lib/format";

export const seriesColor = (regions: string[], region: string) =>
  `var(--series-${regions.indexOf(region) + 1})`;

export function Legend({ regions, shown }: { regions: string[]; shown: string[] }) {
  if (shown.length < 2) return <p className="legend">{shown[0]}</p>;
  return (
    <ul className="legend">
      {shown.map((region) => (
        <li key={region}>
          <i style={{ background: seriesColor(regions, region) }} />
          {region}
        </li>
      ))}
    </ul>
  );
}

export function RevenueAxis({
  values,
  y,
  width,
}: {
  values: number[];
  y: (value: number) => number;
  width: number;
}) {
  return values.map((value) => (
    <g key={value}>
      <line
        x1={MARGIN.left}
        x2={width - MARGIN.right}
        y1={y(value)}
        y2={y(value)}
        className={value === 0 ? "baseline" : "grid"}
      />
      <text x={MARGIN.left - 8} y={y(value)} dy="0.32em" textAnchor="end">
        {money(value, true)}
      </text>
    </g>
  ));
}

export function Tooltip({ x, width, children }: { x: number; width: number; children: ReactNode }) {
  const onLeft = x > width / 2;
  return (
    <div
      className="tooltip"
      role="status"
      style={onLeft ? { right: width - x + 12 } : { left: x + 12 }}
    >
      {children}
    </div>
  );
}
