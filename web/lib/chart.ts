import { useEffect, useRef, useState } from "react";

export const CHART_HEIGHT = 300;
export const MARGIN = { top: 12, right: 16, bottom: 44, left: 48 };

/** Tracks an element's width, so charts redraw at true size instead of scaling their text. */
export function useWidth() {
  const ref = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(0);
  useEffect(() => {
    if (!ref.current) return;
    const observer = new ResizeObserver(([entry]) => setWidth(entry.contentRect.width));
    observer.observe(ref.current);
    return () => observer.disconnect();
  }, []);
  return [ref, width] as const;
}

export const scale =
  (domain: [number, number], range: [number, number]) => (value: number) =>
    range[0] + ((value - domain[0]) / (domain[1] - domain[0] || 1)) * (range[1] - range[0]);

/** About `count` round tick values covering min to max. */
export function ticks(min: number, max: number, count = 4) {
  const rough = (max - min || 1) / count;
  const power = 10 ** Math.floor(Math.log10(rough));
  const step = [1, 2, 5, 10].map((m) => m * power).find((s) => s >= rough) ?? rough;
  const first = Math.floor(min / step);
  const last = Math.ceil(max / step);
  return Array.from({ length: last - first + 1 }, (_, i) => (first + i) * step);
}

/** Arrow keys move the highlighted point, like hovering does. */
export function stepIndex(key: string, current: number | null, length: number) {
  if (key === "ArrowRight") return Math.min((current ?? -1) + 1, length - 1);
  if (key === "ArrowLeft") return Math.max((current ?? length) - 1, 0);
  if (key === "Escape") return null;
  return undefined;
}
