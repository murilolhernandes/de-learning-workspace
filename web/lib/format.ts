export const number = (value: number) => value.toLocaleString("en-US");

export const money = (value: number, compact = false) =>
  value.toLocaleString("en-US", {
    style: "currency",
    currency: "USD",
    notation: compact ? "compact" : "standard",
    minimumFractionDigits: 0,
    maximumFractionDigits: compact ? 2 : 0,
  });

/** "2025-03-15" -> "Mar 15". Read as UTC, so the day never shifts with the visitor's time zone. */
export const dateLabel = (date: string, withYear = false) =>
  new Date(date).toLocaleDateString("en-US", {
    month: "short",
    day: "numeric",
    year: withYear ? "numeric" : undefined,
    timeZone: "UTC",
  });
