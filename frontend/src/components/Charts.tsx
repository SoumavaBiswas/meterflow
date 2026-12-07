import React from "react";

interface BarChartPoint {
  label: string;
  value: number;
  secondaryLabel?: string;
}

export function SimpleBarChart({
  data,
  colorClass = "bg-indigo-500",
  valueFormatter = (v: number) => v.toLocaleString(),
  emptyText = "No data in selected range",
}: {
  data: BarChartPoint[];
  colorClass?: string;
  valueFormatter?: (v: number) => string;
  emptyText?: string;
}) {
  if (!data.length) {
    return (
      <div className="flex h-44 items-center justify-center rounded-lg border border-dashed border-slate-800 text-sm text-slate-500">
        {emptyText}
      </div>
    );
  }

  const maxVal = Math.max(...data.map((d) => d.value), 1);

  return (
    <div className="flex h-48 items-end gap-2 pt-4">
      {data.map((item, idx) => {
        const pct = Math.max((item.value / maxVal) * 100, item.value > 0 ? 6 : 1);
        return (
          <div
            key={`${item.label}-${idx}`}
            className="group relative flex flex-1 flex-col items-center justify-end h-full"
          >
            <div className="pointer-events-none absolute -top-6 hidden rounded bg-slate-800 px-2 py-0.5 text-[11px] font-medium text-white shadow group-hover:block whitespace-nowrap z-10">
              {item.label}: {valueFormatter(item.value)}
            </div>
            <div className="flex w-full flex-1 items-end justify-center">
              <div
                style={{ height: `${pct}%` }}
                className={`w-full max-w-[36px] rounded-t-md transition-all ${colorClass} opacity-85 group-hover:opacity-100`}
              />
            </div>
            <span className="mt-2 truncate max-w-full text-[10px] text-slate-400">
              {item.label.slice(-5)}
            </span>
          </div>
        );
      })}
    </div>
  );
}

export function HorizontalDistribution({
  items,
  barColor = "bg-emerald-500",
}: {
  items: Array<{ label: string; value: number; meta?: string }>;
  barColor?: string;
}) {
  if (!items.length) {
    return <p className="text-sm text-slate-500">No distribution data yet.</p>;
  }
  const maxVal = Math.max(...items.map((i) => i.value), 1);

  return (
    <div className="space-y-3">
      {items.map((item) => (
        <div key={item.label} className="space-y-1">
          <div className="flex items-center justify-between text-xs">
            <span className="font-medium text-slate-200">{item.label}</span>
            <span className="text-slate-400">
              {item.meta ? `${item.meta} · ` : ""}
              {item.value.toLocaleString()}
            </span>
          </div>
          <div className="h-2 w-full overflow-hidden rounded-full bg-slate-800">
            <div
              className={`h-full rounded-full ${barColor}`}
              style={{ width: `${Math.max((item.value / maxVal) * 100, 3)}%` }}
            />
          </div>
        </div>
      ))}
    </div>
  );
}
