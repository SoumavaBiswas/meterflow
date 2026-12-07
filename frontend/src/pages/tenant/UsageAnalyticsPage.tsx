import React, { useEffect, useState } from "react";
import { apiFetch } from "../../api/client";
import { SimpleBarChart } from "../../components/Charts";
import type { TenantAnalytics } from "../../types";

export function UsageAnalyticsPage() {
  const [data, setData] = useState<TenantAnalytics | null>(null);
  const [eventType, setEventType] = useState("");
  const [startDate, setStartDate] = useState("");
  const [endDate, setEndDate] = useState("");
  const [granularity, setGranularity] = useState<"day" | "hour">("day");
  const [metric, setMetric] = useState<"event_count" | "total_quantity">("event_count");
  const [error, setError] = useState<string | null>(null);

  const loadAnalytics = () => {
    const params = new URLSearchParams({ granularity });
    if (eventType) params.set("event_type", eventType);
    if (startDate) params.set("start_date", new Date(startDate).toISOString());
    if (endDate) params.set("end_date", new Date(endDate).toISOString());

    apiFetch<TenantAnalytics>(`/api/v1/tenant/analytics?${params.toString()}`)
      .then((res) => {
        setData(res);
        setError(null);
      })
      .catch((e) => setError(e.message));
  };

  useEffect(() => {
    loadAnalytics();
  }, [eventType, startDate, endDate, granularity]);

  // Group time series by bucket (summing event_count, or showing per-unit when quantity selected)
  const chartPoints = (() => {
    if (!data) return [];
    const byBucket = new Map<string, number>();
    for (const pt of data.time_series) {
      if (metric === "event_count") {
        byBucket.set(pt.bucket, (byBucket.get(pt.bucket) || 0) + pt.event_count);
      } else {
        // When event_type filter is active, units match; otherwise aggregate per bucket
        byBucket.set(pt.bucket, (byBucket.get(pt.bucket) || 0) + pt.total_quantity);
      }
    }
    return Array.from(byBucket.entries()).map(([label, value]) => ({ label, value }));
  })();

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-2xl font-bold text-white">Usage Analytics</h1>
        <p className="text-sm text-slate-400">
          Filter usage by date range and event type. Quantities are grouped strictly by compatible units.
        </p>
      </div>

      {/* Filters */}
      <div className="grid grid-cols-1 gap-4 rounded-xl border border-slate-800 bg-slate-900/80 p-4 sm:grid-cols-2 lg:grid-cols-5">
        <div>
          <label className="block text-xs text-slate-400">Event Type</label>
          <select
            value={eventType}
            onChange={(e) => setEventType(e.target.value)}
            className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-white"
          >
            <option value="">All event types</option>
            {data?.available_event_types.map((et) => (
              <option key={et} value={et}>
                {et}
              </option>
            ))}
          </select>
        </div>

        <div>
          <label className="block text-xs text-slate-400">Start Date</label>
          <input
            type="date"
            value={startDate}
            onChange={(e) => setStartDate(e.target.value)}
            className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-white"
          />
        </div>

        <div>
          <label className="block text-xs text-slate-400">End Date</label>
          <input
            type="date"
            value={endDate}
            onChange={(e) => setEndDate(e.target.value)}
            className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-white"
          />
        </div>

        <div>
          <label className="block text-xs text-slate-400">Granularity</label>
          <select
            value={granularity}
            onChange={(e) => setGranularity(e.target.value as "day" | "hour")}
            className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-white"
          >
            <option value="day">Daily</option>
            <option value="hour">Hourly</option>
          </select>
        </div>

        <div>
          <label className="block text-xs text-slate-400">Chart Metric</label>
          <div className="mt-1 flex rounded-lg border border-slate-700 bg-slate-950 p-1">
            <button
              type="button"
              onClick={() => setMetric("event_count")}
              className={`flex-1 rounded-md py-1 text-xs font-medium ${
                metric === "event_count" ? "bg-emerald-600 text-white" : "text-slate-400"
              }`}
            >
              Event Count
            </button>
            <button
              type="button"
              onClick={() => setMetric("total_quantity")}
              className={`flex-1 rounded-md py-1 text-xs font-medium ${
                metric === "total_quantity" ? "bg-emerald-600 text-white" : "text-slate-400"
              }`}
            >
              Quantity
            </button>
          </div>
        </div>
      </div>

      {error && (
        <div className="rounded-xl border border-rose-500/30 bg-rose-500/10 p-4 text-sm text-rose-300">
          {error}
        </div>
      )}

      {/* Time-series chart */}
      <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
        <div className="flex items-center justify-between">
          <div>
            <h2 className="text-sm font-semibold text-white">
              Time-Series ({metric === "event_count" ? "Event Count" : "Total Quantity"})
            </h2>
            <p className="text-xs text-slate-400">
              {data ? `${data.total_events.toLocaleString()} matching events` : "Loading..."}
              {metric === "total_quantity" && !eventType
                ? " · Tip: select an event type to view a single unit cleanly"
                : ""}
            </p>
          </div>
        </div>
        <SimpleBarChart colorClass="bg-emerald-500" data={chartPoints} />
      </div>

      {/* Quantity aggregation grouped by compatible units */}
      <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
        <h2 className="text-sm font-semibold text-white">
          Quantity Aggregation Grouped by Compatible Units
        </h2>
        <p className="mb-4 text-xs text-slate-400">
          Event count vs total quantity broken down by unit and event type
        </p>
        <div className="overflow-x-auto">
          <table className="w-full text-left text-sm">
            <thead className="border-b border-slate-800 text-xs text-slate-400">
              <tr>
                <th className="pb-2">Unit</th>
                <th className="pb-2">Event Type</th>
                <th className="pb-2 text-right">Event Count</th>
                <th className="pb-2 text-right">Total Quantity</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/60">
              {data?.aggregations_by_unit.map((row) => (
                <tr key={`${row.unit}-${row.event_type}`}>
                  <td className="py-2.5 font-mono text-xs text-amber-300">{row.unit}</td>
                  <td className="py-2.5 font-medium text-emerald-300">{row.event_type}</td>
                  <td className="py-2.5 text-right text-slate-200">
                    {row.event_count.toLocaleString()}
                  </td>
                  <td className="py-2.5 text-right font-semibold text-white">
                    {row.total_quantity.toLocaleString(undefined, { maximumFractionDigits: 2 })}{" "}
                    <span className="text-xs font-normal text-slate-400">{row.unit}</span>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
}
