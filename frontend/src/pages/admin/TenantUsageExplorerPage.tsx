import React, { useEffect, useState } from "react";
import { apiFetch } from "../../api/client";
import { SimpleBarChart } from "../../components/Charts";
import type { TenantAnalytics, TenantSummary } from "../../types";

export function TenantUsageExplorerPage() {
  const [tenants, setTenants] = useState<TenantSummary[]>([]);
  const [selectedTenantId, setSelectedTenantId] = useState("");
  const [eventType, setEventType] = useState("");
  const [analytics, setAnalytics] = useState<TenantAnalytics | null>(null);

  useEffect(() => {
    apiFetch<TenantSummary[]>("/api/v1/admin/tenants").then((list) => {
      setTenants(list);
      if (list.length > 0) setSelectedTenantId(list[0].id);
    });
  }, []);

  useEffect(() => {
    if (!selectedTenantId) return;
    const params = new URLSearchParams();
    if (eventType) params.set("event_type", eventType);
    apiFetch<TenantAnalytics>(
      `/api/v1/admin/tenants/${selectedTenantId}/usage?${params.toString()}`
    ).then(setAnalytics);
  }, [selectedTenantId, eventType]);

  const chartPoints = (() => {
    if (!analytics) return [];
    const byBucket = new Map<string, number>();
    for (const pt of analytics.time_series) {
      byBucket.set(pt.bucket, (byBucket.get(pt.bucket) || 0) + pt.event_count);
    }
    return Array.from(byBucket.entries()).map(([label, value]) => ({ label, value }));
  })();

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-2xl font-bold text-white">Tenant Usage Explorer</h1>
        <p className="text-sm text-slate-400">
          Inspect per-tenant metering consumption. Every cross-tenant inspection is logged to the admin audit trail.
        </p>
      </div>

      <div className="grid grid-cols-1 gap-4 rounded-xl border border-slate-800 bg-slate-900/80 p-4 sm:grid-cols-2">
        <div>
          <label className="block text-xs text-slate-400">Select Tenant</label>
          <select
            value={selectedTenantId}
            onChange={(e) => {
              setEventType("");
              setSelectedTenantId(e.target.value);
            }}
            className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-white"
          >
            {tenants.map((t) => (
              <option key={t.id} value={t.id}>
                {t.name} ({t.slug}) · {t.plan}
              </option>
            ))}
          </select>
        </div>

        <div>
          <label className="block text-xs text-slate-400">Filter by Event Type</label>
          <select
            value={eventType}
            onChange={(e) => setEventType(e.target.value)}
            className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-white"
          >
            <option value="">All event types</option>
            {analytics?.available_event_types.map((et) => (
              <option key={et} value={et}>
                {et}
              </option>
            ))}
          </select>
        </div>
      </div>

      <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
        <h2 className="text-sm font-semibold text-white">
          Tenant Event Volume ({analytics?.total_events.toLocaleString() ?? 0} events)
        </h2>
        <SimpleBarChart colorClass="bg-indigo-500" data={chartPoints} />
      </div>

      <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
        <h2 className="mb-3 text-sm font-semibold text-white">
          Unit-Compatible Quantity Breakdown
        </h2>
        <div className="overflow-x-auto">
          <table className="w-full text-left text-sm">
            <thead className="border-b border-slate-800 text-xs text-slate-400">
              <tr>
                <th className="pb-2">Event Type</th>
                <th className="pb-2">Unit</th>
                <th className="pb-2 text-right">Event Count</th>
                <th className="pb-2 text-right">Total Quantity</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/60">
              {analytics?.aggregations_by_unit.map((row) => (
                <tr key={`${row.event_type}-${row.unit}`}>
                  <td className="py-2.5 text-indigo-300">{row.event_type}</td>
                  <td className="py-2.5 font-mono text-xs text-amber-300">{row.unit}</td>
                  <td className="py-2.5 text-right text-slate-200">
                    {row.event_count.toLocaleString()}
                  </td>
                  <td className="py-2.5 text-right font-semibold text-white">
                    {row.total_quantity.toLocaleString(undefined, { maximumFractionDigits: 2 })}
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
