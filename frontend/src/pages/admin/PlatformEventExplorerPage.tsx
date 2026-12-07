import React, { useEffect, useState } from "react";
import { apiFetch } from "../../api/client";
import type { PaginatedEvents, TenantSummary, UsageEvent } from "../../types";

export function PlatformEventExplorerPage() {
  const [tenants, setTenants] = useState<TenantSummary[]>([]);
  const [tenantId, setTenantId] = useState("");
  const [eventType, setEventType] = useState("");
  const [page, setPage] = useState(1);
  const [data, setData] = useState<PaginatedEvents | null>(null);
  const [selected, setSelected] = useState<UsageEvent | null>(null);

  useEffect(() => {
    apiFetch<TenantSummary[]>("/api/v1/admin/tenants").then(setTenants);
  }, []);

  useEffect(() => {
    const params = new URLSearchParams({ page: String(page), page_size: "15" });
    if (tenantId) params.set("tenant_id", tenantId);
    if (eventType.trim()) params.set("event_type", eventType.trim());
    apiFetch<PaginatedEvents>(`/api/v1/admin/events?${params.toString()}`).then(setData);
  }, [tenantId, eventType, page]);

  const totalPages = data ? Math.max(1, Math.ceil(data.total / data.page_size)) : 1;

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-2xl font-bold text-white">Platform Event Explorer</h1>
        <p className="text-sm text-slate-400">
          Audited cross-tenant event stream inspector.
        </p>
      </div>

      <div className="grid grid-cols-1 gap-4 rounded-xl border border-slate-800 bg-slate-900/80 p-4 sm:grid-cols-2">
        <div>
          <label className="block text-xs text-slate-400">Filter by Tenant</label>
          <select
            value={tenantId}
            onChange={(e) => {
              setPage(1);
              setTenantId(e.target.value);
            }}
            className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-white"
          >
            <option value="">All tenants</option>
            {tenants.map((t) => (
              <option key={t.id} value={t.id}>
                {t.name} ({t.slug})
              </option>
            ))}
          </select>
        </div>
        <div>
          <label className="block text-xs text-slate-400">Filter by Event Type</label>
          <input
            type="text"
            value={eventType}
            onChange={(e) => {
              setPage(1);
              setEventType(e.target.value);
            }}
            placeholder="e.g. llm.tokens"
            className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-white"
          />
        </div>
      </div>

      <div className="grid grid-cols-1 gap-6 lg:grid-cols-3">
        <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5 lg:col-span-2">
          <div className="overflow-x-auto">
            <table className="w-full text-left text-xs">
              <thead className="border-b border-slate-800 text-slate-400">
                <tr>
                  <th className="pb-2">Tenant</th>
                  <th className="pb-2">Event ID</th>
                  <th className="pb-2">Type</th>
                  <th className="pb-2">Qty</th>
                  <th className="pb-2">Occurred</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/60">
                {data?.items.map((ev) => (
                  <tr
                    key={ev.id}
                    onClick={() => setSelected(ev)}
                    className={`cursor-pointer hover:bg-slate-800/50 ${
                      selected?.id === ev.id ? "bg-indigo-950/30" : ""
                    }`}
                  >
                    <td className="py-2.5 font-medium text-white">{ev.tenant_name}</td>
                    <td className="py-2.5 font-mono text-slate-300">{ev.event_id}</td>
                    <td className="py-2.5 text-indigo-300">{ev.event_type}</td>
                    <td className="py-2.5 text-slate-200">
                      {ev.quantity} {ev.unit}
                    </td>
                    <td className="py-2.5 text-slate-400">
                      {new Date(ev.occurred_at).toLocaleString()}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <div className="mt-4 flex items-center justify-between text-xs text-slate-400">
            <span>
              Page {page} of {totalPages} ({data?.total ?? 0} total)
            </span>
            <div className="flex gap-2">
              <button
                disabled={page <= 1}
                onClick={() => setPage((p) => p - 1)}
                className="rounded border border-slate-700 px-3 py-1 disabled:opacity-40"
              >
                Previous
              </button>
              <button
                disabled={page >= totalPages}
                onClick={() => setPage((p) => p + 1)}
                className="rounded border border-slate-700 px-3 py-1 disabled:opacity-40"
              >
                Next
              </button>
            </div>
          </div>
        </div>

        <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
          <h2 className="text-sm font-semibold text-white">Event Payload</h2>
          {!selected ? (
            <p className="mt-3 text-xs text-slate-500">Select an event to inspect details.</p>
          ) : (
            <div className="mt-3 space-y-2 text-xs">
              <div className="text-slate-400">Tenant: {selected.tenant_name}</div>
              <div className="font-mono text-white">{selected.event_id}</div>
              <div className="text-slate-400">Occurred: {selected.occurred_at}</div>
              <div className="text-slate-400">Ingested: {selected.ingested_at}</div>
              <div className="text-slate-400">Persisted: {selected.persisted_at}</div>
              <pre className="mt-2 overflow-x-auto rounded-lg border border-slate-800 bg-slate-950 p-3 text-[11px] text-indigo-200">
                {JSON.stringify(selected.attributes, null, 2)}
              </pre>
            </div>
          )}
        </div>
      </div>
    </div>
  );
}
