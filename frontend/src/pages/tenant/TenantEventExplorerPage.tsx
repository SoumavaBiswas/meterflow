import React, { useEffect, useState } from "react";
import { apiFetch } from "../../api/client";
import type { PaginatedEvents, UsageEvent } from "../../types";

export function TenantEventExplorerPage() {
  const [data, setData] = useState<PaginatedEvents | null>(null);
  const [page, setPage] = useState(1);
  const [eventType, setEventType] = useState("");
  const [startDate, setStartDate] = useState("");
  const [endDate, setEndDate] = useState("");
  const [selected, setSelected] = useState<UsageEvent | null>(null);

  useEffect(() => {
    const params = new URLSearchParams({ page: String(page), page_size: "15" });
    if (eventType) params.set("event_type", eventType.trim());
    if (startDate) params.set("start_date", new Date(startDate).toISOString());
    if (endDate) params.set("end_date", new Date(endDate).toISOString());

    apiFetch<PaginatedEvents>(`/api/v1/tenant/events?${params.toString()}`).then(setData);
  }, [page, eventType, startDate, endDate]);

  const totalPages = data ? Math.max(1, Math.ceil(data.total / data.page_size)) : 1;

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-2xl font-bold text-white">Event Explorer</h1>
        <p className="text-sm text-slate-400">
          Inspect persisted events, custom attributes, and occurrence vs ingestion timestamps.
        </p>
      </div>

      {/* Filters */}
      <div className="grid grid-cols-1 gap-4 rounded-xl border border-slate-800 bg-slate-900/80 p-4 sm:grid-cols-3">
        <div>
          <label className="block text-xs text-slate-400">Event Type</label>
          <input
            type="text"
            value={eventType}
            onChange={(e) => {
              setPage(1);
              setEventType(e.target.value);
            }}
            placeholder="e.g. api.request"
            className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-white"
          />
        </div>
        <div>
          <label className="block text-xs text-slate-400">Start Time</label>
          <input
            type="datetime-local"
            value={startDate}
            onChange={(e) => {
              setPage(1);
              setStartDate(e.target.value);
            }}
            className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-white"
          />
        </div>
        <div>
          <label className="block text-xs text-slate-400">End Time</label>
          <input
            type="datetime-local"
            value={endDate}
            onChange={(e) => {
              setPage(1);
              setEndDate(e.target.value);
            }}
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
                  <th className="pb-2">Event ID</th>
                  <th className="pb-2">Type</th>
                  <th className="pb-2">Quantity</th>
                  <th className="pb-2">Occurred At</th>
                  <th className="pb-2">Ingested At</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/60">
                {data?.items.map((ev) => (
                  <tr
                    key={ev.id}
                    onClick={() => setSelected(ev)}
                    className={`cursor-pointer transition hover:bg-slate-800/50 ${
                      selected?.id === ev.id ? "bg-emerald-950/30" : ""
                    }`}
                  >
                    <td className="py-2.5 font-mono text-slate-200">{ev.event_id}</td>
                    <td className="py-2.5 text-emerald-300">{ev.event_type}</td>
                    <td className="py-2.5 text-slate-200">
                      {ev.quantity.toLocaleString()} {ev.unit}
                    </td>
                    <td className="py-2.5 text-slate-400">
                      {new Date(ev.occurred_at).toLocaleString()}
                    </td>
                    <td className="py-2.5 text-slate-400">
                      {new Date(ev.ingested_at).toLocaleString()}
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

        {/* Event Detail Inspector */}
        <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
          <h2 className="text-sm font-semibold text-white">Event Details & Attributes</h2>
          {!selected ? (
            <p className="mt-3 text-xs text-slate-500">
              Click any event row to inspect its attributes and timestamps.
            </p>
          ) : (
            <div className="mt-4 space-y-3 text-xs">
              <div>
                <div className="text-slate-400">Event ID</div>
                <div className="font-mono text-white">{selected.event_id}</div>
              </div>
              <div>
                <div className="text-slate-400">Type & Quantity</div>
                <div className="text-emerald-300">
                  {selected.event_type} · {selected.quantity} {selected.unit}
                </div>
              </div>
              <div>
                <div className="text-slate-400">Occurred At</div>
                <div className="text-slate-200">{selected.occurred_at}</div>
              </div>
              <div>
                <div className="text-slate-400">Ingested At</div>
                <div className="text-slate-200">{selected.ingested_at}</div>
              </div>
              <div>
                <div className="text-slate-400">Persisted At</div>
                <div className="text-slate-200">{selected.persisted_at}</div>
              </div>
              <div>
                <div className="mb-1 text-slate-400">Attributes (JSON)</div>
                <pre className="overflow-x-auto rounded-lg border border-slate-800 bg-slate-950 p-3 text-[11px] text-emerald-200">
                  {JSON.stringify(selected.attributes, null, 2)}
                </pre>
              </div>
            </div>
          )}
        </div>
      </div>
    </div>
  );
}
