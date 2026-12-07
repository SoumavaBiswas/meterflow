import React, { useEffect, useState } from "react";
import { apiFetch } from "../../api/client";
import { StatusBadge } from "../../components/StatusBadge";
import type { TenantIngestionActivity } from "../../types";

export function IngestionActivityPage() {
  const [data, setData] = useState<TenantIngestionActivity | null>(null);
  const [statusFilter, setStatusFilter] = useState("");
  const [page, setPage] = useState(1);

  useEffect(() => {
    const params = new URLSearchParams({ page: String(page), page_size: "15" });
    if (statusFilter) params.set("status", statusFilter);
    apiFetch<TenantIngestionActivity>(`/api/v1/tenant/ingestion?${params.toString()}`).then(
      setData
    );
  }, [statusFilter, page]);

  const counts = data?.stage_counts;
  const totalPages = data ? Math.max(1, Math.ceil(data.total / data.page_size)) : 1;

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-2xl font-bold text-white">Ingestion Activity</h1>
        <p className="text-sm text-slate-400">
          Track every event across API acceptance, Kafka acknowledgement, PostgreSQL persistence, and failures/DLQ.
        </p>
      </div>

      {/* 4-stage pipeline distinction */}
      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
        <button
          onClick={() => {
            setPage(1);
            setStatusFilter(statusFilter === "accepted_by_api" ? "" : "accepted_by_api");
          }}
          className={`rounded-xl border p-4 text-left transition ${
            statusFilter === "accepted_by_api"
              ? "border-amber-500 bg-amber-950/20"
              : "border-slate-800 bg-slate-900/80"
          }`}
        >
          <div className="text-xs text-slate-400">1. Accepted by API</div>
          <div className="mt-1 text-2xl font-bold text-amber-300">
            {counts?.accepted_by_api ?? 0}
          </div>
          <div className="mt-1 text-[11px] text-slate-500">In-flight before Kafka ack</div>
        </button>

        <button
          onClick={() => {
            setPage(1);
            setStatusFilter(statusFilter === "acked_by_kafka" ? "" : "acked_by_kafka");
          }}
          className={`rounded-xl border p-4 text-left transition ${
            statusFilter === "acked_by_kafka"
              ? "border-sky-500 bg-sky-950/20"
              : "border-slate-800 bg-slate-900/80"
          }`}
        >
          <div className="text-xs text-slate-400">2. Acknowledged by Kafka</div>
          <div className="mt-1 text-2xl font-bold text-sky-300">
            {counts?.acked_by_kafka ?? 0}
          </div>
          <div className="mt-1 text-[11px] text-slate-500">Queued for consumer persistence</div>
        </button>

        <button
          onClick={() => {
            setPage(1);
            setStatusFilter(statusFilter === "persisted" ? "" : "persisted");
          }}
          className={`rounded-xl border p-4 text-left transition ${
            statusFilter === "persisted"
              ? "border-emerald-500 bg-emerald-950/20"
              : "border-slate-800 bg-slate-900/80"
          }`}
        >
          <div className="text-xs text-slate-400">3. Persisted in PostgreSQL</div>
          <div className="mt-1 text-2xl font-bold text-emerald-300">
            {counts?.persisted ?? 0}
          </div>
          <div className="mt-1 text-[11px] text-slate-500">Durable in usage_events</div>
        </button>

        <button
          onClick={() => {
            setPage(1);
            setStatusFilter(statusFilter === "dead_lettered" ? "" : "dead_lettered");
          }}
          className={`rounded-xl border p-4 text-left transition ${
            statusFilter === "dead_lettered"
              ? "border-rose-500 bg-rose-950/20"
              : "border-slate-800 bg-slate-900/80"
          }`}
        >
          <div className="text-xs text-slate-400">4. Failed / Dead-Lettered</div>
          <div className="mt-1 text-2xl font-bold text-rose-400">
            {(counts?.failed ?? 0) + (counts?.dead_lettered ?? 0)}
          </div>
          <div className="mt-1 text-[11px] text-slate-500">
            {counts?.failed ?? 0} failed · {counts?.dead_lettered ?? 0} DLQ
          </div>
        </button>
      </div>

      {/* Table */}
      <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
        <div className="mb-4 flex items-center justify-between">
          <h2 className="text-sm font-semibold text-white">Pipeline Delivery Log</h2>
          <select
            value={statusFilter}
            onChange={(e) => {
              setPage(1);
              setStatusFilter(e.target.value);
            }}
            className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-white"
          >
            <option value="">All stages</option>
            <option value="accepted_by_api">Accepted by API</option>
            <option value="acked_by_kafka">Acknowledged by Kafka</option>
            <option value="persisted">Persisted in PostgreSQL</option>
            <option value="failed">Failed</option>
            <option value="dead_lettered">Dead-lettered</option>
          </select>
        </div>

        <div className="overflow-x-auto">
          <table className="w-full text-left text-xs">
            <thead className="border-b border-slate-800 text-slate-400">
              <tr>
                <th className="pb-2">Event ID</th>
                <th className="pb-2">Type</th>
                <th className="pb-2">Stage</th>
                <th className="pb-2">Kafka Offset</th>
                <th className="pb-2">Accepted</th>
                <th className="pb-2">Error / Detail</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/60">
              {data?.records.map((rec) => (
                <tr key={rec.id}>
                  <td className="py-2.5 font-mono text-slate-200">{rec.event_id}</td>
                  <td className="py-2.5 text-emerald-300">{rec.event_type}</td>
                  <td className="py-2.5">
                    <StatusBadge value={rec.status} />
                  </td>
                  <td className="py-2.5 font-mono text-slate-400">
                    {rec.kafka_topic
                      ? `${rec.kafka_topic}[${rec.kafka_partition ?? 0}]@${rec.kafka_offset ?? "-"}`
                      : "—"}
                  </td>
                  <td className="py-2.5 text-slate-400">
                    {new Date(rec.accepted_at).toLocaleString()}
                  </td>
                  <td className="py-2.5 text-rose-300">{rec.error_message || "—"}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>

        <div className="mt-4 flex items-center justify-between text-xs text-slate-400">
          <span>
            Page {page} of {totalPages}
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
    </div>
  );
}
