import React, { useEffect, useState } from "react";
import { CheckCircle2, Database, ShieldCheck } from "lucide-react";
import { apiFetch } from "../../api/client";
import { StatusBadge } from "../../components/StatusBadge";
import type { AdminSystemHealth } from "../../types";

export function SystemHealthPage() {
  const [data, setData] = useState<AdminSystemHealth | null>(null);

  useEffect(() => {
    apiFetch<AdminSystemHealth>("/api/v1/admin/system-health").then(setData);
  }, []);

  if (!data) {
    return <div className="text-sm text-slate-400">Loading system health...</div>;
  }

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-2xl font-bold text-white">System Health & Audit Trail</h1>
        <p className="text-sm text-slate-400">
          PostgreSQL health, enforced Row-Level Security boundaries, and immutable admin audit logs.
        </p>
      </div>

      <div className="grid grid-cols-1 gap-4 sm:grid-cols-3">
        <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
          <div className="flex items-center justify-between text-xs text-slate-400">
            <span>PostgreSQL Database</span>
            <Database className="h-4 w-4 text-indigo-400" />
          </div>
          <div className="mt-2 flex items-center gap-2">
            <span className="text-2xl font-bold text-white">{data.database_size_pretty}</span>
            <StatusBadge value={data.database_health} />
          </div>
          <div className="mt-1 text-xs text-slate-500">
            {data.active_connections} active connections
          </div>
        </div>

        <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
          <div className="flex items-center justify-between text-xs text-slate-400">
            <span>API Service</span>
            <CheckCircle2 className="h-4 w-4 text-emerald-400" />
          </div>
          <div className="mt-2 flex items-center gap-2">
            <span className="text-2xl font-bold text-white">FastAPI</span>
            <StatusBadge value={data.api_status} />
          </div>
          <div className="mt-1 text-xs text-slate-500">
            {data.ingestion_stage_counts.persisted.toLocaleString()} persisted events
          </div>
        </div>

        <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
          <div className="flex items-center justify-between text-xs text-slate-400">
            <span>RLS Boundary Verification</span>
            <ShieldCheck className="h-4 w-4 text-emerald-400" />
          </div>
          <div className="mt-2 text-2xl font-bold text-white">
            {data.rls_tables.filter((t) => t.rls_enabled && t.rls_forced).length} /{" "}
            {data.rls_tables.length} Tables
          </div>
          <div className="mt-1 text-xs text-slate-500">
            ENABLE + FORCE ROW LEVEL SECURITY
          </div>
        </div>
      </div>

      {/* RLS Tables */}
      <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
        <h2 className="mb-3 text-sm font-semibold text-white">
          PostgreSQL Row-Level Security Status
        </h2>
        <div className="grid grid-cols-1 gap-2 sm:grid-cols-2 lg:grid-cols-4">
          {data.rls_tables.map((t) => (
            <div
              key={t.table}
              className="flex items-center justify-between rounded-lg border border-slate-800 bg-slate-950/60 px-3 py-2 text-xs"
            >
              <span className="font-mono text-slate-200">{t.table}</span>
              <span
                className={`rounded px-2 py-0.5 text-[11px] font-medium ${
                  t.rls_enabled && t.rls_forced
                    ? "bg-emerald-500/15 text-emerald-300"
                    : "bg-rose-500/15 text-rose-300"
                }`}
              >
                {t.rls_enabled && t.rls_forced ? "ENFORCED" : "DISABLED"}
              </span>
            </div>
          ))}
        </div>
      </div>

      {/* Admin Audit Log */}
      <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
        <h2 className="mb-3 text-sm font-semibold text-white">Recent Admin Audit Logs</h2>
        <div className="overflow-x-auto">
          <table className="w-full text-left text-xs">
            <thead className="border-b border-slate-800 text-slate-400">
              <tr>
                <th className="pb-2">Timestamp</th>
                <th className="pb-2">Admin</th>
                <th className="pb-2">Action</th>
                <th className="pb-2">Resource</th>
                <th className="pb-2">Target Tenant</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/60">
              {data.recent_audit_logs.map((log) => (
                <tr key={log.id}>
                  <td className="py-2 text-slate-400">
                    {new Date(log.created_at).toLocaleString()}
                  </td>
                  <td className="py-2 text-slate-200">{log.admin_email}</td>
                  <td className="py-2 font-mono text-indigo-300">{log.action}</td>
                  <td className="py-2 text-slate-300">
                    {log.resource_type}
                    {log.resource_id ? ` (${log.resource_id.slice(0, 8)}…)` : ""}
                  </td>
                  <td className="py-2 font-mono text-slate-400">
                    {log.target_tenant_id ? log.target_tenant_id.slice(0, 8) + "…" : "—"}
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
