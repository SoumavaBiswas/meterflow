import React, { useEffect, useState } from "react";
import { AlertCircle, CheckCircle2, KeyRound, Layers, Send } from "lucide-react";
import { apiFetch } from "../../api/client";
import { HorizontalDistribution, SimpleBarChart } from "../../components/Charts";
import { StatusBadge } from "../../components/StatusBadge";
import type { TenantOverview } from "../../types";

export function TenantOverviewPage() {
  const [data, setData] = useState<TenantOverview | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    apiFetch<TenantOverview>("/api/v1/tenant/overview")
      .then(setData)
      .catch((e) => setError(e.message));
  }, []);

  if (error) {
    return (
      <div className="rounded-xl border border-rose-500/30 bg-rose-500/10 p-4 text-sm text-rose-300">
        {error}
      </div>
    );
  }
  if (!data) {
    return <div className="text-sm text-slate-400">Loading tenant overview...</div>;
  }

  const quotaPct = Math.min(
    100,
    Math.round((data.current_period_events / Math.max(data.monthly_quota_events, 1)) * 100)
  );

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-4">
        <div>
          <h1 className="text-2xl font-bold text-white">Tenant Overview</h1>
          <p className="text-sm text-slate-400">
            Real-time metering summary for {data.tenant_name}
          </p>
        </div>
        <div className="flex items-center gap-2">
          <StatusBadge value={data.plan} />
          <StatusBadge value={data.status} />
        </div>
      </div>

      {/* KPI Cards */}
      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4">
        <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
          <div className="flex items-center justify-between text-xs text-slate-400">
            <span>Total Events</span>
            <Layers className="h-4 w-4 text-emerald-400" />
          </div>
          <div className="mt-2 text-2xl font-bold text-white">
            {data.total_events.toLocaleString()}
          </div>
          <div className="mt-1 text-xs text-slate-500">Persisted all-time events</div>
        </div>

        <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
          <div className="flex items-center justify-between text-xs text-slate-400">
            <span>Current-Period Consumption</span>
            <CheckCircle2 className="h-4 w-4 text-emerald-400" />
          </div>
          <div className="mt-2 text-2xl font-bold text-white">
            {data.current_period_events.toLocaleString()}{" "}
            <span className="text-xs font-normal text-slate-400">
              / {data.monthly_quota_events.toLocaleString()}
            </span>
          </div>
          <div className="mt-2 h-1.5 w-full overflow-hidden rounded-full bg-slate-800">
            <div
              className="h-full rounded-full bg-emerald-500"
              style={{ width: `${quotaPct}%` }}
            />
          </div>
        </div>

        <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
          <div className="flex items-center justify-between text-xs text-slate-400">
            <span>Recent Ingestion Failures</span>
            <AlertCircle className="h-4 w-4 text-rose-400" />
          </div>
          <div className="mt-2 text-2xl font-bold text-white">
            {data.recent_failures_count}
          </div>
          <div className="mt-1 text-xs text-slate-500">Failed + dead-lettered</div>
        </div>

        <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
          <div className="flex items-center justify-between text-xs text-slate-400">
            <span>API Ingestion Activity</span>
            <KeyRound className="h-4 w-4 text-sky-400" />
          </div>
          <div className="mt-2 text-2xl font-bold text-white">
            {data.ingestion_activity.persisted.toLocaleString()} persisted
          </div>
          <div className="mt-1 text-xs text-slate-500">
            {data.active_api_keys_count} active API keys ·{" "}
            {data.ingestion_activity.acked_by_kafka} in Kafka
          </div>
        </div>
      </div>

      {/* Charts Row */}
      <div className="grid grid-cols-1 gap-6 lg:grid-cols-3">
        <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5 lg:col-span-2">
          <h2 className="text-sm font-semibold text-white">Usage Trends (Last 14 Days)</h2>
          <p className="text-xs text-slate-400">Daily ingested event count</p>
          <SimpleBarChart
            colorClass="bg-emerald-500"
            data={data.usage_trends.map((p) => ({
              label: p.bucket,
              value: p.event_count,
            }))}
          />
        </div>

        <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
          <h2 className="text-sm font-semibold text-white">Usage by Event Type</h2>
          <p className="mb-4 text-xs text-slate-400">Grouped with compatible units</p>
          <HorizontalDistribution
            barColor="bg-emerald-500"
            items={data.usage_by_event_type.map((u) => ({
              label: `${u.event_type} (${u.unit})`,
              value: u.event_count,
              meta: `${u.total_quantity.toLocaleString()} ${u.unit}`,
            }))}
          />
        </div>
      </div>

      {/* Pipeline Activity Bar */}
      <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
        <div className="flex items-center gap-2">
          <Send className="h-4 w-4 text-emerald-400" />
          <h2 className="text-sm font-semibold text-white">API Ingestion Pipeline Activity</h2>
        </div>
        <div className="mt-4 grid grid-cols-2 gap-3 sm:grid-cols-5">
          {[
            { label: "Accepted by API", value: data.ingestion_activity.accepted_by_api, cls: "text-amber-300" },
            { label: "Acked by Kafka", value: data.ingestion_activity.acked_by_kafka, cls: "text-sky-300" },
            { label: "Persisted in PG", value: data.ingestion_activity.persisted, cls: "text-emerald-300" },
            { label: "Failed", value: data.ingestion_activity.failed, cls: "text-rose-300" },
            { label: "Dead-Lettered", value: data.ingestion_activity.dead_lettered, cls: "text-rose-400" },
          ].map((s) => (
            <div key={s.label} className="rounded-lg border border-slate-800 bg-slate-950/60 p-3">
              <div className="text-xs text-slate-400">{s.label}</div>
              <div className={`mt-1 text-xl font-bold ${s.cls}`}>{s.value.toLocaleString()}</div>
            </div>
          ))}
        </div>
      </div>

      {/* Recent Events & Recent Failures */}
      <div className="grid grid-cols-1 gap-6 lg:grid-cols-2">
        <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
          <h2 className="mb-3 text-sm font-semibold text-white">Recent Events</h2>
          <div className="overflow-x-auto">
            <table className="w-full text-left text-xs">
              <thead className="border-b border-slate-800 text-slate-400">
                <tr>
                  <th className="pb-2">Event ID</th>
                  <th className="pb-2">Type</th>
                  <th className="pb-2">Quantity</th>
                  <th className="pb-2">Occurred</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/60">
                {data.recent_events.map((ev) => (
                  <tr key={ev.id}>
                    <td className="py-2 font-mono text-slate-200">{ev.event_id}</td>
                    <td className="py-2 text-emerald-300">{ev.event_type}</td>
                    <td className="py-2 text-slate-300">
                      {ev.quantity.toLocaleString()} {ev.unit}
                    </td>
                    <td className="py-2 text-slate-400">
                      {new Date(ev.occurred_at).toLocaleString()}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>

        <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
          <h2 className="mb-3 text-sm font-semibold text-white">Recent Ingestion Failures</h2>
          {data.recent_failures.length === 0 ? (
            <p className="text-xs text-slate-500">No recent ingestion failures.</p>
          ) : (
            <div className="space-y-2.5">
              {data.recent_failures.map((rec) => (
                <div
                  key={rec.id}
                  className="rounded-lg border border-rose-500/20 bg-rose-950/15 p-3 text-xs"
                >
                  <div className="flex items-center justify-between">
                    <span className="font-mono font-medium text-white">{rec.event_id}</span>
                    <StatusBadge value={rec.status} />
                  </div>
                  <div className="mt-1 text-slate-400">
                    Type: {rec.event_type} · {new Date(rec.accepted_at).toLocaleString()}
                  </div>
                  {rec.error_message && (
                    <div className="mt-1 text-rose-300">{rec.error_message}</div>
                  )}
                </div>
              ))}
            </div>
          )}
        </div>
      </div>
    </div>
  );
}
