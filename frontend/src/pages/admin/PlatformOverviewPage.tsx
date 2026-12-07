import React, { useEffect, useState } from "react";
import { Activity, AlertTriangle, Building2, Database, Layers, Workflow } from "lucide-react";
import { apiFetch } from "../../api/client";
import { HorizontalDistribution, SimpleBarChart } from "../../components/Charts";
import { StatusBadge } from "../../components/StatusBadge";
import type { AdminOverview } from "../../types";

function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  const mb = bytes / (1024 * 1024);
  if (mb < 1024) return `${mb.toFixed(1)} MB`;
  return `${(mb / 1024).toFixed(2)} GB`;
}

export function PlatformOverviewPage() {
  const [data, setData] = useState<AdminOverview | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    apiFetch<AdminOverview>("/api/v1/admin/overview")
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
    return <div className="text-sm text-slate-400">Loading platform overview...</div>;
  }

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-2xl font-bold text-white">Platform Overview</h1>
        <p className="text-sm text-slate-400">
          Cross-tenant ingestion volume, infrastructure health, Kafka lag, and plan distribution.
        </p>
      </div>

      {/* Top Metrics */}
      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4">
        <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
          <div className="flex items-center justify-between text-xs text-slate-400">
            <span>Tenants (Active / Total)</span>
            <Building2 className="h-4 w-4 text-indigo-400" />
          </div>
          <div className="mt-2 text-2xl font-bold text-white">
            {data.active_tenants} / {data.total_tenants}
          </div>
          <div className="mt-1 text-xs text-slate-500">Multi-tenant control plane</div>
        </div>

        <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
          <div className="flex items-center justify-between text-xs text-slate-400">
            <span>Total Persisted Events</span>
            <Layers className="h-4 w-4 text-emerald-400" />
          </div>
          <div className="mt-2 text-2xl font-bold text-white">
            {data.total_persisted_events.toLocaleString()}
          </div>
          <div className="mt-1 text-xs text-slate-500">
            Throughput (15m): {data.ingestion_throughput_eps} ev/sec
          </div>
        </div>

        <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
          <div className="flex items-center justify-between text-xs text-slate-400">
            <span>Kafka Lag & Consumer Health</span>
            <Workflow className="h-4 w-4 text-sky-400" />
          </div>
          <div className="mt-2 flex items-center gap-2">
            <span className="text-2xl font-bold text-white">{data.kafka_consumer_lag}</span>
            <StatusBadge value={data.consumer_health_status} />
          </div>
          <div className="mt-1 text-xs text-slate-500">Consumer group offset lag</div>
        </div>

        <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
          <div className="flex items-center justify-between text-xs text-slate-400">
            <span>Database & DLQ Health</span>
            <Database className="h-4 w-4 text-amber-400" />
          </div>
          <div className="mt-2 flex items-center gap-2">
            <span className="text-2xl font-bold text-white">
              {formatBytes(data.database_size_bytes)}
            </span>
            <StatusBadge value={data.database_health_status} />
          </div>
          <div className="mt-1 flex items-center gap-1.5 text-xs text-rose-300">
            <AlertTriangle className="h-3.5 w-3.5" />
            {data.failed_events_count} failed · {data.dlq_events_count} unresolved DLQ
          </div>
        </div>
      </div>

      {/* Time Series + Event Type Distribution */}
      <div className="grid grid-cols-1 gap-6 lg:grid-cols-3">
        <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5 lg:col-span-2">
          <div className="flex items-center justify-between">
            <div>
              <h2 className="text-sm font-semibold text-white">
                Events Ingested Over Time (14 Days)
              </h2>
              <p className="text-xs text-slate-400">Platform-wide daily volume</p>
            </div>
            <Activity className="h-4 w-4 text-indigo-400" />
          </div>
          <SimpleBarChart
            colorClass="bg-indigo-500"
            data={data.events_over_time.map((p) => ({
              label: p.bucket,
              value: p.event_count,
            }))}
          />
        </div>

        <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
          <h2 className="text-sm font-semibold text-white">Event-Type Distribution</h2>
          <p className="mb-4 text-xs text-slate-400">Across all tenants</p>
          <HorizontalDistribution
            barColor="bg-indigo-500"
            items={data.event_type_distribution.map((e) => ({
              label: `${e.event_type} (${e.unit})`,
              value: e.event_count,
              meta: `${e.total_quantity.toLocaleString()} ${e.unit}`,
            }))}
          />
        </div>
      </div>

      {/* Top Tenants & Plan Distribution */}
      <div className="grid grid-cols-1 gap-6 lg:grid-cols-2">
        <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
          <h2 className="mb-4 text-sm font-semibold text-white">Top Tenants by Event Volume</h2>
          <div className="overflow-x-auto">
            <table className="w-full text-left text-sm">
              <thead className="border-b border-slate-800 text-xs text-slate-400">
                <tr>
                  <th className="pb-2">Tenant</th>
                  <th className="pb-2">Plan</th>
                  <th className="pb-2 text-right">Events</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/60">
                {data.top_tenants_by_volume.map((t) => (
                  <tr key={t.tenant_id}>
                    <td className="py-2.5 font-medium text-white">
                      {t.name}{" "}
                      <span className="font-mono text-xs text-slate-500">({t.slug})</span>
                    </td>
                    <td className="py-2.5">
                      <StatusBadge value={t.plan} />
                    </td>
                    <td className="py-2.5 text-right font-semibold text-indigo-300">
                      {t.event_count.toLocaleString()}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>

        <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
          <h2 className="mb-4 text-sm font-semibold text-white">Tenant Plan Distribution</h2>
          <HorizontalDistribution
            barColor="bg-violet-500"
            items={data.plan_distribution.map((p) => ({
              label: p.plan.toUpperCase(),
              value: p.count,
              meta: `${p.count} tenant(s)`,
            }))}
          />
        </div>
      </div>
    </div>
  );
}
