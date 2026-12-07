import React, { useEffect, useState } from "react";
import { RefreshCw, RotateCcw } from "lucide-react";
import { apiFetch } from "../../api/client";
import { StatusBadge } from "../../components/StatusBadge";
import type { AdminKafkaStatus } from "../../types";

export function KafkaMonitoringPage() {
  const [data, setData] = useState<AdminKafkaStatus | null>(null);
  const [retryingId, setRetryingId] = useState<string | null>(null);

  const load = () => {
    apiFetch<AdminKafkaStatus>("/api/v1/admin/kafka").then(setData);
  };

  useEffect(() => {
    load();
  }, []);

  const handleRetry = async (dlqId: string) => {
    setRetryingId(dlqId);
    try {
      await apiFetch(`/api/v1/admin/kafka/dlq/${dlqId}/retry`, { method: "POST" });
      load();
    } finally {
      setRetryingId(null);
    }
  };

  if (!data) {
    return <div className="text-sm text-slate-400">Loading Kafka & consumer metrics...</div>;
  }

  return (
    <div className="space-y-6">
      <div className="flex items-center justify-between">
        <div>
          <h1 className="text-2xl font-bold text-white">Kafka & Consumer Monitoring</h1>
          <p className="text-sm text-slate-400">
            Topic partition lag, consumer group heartbeats, and dead-letter queue (DLQ) recovery.
          </p>
        </div>
        <button
          onClick={load}
          className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-900 px-3 py-2 text-xs font-medium text-slate-200 hover:bg-slate-800"
        >
          <RefreshCw className="h-3.5 w-3.5" />
          Refresh
        </button>
      </div>

      <div className="grid grid-cols-1 gap-4 sm:grid-cols-4">
        <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-4">
          <div className="text-xs text-slate-400">Broker Connectivity</div>
          <div className="mt-2">
            <StatusBadge
              value={data.broker_reachable ? "healthy" : "degraded"}
              label={data.broker_reachable ? "Broker Reachable" : "Broker Offline / Disabled"}
            />
          </div>
          <div className="mt-2 font-mono text-[11px] text-slate-400">{data.events_topic}</div>
        </div>

        <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-4">
          <div className="text-xs text-slate-400">Total Consumer Lag</div>
          <div className="mt-1 text-2xl font-bold text-white">{data.total_lag}</div>
          <div className="mt-1 font-mono text-[11px] text-slate-400">{data.consumer_group}</div>
        </div>

        <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-4">
          <div className="text-xs text-slate-400">Active Consumer Workers</div>
          <div className="mt-1 text-2xl font-bold text-white">{data.consumers.length}</div>
          <div className="mt-1 text-[11px] text-slate-400">Persister workers</div>
        </div>

        <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-4">
          <div className="text-xs text-slate-400">DLQ Messages</div>
          <div className="mt-1 text-2xl font-bold text-rose-400">
            {data.unresolved_dlq_count}{" "}
            <span className="text-xs font-normal text-slate-400">
              / {data.dlq_count} total
            </span>
          </div>
          <div className="mt-1 font-mono text-[11px] text-slate-400">{data.dlq_topic}</div>
        </div>
      </div>

      {/* Consumer Heartbeats */}
      <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
        <h2 className="mb-3 text-sm font-semibold text-white">Consumer Workers</h2>
        <div className="overflow-x-auto">
          <table className="w-full text-left text-xs">
            <thead className="border-b border-slate-800 text-slate-400">
              <tr>
                <th className="pb-2">Consumer ID</th>
                <th className="pb-2">Group</th>
                <th className="pb-2">Status</th>
                <th className="pb-2 text-right">Processed</th>
                <th className="pb-2 text-right">Failed</th>
                <th className="pb-2 text-right">Last Heartbeat</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/60">
              {data.consumers.map((c) => (
                <tr key={c.consumer_id}>
                  <td className="py-2 font-mono text-white">{c.consumer_id}</td>
                  <td className="py-2 font-mono text-slate-400">{c.consumer_group}</td>
                  <td className="py-2">
                    <StatusBadge value={c.status} />
                  </td>
                  <td className="py-2 text-right text-emerald-300">{c.processed_count}</td>
                  <td className="py-2 text-right text-rose-300">{c.failed_count}</td>
                  <td className="py-2 text-right text-slate-400">
                    {new Date(c.last_heartbeat_at).toLocaleString()}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>

      {/* Partition Lags */}
      {data.partition_lags.length > 0 && (
        <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
          <h2 className="mb-3 text-sm font-semibold text-white">Partition Offsets & Lag</h2>
          <div className="overflow-x-auto">
            <table className="w-full text-left text-xs">
              <thead className="border-b border-slate-800 text-slate-400">
                <tr>
                  <th className="pb-2">Topic</th>
                  <th className="pb-2">Partition</th>
                  <th className="pb-2 text-right">Committed</th>
                  <th className="pb-2 text-right">End Offset</th>
                  <th className="pb-2 text-right">Lag</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/60">
                {data.partition_lags.map((p) => (
                  <tr key={`${p.topic}-${p.partition}`}>
                    <td className="py-2 font-mono text-slate-200">{p.topic}</td>
                    <td className="py-2 font-mono text-slate-300">{p.partition}</td>
                    <td className="py-2 text-right text-slate-300">{p.committed_offset}</td>
                    <td className="py-2 text-right text-slate-300">{p.end_offset}</td>
                    <td className="py-2 text-right font-semibold text-indigo-300">{p.lag}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}

      {/* DLQ Events */}
      <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
        <h2 className="mb-3 text-sm font-semibold text-white">Dead-Letter Queue (DLQ)</h2>
        <div className="overflow-x-auto">
          <table className="w-full text-left text-xs">
            <thead className="border-b border-slate-800 text-slate-400">
              <tr>
                <th className="pb-2">Tenant</th>
                <th className="pb-2">Event ID</th>
                <th className="pb-2">Reason</th>
                <th className="pb-2">Status</th>
                <th className="pb-2 text-right">Action</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/60">
              {data.recent_dlq_events.map((d) => (
                <tr key={d.id}>
                  <td className="py-2 text-white">{d.tenant_name}</td>
                  <td className="py-2 font-mono text-slate-300">{d.event_id}</td>
                  <td className="py-2 text-rose-300">{d.error_reason}</td>
                  <td className="py-2">
                    <StatusBadge
                      value={d.resolved ? "persisted" : "dead_lettered"}
                      label={d.resolved ? "resolved" : "unresolved"}
                    />
                  </td>
                  <td className="py-2 text-right">
                    {!d.resolved && (
                      <button
                        disabled={retryingId === d.id}
                        onClick={() => handleRetry(d.id)}
                        className="inline-flex items-center gap-1 rounded border border-indigo-500/30 bg-indigo-500/15 px-2.5 py-1 text-xs text-indigo-300 hover:bg-indigo-500/25 disabled:opacity-40"
                      >
                        <RotateCcw className="h-3 w-3" />
                        Retry
                      </button>
                    )}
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
