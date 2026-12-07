import React, { useEffect, useState } from "react";
import { Gauge, Play } from "lucide-react";
import { apiFetch } from "../../api/client";
import type { PerformanceSimResult, TenantSummary } from "../../types";

export function PerformanceLabPage() {
  const [tenants, setTenants] = useState<TenantSummary[]>([]);
  const [targetTenantId, setTargetTenantId] = useState("");
  const [eventCount, setEventCount] = useState(50);
  const [failureRate, setFailureRate] = useState(0);
  const [eventType, setEventType] = useState("perf.synthetic_event");
  const [running, setRunning] = useState(false);
  const [result, setResult] = useState<PerformanceSimResult | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    apiFetch<TenantSummary[]>("/api/v1/admin/tenants").then(setTenants);
  }, []);

  const handleRun = async (e: React.FormEvent) => {
    e.preventDefault();
    setRunning(true);
    setError(null);
    try {
      const res = await apiFetch<PerformanceSimResult>("/api/v1/admin/performance/run", {
        method: "POST",
        body: JSON.stringify({
          target_tenant_id: targetTenantId || null,
          event_count: eventCount,
          failure_rate: failureRate,
          event_type: eventType,
        }),
      });
      setResult(res);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Simulation failed");
    } finally {
      setRunning(false);
    }
  };

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-2xl font-bold text-white">Performance Lab</h1>
        <p className="text-sm text-slate-400">
          Platform-admin-only synthetic ingestion load simulator and latency benchmark.
        </p>
      </div>

      <form
        onSubmit={handleRun}
        className="grid grid-cols-1 gap-4 rounded-xl border border-slate-800 bg-slate-900/80 p-6 sm:grid-cols-2 lg:grid-cols-4"
      >
        <div>
          <label className="block text-xs text-slate-400">Target Tenant</label>
          <select
            value={targetTenantId}
            onChange={(e) => setTargetTenantId(e.target.value)}
            className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-white"
          >
            <option value="">All active tenants (round-robin)</option>
            {tenants.map((t) => (
              <option key={t.id} value={t.id}>
                {t.name} ({t.slug})
              </option>
            ))}
          </select>
        </div>

        <div>
          <label className="block text-xs text-slate-400">Event Count (1–2000)</label>
          <input
            type="number"
            min={1}
            max={2000}
            value={eventCount}
            onChange={(e) => setEventCount(Number(e.target.value))}
            className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-white"
          />
        </div>

        <div>
          <label className="block text-xs text-slate-400">Fault Injection Rate (0–0.5)</label>
          <input
            type="number"
            min={0}
            max={0.5}
            step={0.05}
            value={failureRate}
            onChange={(e) => setFailureRate(Number(e.target.value))}
            className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-white"
          />
        </div>

        <div>
          <label className="block text-xs text-slate-400">Synthetic Event Type</label>
          <input
            type="text"
            value={eventType}
            onChange={(e) => setEventType(e.target.value)}
            className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-white"
          />
        </div>

        <div className="sm:col-span-2 lg:col-span-4 flex justify-end">
          <button
            type="submit"
            disabled={running}
            className="inline-flex items-center gap-2 rounded-lg bg-indigo-600 px-5 py-2.5 text-sm font-semibold text-white hover:bg-indigo-500 disabled:opacity-50"
          >
            <Play className="h-4 w-4" />
            {running ? "Running Load Burst..." : "Run Simulation"}
          </button>
        </div>
      </form>

      {error && (
        <div className="rounded-xl border border-rose-500/30 bg-rose-500/10 p-4 text-sm text-rose-300">
          {error}
        </div>
      )}

      {result && (
        <div className="rounded-xl border border-indigo-500/30 bg-slate-900/90 p-6">
          <div className="flex items-center justify-between">
            <div className="flex items-center gap-2 text-sm font-semibold text-white">
              <Gauge className="h-4 w-4 text-indigo-400" />
              Run {result.run_id} Completed
            </div>
            <span className="rounded bg-indigo-500/20 px-2.5 py-0.5 font-mono text-xs text-indigo-300">
              mode: {result.mode}
            </span>
          </div>

          <div className="mt-4 grid grid-cols-2 gap-4 sm:grid-cols-5">
            <div>
              <div className="text-xs text-slate-400">Throughput</div>
              <div className="mt-1 text-xl font-bold text-indigo-300">
                {result.throughput_eps} ev/s
              </div>
            </div>
            <div>
              <div className="text-xs text-slate-400">Duration</div>
              <div className="mt-1 text-xl font-bold text-white">{result.duration_ms} ms</div>
            </div>
            <div>
              <div className="text-xs text-slate-400">Avg / p95 Latency</div>
              <div className="mt-1 text-xl font-bold text-white">
                {result.avg_latency_ms} / {result.p95_latency_ms} ms
              </div>
            </div>
            <div>
              <div className="text-xs text-slate-400">Accepted / Persisted</div>
              <div className="mt-1 text-xl font-bold text-emerald-300">
                {result.events_persisted}
              </div>
            </div>
            <div>
              <div className="text-xs text-slate-400">Injected Failures (DLQ)</div>
              <div className="mt-1 text-xl font-bold text-rose-400">{result.events_failed}</div>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
