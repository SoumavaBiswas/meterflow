import React from "react";

const VARIANT_CLASSES: Record<string, string> = {
  active: "bg-emerald-500/15 text-emerald-300 border-emerald-500/30",
  healthy: "bg-emerald-500/15 text-emerald-300 border-emerald-500/30",
  persisted: "bg-emerald-500/15 text-emerald-300 border-emerald-500/30",
  acked_by_kafka: "bg-sky-500/15 text-sky-300 border-sky-500/30",
  accepted_by_api: "bg-amber-500/15 text-amber-300 border-amber-500/30",
  suspended: "bg-amber-500/15 text-amber-300 border-amber-500/30",
  degraded: "bg-amber-500/15 text-amber-300 border-amber-500/30",
  failed: "bg-rose-500/15 text-rose-300 border-rose-500/30",
  dead_lettered: "bg-rose-500/15 text-rose-300 border-rose-500/30",
  revoked: "bg-rose-500/15 text-rose-300 border-rose-500/30",
  archived: "bg-slate-600/20 text-slate-400 border-slate-600/40",
  enterprise: "bg-indigo-500/15 text-indigo-300 border-indigo-500/30",
  pro: "bg-violet-500/15 text-violet-300 border-violet-500/30",
  starter: "bg-teal-500/15 text-teal-300 border-teal-500/30",
  free: "bg-slate-500/15 text-slate-300 border-slate-500/30",
};

export function StatusBadge({ value, label }: { value: string; label?: string }) {
  const cls =
    VARIANT_CLASSES[value] || "bg-slate-700/40 text-slate-300 border-slate-600/50";
  return (
    <span
      className={`inline-flex items-center rounded-full border px-2.5 py-0.5 text-xs font-medium ${cls}`}
    >
      {label || value.replace(/_/g, " ")}
    </span>
  );
}
