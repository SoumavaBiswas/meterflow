import React, { useState } from "react";
import { AlertTriangle, X } from "lucide-react";

interface ConfirmModalProps {
  open: boolean;
  title: string;
  description: string;
  expectedInputLabel?: string;
  expectedInputValue?: string;
  confirmButtonText: string;
  danger?: boolean;
  onCancel: () => void;
  onConfirm: (typedValue: string) => Promise<void> | void;
}

export function ConfirmModal({
  open,
  title,
  description,
  expectedInputLabel,
  expectedInputValue,
  confirmButtonText,
  danger = true,
  onCancel,
  onConfirm,
}: ConfirmModalProps) {
  const [typed, setTyped] = useState("");
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);

  if (!open) return null;

  const canSubmit =
    !expectedInputValue || typed.trim() === expectedInputValue;

  const handleConfirm = async () => {
    if (!canSubmit) return;
    setSubmitting(true);
    setError(null);
    try {
      await onConfirm(typed.trim());
      setTyped("");
    } catch (err) {
      setError(err instanceof Error ? err.message : "Operation failed");
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <div className="fixed inset-0 z-50 flex items-center justify-center bg-slate-950/80 p-4 backdrop-blur-xs">
      <div className="w-full max-w-md rounded-xl border border-slate-800 bg-slate-900 p-6 shadow-2xl">
        <div className="flex items-start justify-between gap-3">
          <div className="flex items-center gap-3">
            <div
              className={`rounded-lg p-2 ${
                danger ? "bg-rose-500/15 text-rose-400" : "bg-amber-500/15 text-amber-400"
              }`}
            >
              <AlertTriangle className="h-5 w-5" />
            </div>
            <h3 className="text-lg font-semibold text-white">{title}</h3>
          </div>
          <button
            onClick={onCancel}
            className="rounded-lg p-1 text-slate-400 hover:bg-slate-800 hover:text-white"
          >
            <X className="h-4 w-4" />
          </button>
        </div>

        <p className="mt-3 text-sm text-slate-300">{description}</p>

        {expectedInputValue && (
          <div className="mt-4">
            <label className="block text-xs font-medium text-slate-400">
              {expectedInputLabel || "Confirmation"}:{" "}
              <code className="rounded bg-slate-800 px-1.5 py-0.5 text-amber-300">
                {expectedInputValue}
              </code>
            </label>
            <input
              type="text"
              value={typed}
              onChange={(e) => setTyped(e.target.value)}
              placeholder={expectedInputValue}
              className="mt-1.5 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-white focus:border-indigo-500 focus:outline-none"
            />
          </div>
        )}

        {error && (
          <div className="mt-3 rounded-lg border border-rose-500/30 bg-rose-500/10 px-3 py-2 text-xs text-rose-300">
            {error}
          </div>
        )}

        <div className="mt-6 flex justify-end gap-3">
          <button
            type="button"
            onClick={() => {
              setTyped("");
              setError(null);
              onCancel();
            }}
            className="rounded-lg border border-slate-700 px-4 py-2 text-sm font-medium text-slate-300 hover:bg-slate-800"
          >
            Cancel
          </button>
          <button
            type="button"
            disabled={!canSubmit || submitting}
            onClick={handleConfirm}
            className={`rounded-lg px-4 py-2 text-sm font-medium text-white disabled:cursor-not-allowed disabled:opacity-40 ${
              danger
                ? "bg-rose-600 hover:bg-rose-500"
                : "bg-indigo-600 hover:bg-indigo-500"
            }`}
          >
            {submitting ? "Processing..." : confirmButtonText}
          </button>
        </div>
      </div>
    </div>
  );
}
