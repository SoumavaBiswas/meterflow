import React, { useEffect, useState } from "react";
import { Check, Copy, KeyRound, Plus, ShieldOff } from "lucide-react";
import { apiFetch } from "../../api/client";
import { ConfirmModal } from "../../components/ConfirmModal";
import { StatusBadge } from "../../components/StatusBadge";
import type { ApiKeyCreated, ApiKeyItem } from "../../types";

export function TenantApiKeysPage() {
  const [keys, setKeys] = useState<ApiKeyItem[]>([]);
  const [newName, setNewName] = useState("");
  const [createdSecret, setCreatedSecret] = useState<ApiKeyCreated | null>(null);
  const [copied, setCopied] = useState(false);
  const [revokeTarget, setRevokeTarget] = useState<ApiKeyItem | null>(null);
  const [error, setError] = useState<string | null>(null);

  const loadKeys = () => {
    apiFetch<ApiKeyItem[]>("/api/v1/tenant/api-keys")
      .then(setKeys)
      .catch((e) => setError(e.message));
  };

  useEffect(() => {
    loadKeys();
  }, []);

  const handleCreate = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!newName.trim()) return;
    setError(null);
    try {
      const created = await apiFetch<ApiKeyCreated>("/api/v1/tenant/api-keys", {
        method: "POST",
        body: JSON.stringify({ name: newName.trim() }),
      });
      setCreatedSecret(created);
      setNewName("");
      loadKeys();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to create API key");
    }
  };

  const handleCopy = async () => {
    if (!createdSecret) return;
    await navigator.clipboard.writeText(createdSecret.raw_key);
    setCopied(true);
    setTimeout(() => setCopied(false), 2000);
  };

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-2xl font-bold text-white">API Key Management</h1>
        <p className="text-sm text-slate-400">
          Generate machine-to-machine ingestion keys for <code>POST /api/v1/ingest/events</code>. Secrets are displayed once and stored hashed.
        </p>
      </div>

      {/* Create Key */}
      <form
        onSubmit={handleCreate}
        className="flex flex-wrap items-end gap-3 rounded-xl border border-slate-800 bg-slate-900/80 p-5"
      >
        <div className="min-w-[240px] flex-1">
          <label className="block text-xs font-medium text-slate-400">
            New API Key Label
          </label>
          <input
            type="text"
            required
            value={newName}
            onChange={(e) => setNewName(e.target.value)}
            placeholder="e.g. Production Ingestion Worker"
            className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-white focus:border-emerald-500 focus:outline-none"
          />
        </div>
        <button
          type="submit"
          className="inline-flex items-center gap-2 rounded-lg bg-emerald-600 px-4 py-2 text-sm font-semibold text-white hover:bg-emerald-500"
        >
          <Plus className="h-4 w-4" />
          Generate API Key
        </button>
      </form>

      {/* One-time Secret Banner */}
      {createdSecret && (
        <div className="rounded-xl border border-amber-500/40 bg-amber-950/25 p-5">
          <div className="flex items-start justify-between gap-4">
            <div>
              <h3 className="text-sm font-semibold text-amber-200">
                Save Your New API Key Secret Now
              </h3>
              <p className="mt-1 text-xs text-amber-300/80">
                This secret will never be shown again. Only its SHA-256 hash is stored on the server.
              </p>
            </div>
            <button
              onClick={() => setCreatedSecret(null)}
              className="text-xs text-slate-400 hover:text-white"
            >
              Dismiss
            </button>
          </div>
          <div className="mt-3 flex items-center gap-2">
            <code className="flex-1 overflow-x-auto rounded-lg border border-amber-500/30 bg-slate-950 px-3 py-2 font-mono text-xs text-emerald-300">
              {createdSecret.raw_key}
            </code>
            <button
              onClick={handleCopy}
              className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-900 px-3 py-2 text-xs font-medium text-white hover:bg-slate-800"
            >
              {copied ? <Check className="h-3.5 w-3.5 text-emerald-400" /> : <Copy className="h-3.5 w-3.5" />}
              {copied ? "Copied" : "Copy"}
            </button>
          </div>
        </div>
      )}

      {error && (
        <div className="rounded-xl border border-rose-500/30 bg-rose-500/10 p-4 text-sm text-rose-300">
          {error}
        </div>
      )}

      {/* Key List */}
      <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
        <div className="overflow-x-auto">
          <table className="w-full text-left text-sm">
            <thead className="border-b border-slate-800 text-xs text-slate-400">
              <tr>
                <th className="pb-2">Name</th>
                <th className="pb-2">Key Prefix</th>
                <th className="pb-2">Status</th>
                <th className="pb-2">Last Used</th>
                <th className="pb-2">Created</th>
                <th className="pb-2 text-right">Action</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/60">
              {keys.map((k) => (
                <tr key={k.id}>
                  <td className="py-3 font-medium text-white">
                    <span className="inline-flex items-center gap-2">
                      <KeyRound className="h-3.5 w-3.5 text-emerald-400" />
                      {k.name}
                    </span>
                  </td>
                  <td className="py-3 font-mono text-xs text-slate-300">{k.key_prefix}••••••••</td>
                  <td className="py-3">
                    <StatusBadge value={k.is_revoked ? "revoked" : "active"} />
                  </td>
                  <td className="py-3 text-xs text-slate-400">
                    {k.last_used_at ? new Date(k.last_used_at).toLocaleString() : "Never"}
                  </td>
                  <td className="py-3 text-xs text-slate-400">
                    {new Date(k.created_at).toLocaleDateString()}
                  </td>
                  <td className="py-3 text-right">
                    {!k.is_revoked && (
                      <button
                        onClick={() => setRevokeTarget(k)}
                        className="inline-flex items-center gap-1 rounded-lg border border-rose-500/30 bg-rose-500/10 px-2.5 py-1 text-xs font-medium text-rose-300 hover:bg-rose-500/20"
                      >
                        <ShieldOff className="h-3.5 w-3.5" />
                        Revoke
                      </button>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>

      <ConfirmModal
        open={Boolean(revokeTarget)}
        title="Revoke Tenant API Key"
        description={`Revoking "${revokeTarget?.name}" immediately blocks all ingestion requests using this key. Type the key prefix to confirm.`}
        expectedInputLabel="Type key prefix"
        expectedInputValue={revokeTarget?.key_prefix}
        confirmButtonText="Confirm Revocation"
        onCancel={() => setRevokeTarget(null)}
        onConfirm={async (typed) => {
          if (!revokeTarget) return;
          await apiFetch(`/api/v1/tenant/api-keys/${revokeTarget.id}/revoke`, {
            method: "POST",
            body: JSON.stringify({ confirm_prefix: typed }),
          });
          setRevokeTarget(null);
          loadKeys();
        }}
      />
    </div>
  );
}
