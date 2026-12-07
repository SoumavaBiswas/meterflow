import React, { useEffect, useState } from "react";
import { Check, Copy, KeyRound, Plus, ShieldOff } from "lucide-react";
import { apiFetch } from "../../api/client";
import { ConfirmModal } from "../../components/ConfirmModal";
import { StatusBadge } from "../../components/StatusBadge";
import type { ApiKeyCreated, ApiKeyItem, TenantSummary } from "../../types";

interface AdminUserRow {
  id: string;
  email: string;
  full_name: string;
  role: string;
  tenant_id: string | null;
  tenant_name: string | null;
  is_active: boolean;
}

export function AdminApiKeysPage() {
  const [tenants, setTenants] = useState<TenantSummary[]>([]);
  const [keys, setKeys] = useState<ApiKeyItem[]>([]);
  const [users, setUsers] = useState<AdminUserRow[]>([]);
  const [filterTenantId, setFilterTenantId] = useState("");
  const [newKeyTenantId, setNewKeyTenantId] = useState("");
  const [newKeyName, setNewKeyName] = useState("");
  const [createdSecret, setCreatedSecret] = useState<ApiKeyCreated | null>(null);
  const [copied, setCopied] = useState(false);
  const [revokeTarget, setRevokeTarget] = useState<ApiKeyItem | null>(null);

  const loadData = () => {
    const params = new URLSearchParams();
    if (filterTenantId) params.set("tenant_id", filterTenantId);
    apiFetch<ApiKeyItem[]>(`/api/v1/admin/api-keys?${params.toString()}`).then(setKeys);
    apiFetch<AdminUserRow[]>("/api/v1/admin/users").then(setUsers);
  };

  useEffect(() => {
    apiFetch<TenantSummary[]>("/api/v1/admin/tenants").then((list) => {
      setTenants(list);
      if (list.length > 0) setNewKeyTenantId(list[0].id);
    });
  }, []);

  useEffect(() => {
    loadData();
  }, [filterTenantId]);

  const handleProvision = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!newKeyTenantId || !newKeyName.trim()) return;
    const created = await apiFetch<ApiKeyCreated>(`/api/v1/admin/api-keys/${newKeyTenantId}`, {
      method: "POST",
      body: JSON.stringify({ name: newKeyName.trim() }),
    });
    setCreatedSecret(created);
    setNewKeyName("");
    loadData();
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
        <h1 className="text-2xl font-bold text-white">API Key & Tenant Administration</h1>
        <p className="text-sm text-slate-400">
          Cross-tenant API key governance, safeguarded revocation, and user-role directory.
        </p>
      </div>

      {/* Provision Key for Tenant */}
      <form
        onSubmit={handleProvision}
        className="grid grid-cols-1 gap-3 rounded-xl border border-slate-800 bg-slate-900/80 p-5 sm:grid-cols-3"
      >
        <div>
          <label className="block text-xs text-slate-400">Tenant</label>
          <select
            value={newKeyTenantId}
            onChange={(e) => setNewKeyTenantId(e.target.value)}
            className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-white"
          >
            {tenants.map((t) => (
              <option key={t.id} value={t.id}>
                {t.name} ({t.slug})
              </option>
            ))}
          </select>
        </div>
        <div>
          <label className="block text-xs text-slate-400">API Key Name</label>
          <input
            type="text"
            required
            value={newKeyName}
            onChange={(e) => setNewKeyName(e.target.value)}
            placeholder="Admin Provisioned Key"
            className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-white"
          />
        </div>
        <div className="flex items-end">
          <button
            type="submit"
            className="inline-flex w-full items-center justify-center gap-2 rounded-lg bg-indigo-600 px-4 py-2 text-sm font-semibold text-white hover:bg-indigo-500"
          >
            <Plus className="h-4 w-4" />
            Provision Key
          </button>
        </div>
      </form>

      {createdSecret && (
        <div className="rounded-xl border border-amber-500/40 bg-amber-950/25 p-5">
          <div className="flex items-center justify-between">
            <span className="text-sm font-semibold text-amber-200">
              One-Time Provisioned Secret ({createdSecret.tenant_name})
            </span>
            <button
              onClick={() => setCreatedSecret(null)}
              className="text-xs text-slate-400 hover:text-white"
            >
              Dismiss
            </button>
          </div>
          <div className="mt-2 flex items-center gap-2">
            <code className="flex-1 overflow-x-auto rounded-lg border border-amber-500/30 bg-slate-950 px-3 py-2 font-mono text-xs text-emerald-300">
              {createdSecret.raw_key}
            </code>
            <button
              onClick={handleCopy}
              className="inline-flex items-center gap-1 rounded-lg border border-slate-700 bg-slate-900 px-3 py-2 text-xs text-white"
            >
              {copied ? <Check className="h-3.5 w-3.5 text-emerald-400" /> : <Copy className="h-3.5 w-3.5" />}
              {copied ? "Copied" : "Copy"}
            </button>
          </div>
        </div>
      )}

      {/* Keys Table */}
      <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
        <div className="mb-4 flex flex-wrap items-center justify-between gap-3">
          <h2 className="text-sm font-semibold text-white">Tenant API Keys</h2>
          <select
            value={filterTenantId}
            onChange={(e) => setFilterTenantId(e.target.value)}
            className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-white"
          >
            <option value="">All tenants</option>
            {tenants.map((t) => (
              <option key={t.id} value={t.id}>
                {t.name}
              </option>
            ))}
          </select>
        </div>

        <div className="overflow-x-auto">
          <table className="w-full text-left text-xs">
            <thead className="border-b border-slate-800 text-slate-400">
              <tr>
                <th className="pb-2">Tenant</th>
                <th className="pb-2">Key Name</th>
                <th className="pb-2">Prefix</th>
                <th className="pb-2">Status</th>
                <th className="pb-2">Last Used</th>
                <th className="pb-2 text-right">Action</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/60">
              {keys.map((k) => (
                <tr key={k.id}>
                  <td className="py-2.5 font-medium text-white">{k.tenant_name}</td>
                  <td className="py-2.5 text-slate-200">
                    <span className="inline-flex items-center gap-1.5">
                      <KeyRound className="h-3.5 w-3.5 text-indigo-400" />
                      {k.name}
                    </span>
                  </td>
                  <td className="py-2.5 font-mono text-slate-300">{k.key_prefix}••••</td>
                  <td className="py-2.5">
                    <StatusBadge value={k.is_revoked ? "revoked" : "active"} />
                  </td>
                  <td className="py-2.5 text-slate-400">
                    {k.last_used_at ? new Date(k.last_used_at).toLocaleString() : "Never"}
                  </td>
                  <td className="py-2.5 text-right">
                    {!k.is_revoked && (
                      <button
                        onClick={() => setRevokeTarget(k)}
                        className="inline-flex items-center gap-1 rounded border border-rose-500/30 bg-rose-500/10 px-2.5 py-1 text-xs text-rose-300 hover:bg-rose-500/20"
                      >
                        <ShieldOff className="h-3 w-3" />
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

      {/* User Directory */}
      <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
        <h2 className="mb-3 text-sm font-semibold text-white">User & Role Directory</h2>
        <div className="overflow-x-auto">
          <table className="w-full text-left text-xs">
            <thead className="border-b border-slate-800 text-slate-400">
              <tr>
                <th className="pb-2">User</th>
                <th className="pb-2">Email</th>
                <th className="pb-2">Role</th>
                <th className="pb-2">Assigned Tenant</th>
                <th className="pb-2">Status</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/60">
              {users.map((u) => (
                <tr key={u.id}>
                  <td className="py-2 font-medium text-white">{u.full_name}</td>
                  <td className="py-2 text-slate-300">{u.email}</td>
                  <td className="py-2 font-mono text-indigo-300">{u.role}</td>
                  <td className="py-2 text-slate-300">{u.tenant_name || "Platform-wide"}</td>
                  <td className="py-2">
                    <StatusBadge value={u.is_active ? "active" : "suspended"} />
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>

      <ConfirmModal
        open={Boolean(revokeTarget)}
        title="Admin Revoke Tenant API Key"
        description={`Confirm revocation of "${revokeTarget?.name}" (${revokeTarget?.tenant_name}). Type the key prefix to proceed.`}
        expectedInputLabel="Type key prefix"
        expectedInputValue={revokeTarget?.key_prefix}
        confirmButtonText="Confirm Revocation"
        onCancel={() => setRevokeTarget(null)}
        onConfirm={async (typed) => {
          if (!revokeTarget) return;
          await apiFetch(`/api/v1/admin/api-keys/${revokeTarget.id}/revoke`, {
            method: "POST",
            body: JSON.stringify({ confirm_prefix: typed }),
          });
          setRevokeTarget(null);
          loadData();
        }}
      />
    </div>
  );
}
