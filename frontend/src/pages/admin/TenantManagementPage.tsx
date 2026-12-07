import React, { useEffect, useState } from "react";
import { Building2, Plus } from "lucide-react";
import { apiFetch } from "../../api/client";
import { ConfirmModal } from "../../components/ConfirmModal";
import { StatusBadge } from "../../components/StatusBadge";
import type { TenantSummary } from "../../types";

export function TenantManagementPage() {
  const [tenants, setTenants] = useState<TenantSummary[]>([]);
  const [search, setSearch] = useState("");
  const [name, setName] = useState("");
  const [slug, setSlug] = useState("");
  const [plan, setPlan] = useState<"free" | "starter" | "pro" | "enterprise">("starter");
  const [error, setError] = useState<string | null>(null);
  const [statusTarget, setStatusTarget] = useState<{
    tenant: TenantSummary;
    nextStatus: "suspended" | "archived";
  } | null>(null);

  const loadTenants = () => {
    const params = new URLSearchParams();
    if (search.trim()) params.set("search", search.trim());
    apiFetch<TenantSummary[]>(`/api/v1/admin/tenants?${params.toString()}`)
      .then(setTenants)
      .catch((e) => setError(e.message));
  };

  useEffect(() => {
    loadTenants();
  }, [search]);

  const handleCreate = async (e: React.FormEvent) => {
    e.preventDefault();
    setError(null);
    try {
      await apiFetch<TenantSummary>("/api/v1/admin/tenants", {
        method: "POST",
        body: JSON.stringify({ name: name.trim(), slug: slug.trim().toLowerCase(), plan }),
      });
      setName("");
      setSlug("");
      loadTenants();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to create tenant");
    }
  };

  const handlePlanChange = async (tenantId: string, nextPlan: string) => {
    setError(null);
    try {
      await apiFetch(`/api/v1/admin/tenants/${tenantId}`, {
        method: "PATCH",
        body: JSON.stringify({ plan: nextPlan }),
      });
      loadTenants();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to update plan");
    }
  };

  const handleReactivate = async (tenantId: string) => {
    setError(null);
    await apiFetch(`/api/v1/admin/tenants/${tenantId}`, {
      method: "PATCH",
      body: JSON.stringify({ status: "active" }),
    });
    loadTenants();
  };

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-2xl font-bold text-white">Tenant Management</h1>
        <p className="text-sm text-slate-400">
          Provision tenant accounts, manage plans/quotas, and apply safeguarded status transitions.
        </p>
      </div>

      {/* Create Tenant */}
      <form
        onSubmit={handleCreate}
        className="grid grid-cols-1 gap-3 rounded-xl border border-slate-800 bg-slate-900/80 p-5 sm:grid-cols-4"
      >
        <div>
          <label className="block text-xs text-slate-400">Organization Name</label>
          <input
            type="text"
            required
            value={name}
            onChange={(e) => {
              setName(e.target.value);
              if (!slug) {
                setSlug(
                  e.target.value
                    .toLowerCase()
                    .replace(/[^a-z0-9]+/g, "-")
                    .replace(/^-|-$/g, "")
                );
              }
            }}
            placeholder="Orbit Telemetry"
            className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-white"
          />
        </div>
        <div>
          <label className="block text-xs text-slate-400">Slug</label>
          <input
            type="text"
            required
            pattern="^[a-z0-9-]+$"
            value={slug}
            onChange={(e) => setSlug(e.target.value.toLowerCase())}
            placeholder="orbit-telemetry"
            className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-sm text-white"
          />
        </div>
        <div>
          <label className="block text-xs text-slate-400">Initial Plan</label>
          <select
            value={plan}
            onChange={(e) => setPlan(e.target.value as any)}
            className="mt-1 w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-white"
          >
            <option value="free">Free (10k/mo)</option>
            <option value="starter">Starter (100k/mo)</option>
            <option value="pro">Pro (1M/mo)</option>
            <option value="enterprise">Enterprise (10M/mo)</option>
          </select>
        </div>
        <div className="flex items-end">
          <button
            type="submit"
            className="inline-flex w-full items-center justify-center gap-2 rounded-lg bg-indigo-600 px-4 py-2 text-sm font-semibold text-white hover:bg-indigo-500"
          >
            <Plus className="h-4 w-4" />
            Create Tenant
          </button>
        </div>
      </form>

      {error && (
        <div className="rounded-xl border border-rose-500/30 bg-rose-500/10 p-4 text-sm text-rose-300">
          {error}
        </div>
      )}

      {/* Tenant List */}
      <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-5">
        <div className="mb-4 flex flex-wrap items-center justify-between gap-3">
          <div className="flex items-center gap-2 text-sm font-semibold text-white">
            <Building2 className="h-4 w-4 text-indigo-400" />
            All Tenants ({tenants.length})
          </div>
          <input
            type="text"
            value={search}
            onChange={(e) => setSearch(e.target.value)}
            placeholder="Search by name or slug..."
            className="w-64 rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-white"
          />
        </div>

        <div className="overflow-x-auto">
          <table className="w-full text-left text-sm">
            <thead className="border-b border-slate-800 text-xs text-slate-400">
              <tr>
                <th className="pb-2">Tenant</th>
                <th className="pb-2">Status</th>
                <th className="pb-2">Plan</th>
                <th className="pb-2 text-right">Events (Month / Total)</th>
                <th className="pb-2 text-right">Users / Keys</th>
                <th className="pb-2 text-right">Safeguarded Actions</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/60">
              {tenants.map((t) => (
                <tr key={t.id}>
                  <td className="py-3">
                    <div className="font-medium text-white">{t.name}</div>
                    <div className="font-mono text-xs text-slate-400">{t.slug}</div>
                  </td>
                  <td className="py-3">
                    <StatusBadge value={t.status} />
                  </td>
                  <td className="py-3">
                    <select
                      value={t.plan}
                      onChange={(e) => handlePlanChange(t.id, e.target.value)}
                      className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1 text-xs text-white"
                    >
                      <option value="free">free</option>
                      <option value="starter">starter</option>
                      <option value="pro">pro</option>
                      <option value="enterprise">enterprise</option>
                    </select>
                  </td>
                  <td className="py-3 text-right text-xs text-slate-300">
                    {t.current_period_events.toLocaleString()} / {t.total_events.toLocaleString()}
                    <div className="text-[11px] text-slate-500">
                      Quota: {t.monthly_quota_events.toLocaleString()}
                    </div>
                  </td>
                  <td className="py-3 text-right text-xs text-slate-300">
                    {t.user_count} users · {t.active_api_keys} keys
                  </td>
                  <td className="py-3 text-right">
                    <div className="inline-flex gap-2">
                      {t.status !== "active" ? (
                        <button
                          onClick={() => handleReactivate(t.id)}
                          className="rounded border border-emerald-500/30 bg-emerald-500/10 px-2.5 py-1 text-xs text-emerald-300 hover:bg-emerald-500/20"
                        >
                          Activate
                        </button>
                      ) : (
                        <>
                          <button
                            onClick={() =>
                              setStatusTarget({ tenant: t, nextStatus: "suspended" })
                            }
                            className="rounded border border-amber-500/30 bg-amber-500/10 px-2.5 py-1 text-xs text-amber-300 hover:bg-amber-500/20"
                          >
                            Suspend
                          </button>
                          <button
                            onClick={() =>
                              setStatusTarget({ tenant: t, nextStatus: "archived" })
                            }
                            className="rounded border border-rose-500/30 bg-rose-500/10 px-2.5 py-1 text-xs text-rose-300 hover:bg-rose-500/20"
                          >
                            Archive
                          </button>
                        </>
                      )}
                    </div>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>

      <ConfirmModal
        open={Boolean(statusTarget)}
        title={`Confirm Tenant ${statusTarget?.nextStatus === "archived" ? "Archival" : "Suspension"}`}
        description={`Changing "${statusTarget?.tenant.name}" to ${statusTarget?.nextStatus} restricts ingestion and/or dashboard access. Type the tenant slug to confirm.`}
        expectedInputLabel="Type tenant slug"
        expectedInputValue={statusTarget?.tenant.slug}
        confirmButtonText={`Confirm ${statusTarget?.nextStatus}`}
        onCancel={() => setStatusTarget(null)}
        onConfirm={async (typedSlug) => {
          if (!statusTarget) return;
          await apiFetch(`/api/v1/admin/tenants/${statusTarget.tenant.id}`, {
            method: "PATCH",
            body: JSON.stringify({
              status: statusTarget.nextStatus,
              confirm_slug: typedSlug,
            }),
          });
          setStatusTarget(null);
          loadTenants();
        }}
      />
    </div>
  );
}
