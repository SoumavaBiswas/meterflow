import React, { useEffect, useState } from "react";
import { apiFetch } from "../../api/client";
import { StatusBadge } from "../../components/StatusBadge";
import type { TenantAccount } from "../../types";

export function AccountPlanPage() {
  const [account, setAccount] = useState<TenantAccount | null>(null);

  useEffect(() => {
    apiFetch<TenantAccount>("/api/v1/tenant/account").then(setAccount);
  }, []);

  if (!account) {
    return <div className="text-sm text-slate-400">Loading account information...</div>;
  }

  const pct = Math.min(
    100,
    Math.round((account.current_period_events / Math.max(account.monthly_quota_events, 1)) * 100)
  );

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-2xl font-bold text-white">Account & Plan Information</h1>
        <p className="text-sm text-slate-400">
          Organization details, authenticated user session, and monthly event quota.
        </p>
      </div>

      <div className="grid grid-cols-1 gap-6 lg:grid-cols-2">
        <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-6 space-y-4">
          <div className="flex items-center justify-between">
            <h2 className="text-base font-semibold text-white">Tenant Organization</h2>
            <div className="flex gap-2">
              <StatusBadge value={account.plan} />
              <StatusBadge value={account.status} />
            </div>
          </div>

          <dl className="grid grid-cols-2 gap-4 text-sm">
            <div>
              <dt className="text-xs text-slate-400">Organization Name</dt>
              <dd className="mt-1 font-medium text-white">{account.tenant_name}</dd>
            </div>
            <div>
              <dt className="text-xs text-slate-400">Tenant Slug</dt>
              <dd className="mt-1 font-mono text-emerald-300">{account.tenant_slug}</dd>
            </div>
            <div>
              <dt className="text-xs text-slate-400">Tenant ID</dt>
              <dd className="mt-1 font-mono text-xs text-slate-300">{account.tenant_id}</dd>
            </div>
            <div>
              <dt className="text-xs text-slate-400">Provisioned On</dt>
              <dd className="mt-1 text-slate-300">
                {new Date(account.created_at).toLocaleDateString()}
              </dd>
            </div>
          </dl>

          <div className="border-t border-slate-800 pt-4">
            <div className="flex justify-between text-xs">
              <span className="text-slate-400">Current-Period Quota Usage</span>
              <span className="font-medium text-white">
                {account.current_period_events.toLocaleString()} /{" "}
                {account.monthly_quota_events.toLocaleString()} events ({pct}%)
              </span>
            </div>
            <div className="mt-2 h-2 w-full overflow-hidden rounded-full bg-slate-800">
              <div
                className="h-full rounded-full bg-emerald-500"
                style={{ width: `${pct}%` }}
              />
            </div>
          </div>
        </div>

        <div className="rounded-xl border border-slate-800 bg-slate-900/80 p-6 space-y-4">
          <h2 className="text-base font-semibold text-white">Authenticated User Context</h2>
          <dl className="space-y-3 text-sm">
            <div>
              <dt className="text-xs text-slate-400">Full Name</dt>
              <dd className="mt-1 font-medium text-white">{account.user_full_name}</dd>
            </div>
            <div>
              <dt className="text-xs text-slate-400">Email</dt>
              <dd className="mt-1 text-slate-200">{account.user_email}</dd>
            </div>
            <div>
              <dt className="text-xs text-slate-400">Session Role</dt>
              <dd className="mt-1">
                <span className="rounded bg-emerald-500/20 px-2.5 py-1 font-mono text-xs text-emerald-300">
                  {account.user_role}
                </span>
              </dd>
            </div>
          </dl>
          <p className="rounded-lg border border-slate-800 bg-slate-950/60 p-3 text-xs text-slate-400">
            Tenant isolation is enforced in the backend API and PostgreSQL Row-Level Security (RLS). Plan upgrades or quota overrides are managed by your Platform Administrator.
          </p>
        </div>
      </div>
    </div>
  );
}
