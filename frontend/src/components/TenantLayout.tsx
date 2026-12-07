import React from "react";
import { NavLink, Outlet, useNavigate } from "react-router-dom";
import {
  Activity,
  BarChart3,
  CreditCard,
  KeyRound,
  Layers,
  LogOut,
  Search,
  TrendingUp,
} from "lucide-react";
import { useAuth } from "../context/AuthContext";

const TENANT_NAV = [
  { to: "/tenant", label: "Tenant Overview", icon: BarChart3, end: true },
  { to: "/tenant/analytics", label: "Usage Analytics", icon: TrendingUp },
  { to: "/tenant/events", label: "Event Explorer", icon: Search },
  { to: "/tenant/ingestion", label: "Ingestion Activity", icon: Activity },
  { to: "/tenant/api-keys", label: "API Key Management", icon: KeyRound },
  { to: "/tenant/account", label: "Account / Plan Info", icon: CreditCard },
];

export function TenantLayout() {
  const { user, logout } = useAuth();
  const navigate = useNavigate();

  const handleLogout = async () => {
    await logout();
    navigate("/login");
  };

  return (
    <div className="flex min-h-screen bg-slate-950 text-slate-100">
      <aside className="flex w-68 shrink-0 flex-col border-r border-slate-800/80 bg-slate-900/70">
        <div className="border-b border-slate-800 px-5 py-5">
          <div className="flex items-center gap-2.5">
            <div className="flex h-9 w-9 items-center justify-center rounded-lg bg-emerald-600 text-white shadow">
              <Layers className="h-5 w-5" />
            </div>
            <div>
              <div className="text-base font-bold tracking-tight text-white">MeterFlow</div>
              <div className="text-[11px] font-semibold uppercase tracking-wider text-emerald-400">
                Tenant Workspace
              </div>
            </div>
          </div>
        </div>

        <nav className="flex-1 space-y-1 px-3 py-4">
          {TENANT_NAV.map((item) => {
            const Icon = item.icon;
            return (
              <NavLink
                key={item.to}
                to={item.to}
                end={item.end}
                className={({ isActive }) =>
                  `flex items-center gap-3 rounded-lg px-3 py-2.5 text-sm font-medium transition ${
                    isActive
                      ? "bg-emerald-600/20 text-emerald-300 border border-emerald-500/30"
                      : "text-slate-400 hover:bg-slate-800/70 hover:text-slate-200 border border-transparent"
                  }`
                }
              >
                <Icon className="h-4 w-4 shrink-0" />
                <span>{item.label}</span>
              </NavLink>
            );
          })}
        </nav>

        <div className="border-t border-slate-800 p-4">
          <div className="rounded-lg border border-emerald-500/25 bg-emerald-950/25 p-3">
            <div className="flex items-center justify-between gap-2">
              <span className="rounded bg-emerald-500/20 px-2 py-0.5 text-[10px] font-bold uppercase tracking-wider text-emerald-300">
                tenant_user
              </span>
              <span className="text-[11px] uppercase text-slate-400">
                {user?.tenant_plan || "plan"}
              </span>
            </div>
            <div className="mt-2 truncate text-sm font-semibold text-white">
              {user?.tenant_name}
            </div>
            <div className="truncate text-xs text-slate-300">{user?.full_name}</div>
            <div className="truncate text-[11px] text-slate-400">{user?.email}</div>
          </div>
          <button
            onClick={handleLogout}
            className="mt-3 flex w-full items-center justify-center gap-2 rounded-lg border border-slate-700 px-3 py-2 text-xs font-medium text-slate-300 hover:bg-slate-800 hover:text-white"
          >
            <LogOut className="h-3.5 w-3.5" />
            Sign out
          </button>
        </div>
      </aside>

      <div className="flex min-w-0 flex-1 flex-col">
        <header className="flex items-center justify-between border-b border-slate-800/80 bg-slate-900/40 px-8 py-4">
          <div className="flex items-center gap-3">
            <span className="inline-flex items-center gap-1.5 rounded-full border border-emerald-500/40 bg-emerald-500/15 px-3 py-1 text-xs font-semibold text-emerald-300">
              Tenant: {user?.tenant_name}
            </span>
            <span className="rounded-full border border-slate-700 bg-slate-800/80 px-3 py-1 text-xs text-slate-300">
              Role: Tenant User
            </span>
          </div>
          <div className="text-xs text-slate-400">
            Session-scoped Isolation · Slug: <code>{user?.tenant_slug}</code>
          </div>
        </header>

        <main className="flex-1 overflow-y-auto p-8">
          <Outlet />
        </main>
      </div>
    </div>
  );
}
