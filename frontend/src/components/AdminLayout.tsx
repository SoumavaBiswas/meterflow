import React from "react";
import { NavLink, Outlet, useNavigate } from "react-router-dom";
import {
  Activity,
  BarChart3,
  Building2,
  Cpu,
  Gauge,
  KeyRound,
  LogOut,
  Search,
  ShieldAlert,
  Workflow,
} from "lucide-react";
import { useAuth } from "../context/AuthContext";

const ADMIN_NAV = [
  { to: "/admin", label: "Platform Overview", icon: BarChart3, end: true },
  { to: "/admin/tenants", label: "Tenant Management", icon: Building2 },
  { to: "/admin/usage", label: "Tenant Usage Explorer", icon: Activity },
  { to: "/admin/events", label: "Platform Event Explorer", icon: Search },
  { to: "/admin/health", label: "System Health", icon: Cpu },
  { to: "/admin/kafka", label: "Kafka & Consumers", icon: Workflow },
  { to: "/admin/performance", label: "Performance Lab", icon: Gauge },
  { to: "/admin/api-keys", label: "API Key / Tenant Admin", icon: KeyRound },
];

export function AdminLayout() {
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
            <div className="flex h-9 w-9 items-center justify-center rounded-lg bg-indigo-600 text-white shadow">
              <ShieldAlert className="h-5 w-5" />
            </div>
            <div>
              <div className="text-base font-bold tracking-tight text-white">MeterFlow</div>
              <div className="text-[11px] font-semibold uppercase tracking-wider text-indigo-400">
                Platform Control Plane
              </div>
            </div>
          </div>
        </div>

        <nav className="flex-1 space-y-1 px-3 py-4">
          {ADMIN_NAV.map((item) => {
            const Icon = item.icon;
            return (
              <NavLink
                key={item.to}
                to={item.to}
                end={item.end}
                className={({ isActive }) =>
                  `flex items-center gap-3 rounded-lg px-3 py-2.5 text-sm font-medium transition ${
                    isActive
                      ? "bg-indigo-600/20 text-indigo-300 border border-indigo-500/30"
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
          <div className="rounded-lg border border-indigo-500/25 bg-indigo-950/30 p-3">
            <div className="flex items-center justify-between">
              <span className="rounded bg-indigo-500/20 px-2 py-0.5 text-[10px] font-bold uppercase tracking-wider text-indigo-300">
                platform_admin
              </span>
              <span className="text-[11px] text-amber-300">Audited Session</span>
            </div>
            <div className="mt-2 truncate text-sm font-medium text-white">
              {user?.full_name}
            </div>
            <div className="truncate text-xs text-slate-400">{user?.email}</div>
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
            <span className="inline-flex items-center gap-1.5 rounded-full border border-indigo-500/40 bg-indigo-500/15 px-3 py-1 text-xs font-semibold text-indigo-300">
              Role: Platform Administrator
            </span>
            <span className="text-xs text-slate-400">
              Scope: Platform-wide Operations (All access audited)
            </span>
          </div>
          <div className="text-xs text-slate-400">PostgreSQL RLS: Active</div>
        </header>

        <main className="flex-1 overflow-y-auto p-8">
          <Outlet />
        </main>
      </div>
    </div>
  );
}
