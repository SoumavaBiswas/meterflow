import React from "react";
import { BrowserRouter, Navigate, Route, Routes } from "react-router-dom";
import { AdminLayout } from "./components/AdminLayout";
import { ProtectedRoute } from "./components/ProtectedRoute";
import { TenantLayout } from "./components/TenantLayout";
import { AuthProvider, useAuth } from "./context/AuthContext";
import { LoginPage } from "./pages/LoginPage";
import { AdminApiKeysPage } from "./pages/admin/AdminApiKeysPage";
import { KafkaMonitoringPage } from "./pages/admin/KafkaMonitoringPage";
import { PerformanceLabPage } from "./pages/admin/PerformanceLabPage";
import { PlatformEventExplorerPage } from "./pages/admin/PlatformEventExplorerPage";
import { PlatformOverviewPage } from "./pages/admin/PlatformOverviewPage";
import { SystemHealthPage } from "./pages/admin/SystemHealthPage";
import { TenantManagementPage } from "./pages/admin/TenantManagementPage";
import { TenantUsageExplorerPage } from "./pages/admin/TenantUsageExplorerPage";
import { AccountPlanPage } from "./pages/tenant/AccountPlanPage";
import { IngestionActivityPage } from "./pages/tenant/IngestionActivityPage";
import { TenantApiKeysPage } from "./pages/tenant/TenantApiKeysPage";
import { TenantEventExplorerPage } from "./pages/tenant/TenantEventExplorerPage";
import { TenantOverviewPage } from "./pages/tenant/TenantOverviewPage";
import { UsageAnalyticsPage } from "./pages/tenant/UsageAnalyticsPage";

function RoleIndexRedirect() {
  const { user, loading } = useAuth();
  if (loading) {
    return (
      <div className="flex min-h-screen items-center justify-center bg-slate-950 text-slate-300">
        Loading MeterFlow...
      </div>
    );
  }
  if (!user) return <Navigate to="/login" replace />;
  return (
    <Navigate
      to={user.role === "platform_admin" ? "/admin" : "/tenant"}
      replace
    />
  );
}

export function App() {
  return (
    <AuthProvider>
      <BrowserRouter>
        <Routes>
          <Route path="/login" element={<LoginPage />} />
          <Route path="/" element={<RoleIndexRedirect />} />

          {/* Platform Admin Dashboard (8 pages) */}
          <Route
            path="/admin"
            element={
              <ProtectedRoute allowedRole="platform_admin">
                <AdminLayout />
              </ProtectedRoute>
            }
          >
            <Route index element={<PlatformOverviewPage />} />
            <Route path="tenants" element={<TenantManagementPage />} />
            <Route path="usage" element={<TenantUsageExplorerPage />} />
            <Route path="events" element={<PlatformEventExplorerPage />} />
            <Route path="health" element={<SystemHealthPage />} />
            <Route path="kafka" element={<KafkaMonitoringPage />} />
            <Route path="performance" element={<PerformanceLabPage />} />
            <Route path="api-keys" element={<AdminApiKeysPage />} />
          </Route>

          {/* Tenant User Dashboard (6 pages) */}
          <Route
            path="/tenant"
            element={
              <ProtectedRoute allowedRole="tenant_user">
                <TenantLayout />
              </ProtectedRoute>
            }
          >
            <Route index element={<TenantOverviewPage />} />
            <Route path="analytics" element={<UsageAnalyticsPage />} />
            <Route path="events" element={<TenantEventExplorerPage />} />
            <Route path="ingestion" element={<IngestionActivityPage />} />
            <Route path="api-keys" element={<TenantApiKeysPage />} />
            <Route path="account" element={<AccountPlanPage />} />
          </Route>

          <Route path="*" element={<RoleIndexRedirect />} />
        </Routes>
      </BrowserRouter>
    </AuthProvider>
  );
}

export default App;
