import { ReactNode } from "react";
import { NavLink } from "react-router-dom";
import { api } from "../api";
import { usePoll } from "../hooks";

const NAV = [
  { to: "/dashboard", label: "Dashboard", icon: "▤" },
  { to: "/approvals", label: "Approvals", icon: "⚖" },
  { to: "/terminal", label: "Terminal", icon: "▶" },
  { to: "/onboarding", label: "Onboarding", icon: "✦" },
];

function HealthDot() {
  const { data, error } = usePoll(() => api.health(), 5000);
  const status = error ? "down" : ((data?.status as string) ?? "…");
  const ok = status === "healthy";
  return (
    <div className="flex items-center gap-2 text-xs text-slate-400">
      <span
        className={`h-2.5 w-2.5 rounded-full ${
          ok ? "bg-good" : error ? "bg-bad" : "bg-warn"
        }`}
      />
      gateway: {error ? "unreachable" : status}
    </div>
  );
}

export default function Layout({ children }: { children: ReactNode }) {
  return (
    <div className="flex h-full">
      <aside className="flex w-60 flex-col border-r border-edge bg-panel">
        <div className="border-b border-edge px-5 py-4">
          <div className="text-sm font-semibold tracking-wide text-accent">
            AI TRUST
          </div>
          <div className="text-xs text-slate-400">Control Plane · Admin</div>
        </div>
        <nav className="flex-1 space-y-1 p-3">
          {NAV.map((item) => (
            <NavLink
              key={item.to}
              to={item.to}
              className={({ isActive }) =>
                `flex items-center gap-3 rounded-lg px-3 py-2 text-sm transition-colors ${
                  isActive
                    ? "bg-panel2 text-white"
                    : "text-slate-400 hover:bg-panel2 hover:text-slate-200"
                }`
              }
            >
              <span className="w-4 text-center text-accent">{item.icon}</span>
              {item.label}
            </NavLink>
          ))}
        </nav>
        <div className="border-t border-edge px-5 py-3">
          <HealthDot />
        </div>
      </aside>
      <main className="flex-1 overflow-auto">
        <div className="mx-auto max-w-6xl p-6">{children}</div>
      </main>
    </div>
  );
}
