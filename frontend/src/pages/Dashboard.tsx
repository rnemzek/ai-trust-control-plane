import {
  Area,
  AreaChart,
  Bar,
  BarChart,
  CartesianGrid,
  Cell,
  Legend,
  Line,
  LineChart,
  Pie,
  PieChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { api } from "../api";
import { usePoll } from "../hooks";
import type { MetricsResponse } from "../types";

const DIST_COLORS: Record<string, string> = {
  ALLOW: "#34d399",
  DENY: "#f87171",
  REQUIRE_APPROVAL: "#fbbf24",
};

function Stat({
  label,
  value,
  sub,
}: {
  label: string;
  value: string;
  sub?: string;
}) {
  return (
    <div className="card">
      <div className="text-xs uppercase tracking-wide text-slate-400">{label}</div>
      <div className="mt-1 text-2xl font-semibold text-white">{value}</div>
      {sub && <div className="text-xs text-slate-500">{sub}</div>}
    </div>
  );
}

function Panel({
  title,
  children,
}: {
  title: string;
  children: React.ReactNode;
}) {
  return (
    <div className="card">
      <div className="mb-3 text-sm font-semibold text-slate-200">{title}</div>
      <div className="h-56">
        <ResponsiveContainer width="100%" height="100%">
          {children as React.ReactElement}
        </ResponsiveContainer>
      </div>
    </div>
  );
}

const AXIS = { stroke: "#64748b", fontSize: 11 };
const GRID = "#26304a";
const TOOLTIP = {
  contentStyle: {
    background: "#121826",
    border: "1px solid #26304a",
    borderRadius: 8,
    fontSize: 12,
  },
};

export default function Dashboard() {
  const { data, error } = usePoll<MetricsResponse>(() => api.metrics(), 3000);

  const dist = data?.policy_distribution ?? {
    ALLOW: 0,
    DENY: 0,
    REQUIRE_APPROVAL: 0,
  };
  const pie = Object.entries(dist).map(([name, value]) => ({ name, value }));
  const samples = (data?.samples ?? []).map((s, i) => ({
    ...s,
    idx: i + 1,
    label: s.tool_name ?? s.trace_id?.slice(0, 6),
  }));

  return (
    <div className="space-y-4">
      <header>
        <h1 className="text-xl font-semibold text-white">Operations Dashboard</h1>
        <p className="text-sm text-slate-400">
          AI-native telemetry: token velocity, cost, latency, and policy splits.
        </p>
      </header>

      {error && (
        <div className="card text-sm text-bad">Failed to load metrics: {error}</div>
      )}

      <div className="grid grid-cols-2 gap-4 md:grid-cols-4">
        <Stat label="Requests" value={String(data?.totals.requests ?? 0)} />
        <Stat
          label="Tokens"
          value={(data?.tokens.total ?? 0).toLocaleString()}
          sub={`$${data?.tokens.cost_per_1k_tokens ?? 0}/1K`}
        />
        <Stat
          label="Cumulative cost"
          value={`$${(data?.tokens.cumulative_cost_usd ?? 0).toFixed(4)}`}
        />
        <Stat
          label="Avg policy latency"
          value={`${(data?.latency.avg_ms ?? 0).toFixed(2)} ms`}
          sub={`max ${(data?.latency.max_ms ?? 0).toFixed(2)} ms`}
        />
      </div>

      <div className="grid gap-4 md:grid-cols-2">
        <Panel title="Policy distribution (ALLOW / DENY / HITL)">
          <PieChart>
            <Pie
              data={pie}
              dataKey="value"
              nameKey="name"
              innerRadius={45}
              outerRadius={80}
              paddingAngle={2}
            >
              {pie.map((entry) => (
                <Cell key={entry.name} fill={DIST_COLORS[entry.name] ?? "#5b8cff"} />
              ))}
            </Pie>
            <Legend wrapperStyle={{ fontSize: 11 }} />
            <Tooltip {...TOOLTIP} />
          </PieChart>
        </Panel>

        <Panel title="Cumulative execution cost (USD)">
          <AreaChart data={samples}>
            <defs>
              <linearGradient id="cost" x1="0" y1="0" x2="0" y2="1">
                <stop offset="0%" stopColor="#5b8cff" stopOpacity={0.6} />
                <stop offset="100%" stopColor="#5b8cff" stopOpacity={0} />
              </linearGradient>
            </defs>
            <CartesianGrid stroke={GRID} strokeDasharray="3 3" />
            <XAxis dataKey="idx" {...AXIS} />
            <YAxis {...AXIS} />
            <Tooltip {...TOOLTIP} />
            <Area
              type="monotone"
              dataKey="cumulative_cost_usd"
              stroke="#5b8cff"
              fill="url(#cost)"
            />
          </AreaChart>
        </Panel>

        <Panel title="Token footprint per request (velocity)">
          <BarChart data={samples}>
            <CartesianGrid stroke={GRID} strokeDasharray="3 3" />
            <XAxis dataKey="idx" {...AXIS} />
            <YAxis {...AXIS} />
            <Tooltip {...TOOLTIP} />
            <Bar dataKey="tokens" fill="#34d399" radius={[3, 3, 0, 0]} />
          </BarChart>
        </Panel>

        <Panel title="Policy latency overhead (ms)">
          <LineChart data={samples}>
            <CartesianGrid stroke={GRID} strokeDasharray="3 3" />
            <XAxis dataKey="idx" {...AXIS} />
            <YAxis {...AXIS} />
            <Tooltip {...TOOLTIP} />
            <Line
              type="monotone"
              dataKey="latency_ms"
              stroke="#fbbf24"
              dot={false}
            />
          </LineChart>
        </Panel>
      </div>
    </div>
  );
}
