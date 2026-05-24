export interface StatusRecord {
  trace_id: string;
  state: string;
  agent_id?: string;
  tool_name?: string;
  arguments?: Record<string, unknown>;
  effect?: string;
  reason?: string;
  error?: string;
  result?: unknown;
  decided_by?: string;
  decision_source?: string;
  token_footprint?: string | number;
  policy_latency_ms?: string | number;
  created_at?: string;
  updated_at?: string;
}

export interface ApprovalsResponse {
  count: number;
  approvals: StatusRecord[];
}

export interface RequestsResponse {
  count: number;
  requests: StatusRecord[];
}

export interface MetricSample {
  trace_id: string;
  ts: number;
  tool_name?: string;
  effect?: string | null;
  state: string;
  tokens: number;
  latency_ms: number;
  cost_usd: number;
  cumulative_cost_usd: number;
}

export interface MetricsResponse {
  totals: { requests: number; by_state: Record<string, number> };
  policy_distribution: { ALLOW: number; DENY: number; REQUIRE_APPROVAL: number };
  tokens: {
    total: number;
    cumulative_cost_usd: number;
    cost_per_1k_tokens: number;
  };
  latency: { avg_ms: number; max_ms: number };
  samples: MetricSample[];
}

export type Decision = "ALLOW" | "DENY";
