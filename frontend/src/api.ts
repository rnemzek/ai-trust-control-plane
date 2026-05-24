// Thin fetch wrappers over the gateway API. All paths are relative so the Vite
// dev/preview proxy routes them to the gateway (same-origin, no CORS surprises).
import type {
  ApprovalsResponse,
  Decision,
  MetricsResponse,
  RequestsResponse,
} from "./types";

async function json<T>(res: Response): Promise<T> {
  if (!res.ok) {
    const detail = await res.text().catch(() => "");
    throw new Error(`${res.status} ${res.statusText} ${detail}`.trim());
  }
  return res.json() as Promise<T>;
}

export const api = {
  health: () => fetch("/healthz").then((r) => json<Record<string, unknown>>(r)),

  approvals: () =>
    fetch("/v1/admin/approvals").then((r) => json<ApprovalsResponse>(r)),

  decide: (traceId: string, decision: Decision, decidedBy = "admin") =>
    fetch(`/v1/admin/approvals/${traceId}/decide`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ decision, decided_by: decidedBy }),
    }).then((r) => json<Record<string, unknown>>(r)),

  metrics: () => fetch("/v1/admin/metrics").then((r) => json<MetricsResponse>(r)),

  requests: (limit = 100) =>
    fetch(`/v1/admin/requests?limit=${limit}`).then((r) =>
      json<RequestsResponse>(r)
    ),

  onboardClient: (name: string, email: string) =>
    fetch("/v1/client/onboard", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ name, email }),
    }).then((r) => json<Record<string, string>>(r)),

  registerAgent: (
    registration_token: string,
    name: string,
    capabilities: string[]
  ) =>
    fetch("/v1/agent/register", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ registration_token, name, capabilities }),
    }).then((r) => json<Record<string, unknown>>(r)),

  sendAgentRequest: (
    agent_id: string,
    tool_name: string,
    args: Record<string, unknown>
  ) =>
    fetch("/v1/agent/request", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ agent_id, tool_name, arguments: args }),
    }).then((r) => json<Record<string, unknown>>(r)),
};

// Build the WebSocket URL for the admin shell relative to the current origin so
// it rides the same proxy as the REST calls.
export function shellSocketUrl(token?: string): string {
  const proto = window.location.protocol === "https:" ? "wss" : "ws";
  const base = `${proto}://${window.location.host}/v1/admin/shell`;
  return token ? `${base}?token=${encodeURIComponent(token)}` : base;
}
