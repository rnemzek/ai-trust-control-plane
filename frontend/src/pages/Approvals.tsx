import { useState } from "react";
import { api } from "../api";
import { usePoll } from "../hooks";
import JsonDiff from "../components/JsonDiff";
import type { ApprovalsResponse, Decision, StatusRecord } from "../types";

function Approval({
  record,
  onDecided,
}: {
  record: StatusRecord;
  onDecided: () => void;
}) {
  const [busy, setBusy] = useState<Decision | null>(null);
  const [err, setErr] = useState<string | null>(null);

  async function decide(decision: Decision) {
    setBusy(decision);
    setErr(null);
    try {
      await api.decide(record.trace_id, decision);
      onDecided();
    } catch (e) {
      setErr((e as Error).message);
    } finally {
      setBusy(null);
    }
  }

  return (
    <div className="card space-y-3">
      <div className="flex items-center justify-between">
        <div>
          <div className="font-mono text-sm text-white">
            {record.tool_name ?? "unknown tool"}
          </div>
          <div className="text-xs text-slate-400">
            agent <span className="text-slate-300">{record.agent_id}</span> ·
            trace <span className="text-slate-300">{record.trace_id.slice(0, 8)}</span>
          </div>
        </div>
        <div className="flex gap-2">
          <button
            className="btn bg-good/20 text-good hover:bg-good/30"
            disabled={busy !== null}
            onClick={() => decide("ALLOW")}
          >
            {busy === "ALLOW" ? "Approving…" : "Approve"}
          </button>
          <button
            className="btn bg-bad/20 text-bad hover:bg-bad/30"
            disabled={busy !== null}
            onClick={() => decide("DENY")}
          >
            {busy === "DENY" ? "Denying…" : "Deny"}
          </button>
        </div>
      </div>
      {record.reason && (
        <div className="text-xs text-slate-400">
          policy: <span className="text-warn">{record.reason}</span>
        </div>
      )}
      <JsonDiff before={{}} after={record.arguments ?? {}} />
      {err && <div className="text-xs text-bad">{err}</div>}
    </div>
  );
}

export default function Approvals() {
  const { data, error, refresh } = usePoll<ApprovalsResponse>(
    () => api.approvals(),
    3000
  );
  const approvals = data?.approvals ?? [];

  return (
    <div className="space-y-4">
      <header className="flex items-center justify-between">
        <div>
          <h1 className="text-xl font-semibold text-white">Approval Queue</h1>
          <p className="text-sm text-slate-400">
            Agent actions paused at <code>AWAITING_APPROVAL</code> (human-in-the-loop).
          </p>
        </div>
        <span className="pill bg-warn/20 text-warn">{approvals.length} pending</span>
      </header>

      {error && <div className="card text-sm text-bad">Failed to load: {error}</div>}

      {!error && approvals.length === 0 && (
        <div className="card text-sm text-slate-400">
          Queue is clear — no actions awaiting approval.
        </div>
      )}

      <div className="space-y-4">
        {approvals.map((record) => (
          <Approval key={record.trace_id} record={record} onDecided={refresh} />
        ))}
      </div>
    </div>
  );
}
