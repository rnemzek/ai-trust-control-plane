const TONE: Record<string, string> = {
  RECEIVED: "bg-slate-600/40 text-slate-200",
  POLICY_CHECKING: "bg-blue-600/30 text-blue-200",
  AWAITING_APPROVAL: "bg-warn/20 text-warn",
  EXECUTING_TOOL: "bg-indigo-600/30 text-indigo-200",
  COMPLETED: "bg-good/20 text-good",
  FAILED: "bg-bad/20 text-bad",
};

export default function StatePill({ state }: { state?: string }) {
  const s = state ?? "UNKNOWN";
  return (
    <span className={`pill ${TONE[s] ?? "bg-slate-700/40 text-slate-300"}`}>
      {s}
    </span>
  );
}
