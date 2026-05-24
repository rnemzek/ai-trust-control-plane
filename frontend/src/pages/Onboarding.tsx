import { useState } from "react";
import { api } from "../api";

// A guided panel that walks the full async circle so the whole plane is
// exercisable from the UI: onboard a tenant, register an agent, then fire a
// request. A mutating tool name (e.g. "send_email") trips the HITL queue.
export default function Onboarding() {
  const [clientName, setClientName] = useState("Acme Corp");
  const [clientEmail, setClientEmail] = useState("ops@acme.io");
  const [regToken, setRegToken] = useState("");
  const [agentName, setAgentName] = useState("billing-bot");
  const [agentId, setAgentId] = useState("");
  const [toolName, setToolName] = useState("send_email");
  const [args, setArgs] = useState('{\n  "to": "cfo@acme.test",\n  "body": "Invoice #42 attached"\n}');
  const [log, setLog] = useState<string[]>([]);

  const append = (line: string) => setLog((l) => [line, ...l].slice(0, 20));

  async function onboard() {
    try {
      const res = await api.onboardClient(clientName, clientEmail);
      setRegToken(res.registration_token);
      append(`✓ client onboarded → token ${res.registration_token.slice(0, 12)}…`);
    } catch (e) {
      append(`✗ onboard: ${(e as Error).message}`);
    }
  }

  async function register() {
    try {
      const res = await api.registerAgent(regToken, agentName, ["email", "files"]);
      setAgentId(String(res.agent_id));
      append(`✓ agent registered → id ${String(res.agent_id).slice(0, 8)}…`);
    } catch (e) {
      append(`✗ register: ${(e as Error).message}`);
    }
  }

  async function fire() {
    try {
      const parsed = JSON.parse(args);
      const res = await api.sendAgentRequest(agentId, toolName, parsed);
      append(`✓ request accepted → trace ${String(res.trace_id).slice(0, 8)}… (check Approvals)`);
    } catch (e) {
      append(`✗ request: ${(e as Error).message}`);
    }
  }

  const field =
    "w-full rounded-lg border border-edge bg-ink px-3 py-1.5 text-sm text-slate-200 outline-none focus:border-accent";

  return (
    <div className="space-y-4">
      <header>
        <h1 className="text-xl font-semibold text-white">End-to-End Driver</h1>
        <p className="text-sm text-slate-400">
          Onboard → register → fire a request. Mutating tools route to the HITL queue.
        </p>
      </header>

      <div className="grid gap-4 md:grid-cols-3">
        <div className="card space-y-3">
          <div className="text-sm font-semibold text-slate-200">1 · Onboard tenant</div>
          <input className={field} value={clientName} onChange={(e) => setClientName(e.target.value)} placeholder="name" />
          <input className={field} value={clientEmail} onChange={(e) => setClientEmail(e.target.value)} placeholder="email" />
          <button className="btn bg-accent/20 text-accent hover:bg-accent/30" onClick={onboard}>
            Onboard
          </button>
          {regToken && <div className="break-all font-mono text-xs text-good">{regToken}</div>}
        </div>

        <div className="card space-y-3">
          <div className="text-sm font-semibold text-slate-200">2 · Register agent</div>
          <input className={field} value={regToken} onChange={(e) => setRegToken(e.target.value)} placeholder="registration token" />
          <input className={field} value={agentName} onChange={(e) => setAgentName(e.target.value)} placeholder="agent name" />
          <button className="btn bg-accent/20 text-accent hover:bg-accent/30" disabled={!regToken} onClick={register}>
            Register
          </button>
          {agentId && <div className="break-all font-mono text-xs text-good">{agentId}</div>}
        </div>

        <div className="card space-y-3">
          <div className="text-sm font-semibold text-slate-200">3 · Fire request</div>
          <input className={field} value={agentId} onChange={(e) => setAgentId(e.target.value)} placeholder="agent id" />
          <input className={field} value={toolName} onChange={(e) => setToolName(e.target.value)} placeholder="tool name" />
          <textarea className={`${field} h-24 font-mono`} value={args} onChange={(e) => setArgs(e.target.value)} />
          <button className="btn bg-accent/20 text-accent hover:bg-accent/30" disabled={!agentId} onClick={fire}>
            Send request
          </button>
        </div>
      </div>

      <div className="card">
        <div className="mb-2 text-sm font-semibold text-slate-200">Activity</div>
        <div className="space-y-1 font-mono text-xs text-slate-300">
          {log.length === 0 && <div className="text-slate-600">No actions yet.</div>}
          {log.map((line, i) => (
            <div key={i}>{line}</div>
          ))}
        </div>
      </div>
    </div>
  );
}
