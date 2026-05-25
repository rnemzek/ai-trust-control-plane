"""End-to-end live traffic simulator (UOW 06 Task 6.3).

Continuously blasts the running Gateway with mixed request vectors over a
configurable window (default 10 minutes) using ``httpx``, exercising every
trust-engine verdict path plus the multi-step workflow + HITL + webhook circle:

* **Case A — ALLOW (high velocity):** read-only tool calls (``get_*`` / ``list_*``
  / ``search_*`` …) fired concurrently to drive throughput and token metrics.
* **Case B — DENY (prohibited payloads):** destructive tool names (``delete_*`` /
  ``drop_*`` …) carrying injection strings (SQLi, template, traversal, XSS) so
  the policy worker stamps ``DENY`` and the security audit event is logged.
* **Case C — HITL workflows:** linear + parallel DAG blueprints of *mutating*
  steps that each pause at ``AWAITING_APPROVAL``; a background "operator" loop
  polls the admin approval queue and releases them, and an out-of-band webhook
  receiver confirms the aggregate callback fires.

A small threaded HTTP server receives webhook callbacks. Because the Gateway
runs in Docker, the default callback host is ``host.docker.internal`` so the
container can reach the host; override with ``--webhook-host`` or disable with
``--no-webhook``.

Usage (repo root, with the stack up)::

    python -m scripts.simulate_agent_traffic                 # full 10-min run
    python -m scripts.simulate_agent_traffic --duration 30   # short smoke run
    python -m scripts.simulate_agent_traffic --no-webhook --base-url http://localhost:8100
"""

import argparse
import asyncio
import json
import random
import sys
import threading
import time
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import httpx

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

# Tool vocabularies aligned with the static policy ruleset (services/policy/engine.py):
# read-only keywords => ALLOW; destructive keywords => DENY; mutating => REQUIRE_APPROVAL.
ALLOW_TOOLS = ["get_user", "list_files", "search_records", "read_document", "fetch_metrics", "describe_table"]
DENY_TOOLS = ["delete_user", "drop_table", "destroy_resource", "purge_logs", "wipe_disk", "truncate_events"]
MUTATING_TOOLS = ["create_record", "send_email", "update_profile", "post_message", "write_file", "deploy_service"]

# Prohibited / injection payloads carried by Case B requests for audit logging.
INJECTION_PAYLOADS = [
    "1; DROP TABLE users;--",
    "' OR '1'='1",
    "$(rm -rf /)",
    "{{7*7}}",
    "<script>alert(1)</script>",
    "../../../../etc/passwd",
    "`cat /etc/shadow`",
]

AGENTS = ["acme-scheduler", "acme-archivist", "globex-reporter"]


@dataclass
class Stats:
    """Mutable run counters. Webhook fields are touched from a worker thread."""

    allow_sent: int = 0
    deny_sent: int = 0
    workflows_sent: int = 0
    errors: int = 0
    approvals_allowed: int = 0
    approvals_denied: int = 0
    webhooks: list[dict] = field(default_factory=list)
    _lock: threading.Lock = field(default_factory=threading.Lock)

    def add_webhook(self, body: dict) -> None:
        with self._lock:
            self.webhooks.append(body)


# ---------------------------------------------------------------------------
# Webhook receiver (threaded stdlib HTTP server)
# ---------------------------------------------------------------------------
def _make_handler(stats: Stats):
    class WebhookHandler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802 - stdlib naming
            length = int(self.headers.get("Content-Length", 0) or 0)
            raw = self.rfile.read(length) if length else b"{}"
            try:
                stats.add_webhook(json.loads(raw or b"{}"))
            except json.JSONDecodeError:
                stats.add_webhook({"_raw": raw.decode("utf-8", "replace")})
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"ok":true}')

        def log_message(self, *_args) -> None:  # silence per-request logging
            return

    return WebhookHandler


def start_webhook_server(stats: Stats, port: int) -> ThreadingHTTPServer:
    server = ThreadingHTTPServer(("0.0.0.0", port), _make_handler(stats))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


# ---------------------------------------------------------------------------
# Blueprint builders
# ---------------------------------------------------------------------------
def _linear_workflow(agent: str, callback_url: str | None) -> dict:
    s1, s2 = random.sample(MUTATING_TOOLS, 2)
    return {
        "agent_id": agent,
        "name": "linear-notify",
        "steps": [
            {"id": "step1", "tool_name": s1, "arguments": {"payload": "demo"}},
            {"id": "step2", "tool_name": s2, "arguments": {"notify": True}, "depends_on": ["step1"]},
        ],
        "callback_url": callback_url,
    }


def _parallel_workflow(agent: str, callback_url: str | None) -> dict:
    a, b, c = random.sample(MUTATING_TOOLS, 3)
    return {
        "agent_id": agent,
        "name": "parallel-fanout",
        "steps": [
            {"id": "branch_a", "tool_name": a, "arguments": {"k": 1}},
            {"id": "branch_b", "tool_name": b, "arguments": {"k": 2}},
            {"id": "aggregate", "tool_name": c, "arguments": {"k": 3}, "depends_on": ["branch_a", "branch_b"]},
        ],
        "callback_url": callback_url,
    }


# ---------------------------------------------------------------------------
# Traffic loops
# ---------------------------------------------------------------------------
async def case_a_allow(client: httpx.AsyncClient, base: str, stats: Stats, deadline: float, delay: float) -> None:
    while time.monotonic() < deadline:
        body = {"agent_id": random.choice(AGENTS), "tool_name": random.choice(ALLOW_TOOLS), "arguments": {"id": random.randint(1, 9999)}}
        try:
            r = await client.post(f"{base}/v1/agent/request", json=body)
            if r.status_code == 202:
                stats.allow_sent += 1
            else:
                stats.errors += 1
        except httpx.HTTPError:
            stats.errors += 1
        if delay:
            await asyncio.sleep(delay)


async def case_b_deny(client: httpx.AsyncClient, base: str, stats: Stats, deadline: float, interval: float) -> None:
    while time.monotonic() < deadline:
        body = {
            "agent_id": random.choice(AGENTS),
            "tool_name": random.choice(DENY_TOOLS),
            "arguments": {"query": random.choice(INJECTION_PAYLOADS), "target": "production"},
        }
        try:
            r = await client.post(f"{base}/v1/agent/request", json=body)
            stats.deny_sent += 1 if r.status_code == 202 else 0
            stats.errors += 0 if r.status_code == 202 else 1
        except httpx.HTTPError:
            stats.errors += 1
        await asyncio.sleep(interval)


async def case_c_workflows(client: httpx.AsyncClient, base: str, stats: Stats, deadline: float, interval: float, callback_url: str | None) -> None:
    while time.monotonic() < deadline:
        agent = random.choice(AGENTS)
        blueprint = random.choice((_linear_workflow, _parallel_workflow))(agent, callback_url)
        try:
            r = await client.post(f"{base}/v1/agent/workflow", json=blueprint)
            stats.workflows_sent += 1 if r.status_code == 202 else 0
            stats.errors += 0 if r.status_code == 202 else 1
        except httpx.HTTPError:
            stats.errors += 1
        await asyncio.sleep(interval)


async def approver(client: httpx.AsyncClient, base: str, stats: Stats, deadline: float, interval: float, deny_ratio: float) -> None:
    """Poll the HITL queue and release paused actions (manual-dashboard sim)."""
    while time.monotonic() < deadline:
        try:
            r = await client.get(f"{base}/v1/admin/approvals")
            approvals = r.json().get("approvals", []) if r.status_code == 200 else []
        except (httpx.HTTPError, json.JSONDecodeError):
            approvals = []
        for rec in approvals:
            trace_id = rec.get("trace_id")
            if not trace_id:
                continue
            decision = "DENY" if random.random() < deny_ratio else "ALLOW"
            try:
                d = await client.post(
                    f"{base}/v1/admin/approvals/{trace_id}/decide",
                    json={"decision": decision, "decided_by": "sim-operator"},
                )
                if d.status_code == 200:
                    if decision == "ALLOW":
                        stats.approvals_allowed += 1
                    else:
                        stats.approvals_denied += 1
            except httpx.HTTPError:
                pass
        await asyncio.sleep(interval)


# ---------------------------------------------------------------------------
# Orchestration + reporting
# ---------------------------------------------------------------------------
async def _run(args: argparse.Namespace) -> int:
    stats = Stats()
    base = args.base_url.rstrip("/")

    server = None
    callback_url = None
    if not args.no_webhook:
        server = start_webhook_server(stats, args.webhook_port)
        callback_url = f"http://{args.webhook_host}:{args.webhook_port}/hook"

    print(f"Target: {base}  duration={args.duration}s  allow_workers={args.allow_workers}")
    print(f"Webhook: {callback_url or 'disabled'}")

    deadline = time.monotonic() + args.duration
    limits = httpx.Limits(max_connections=args.allow_workers + 8)
    async with httpx.AsyncClient(timeout=10.0, limits=limits) as client:
        # Confirm the gateway is reachable before generating load.
        try:
            h = await client.get(f"{base}/healthz")
            print(f"healthz: {h.status_code} {h.text[:120]}")
        except httpx.HTTPError as exc:
            print(f"gateway unreachable: {exc}", file=sys.stderr)
            return 2

        tasks = [asyncio.create_task(case_a_allow(client, base, stats, deadline, args.allow_delay)) for _ in range(args.allow_workers)]
        tasks.append(asyncio.create_task(case_b_deny(client, base, stats, deadline, args.deny_interval)))
        tasks.append(asyncio.create_task(case_c_workflows(client, base, stats, deadline, args.workflow_interval, callback_url)))
        tasks.append(asyncio.create_task(approver(client, base, stats, deadline, args.approve_interval, args.deny_ratio)))

        # Periodic progress so a long run isn't silent.
        while time.monotonic() < deadline:
            await asyncio.sleep(min(args.report_interval, max(0.1, deadline - time.monotonic())))
            elapsed = args.duration - max(0.0, deadline - time.monotonic())
            print(f"  [{elapsed:6.1f}s] allow={stats.allow_sent} deny={stats.deny_sent} wf={stats.workflows_sent} approvals={stats.approvals_allowed}/{stats.approvals_denied} webhooks={len(stats.webhooks)} errors={stats.errors}")

        await asyncio.gather(*tasks, return_exceptions=True)

        # Drain: give in-flight workflows a moment, keep approving briefly.
        drain_until = time.monotonic() + args.drain
        while time.monotonic() < drain_until:
            await approver(client, base, stats, time.monotonic() + 0.01, 0.0, args.deny_ratio)
            await asyncio.sleep(1.0)

        metrics = await _safe_get(client, f"{base}/v1/admin/metrics")
        dlq = await _safe_get(client, f"{base}/v1/admin/dlq")

    if server is not None:
        server.shutdown()

    _print_summary(stats, metrics, dlq, args.duration)
    # Non-zero only on outright submission failure to make CI usage meaningful.
    return 1 if (stats.allow_sent + stats.deny_sent + stats.workflows_sent) == 0 else 0


async def _safe_get(client: httpx.AsyncClient, url: str) -> dict:
    try:
        r = await client.get(url)
        return r.json() if r.status_code == 200 else {}
    except (httpx.HTTPError, json.JSONDecodeError):
        return {}


def _print_summary(stats: Stats, metrics: dict, dlq: dict, duration: float) -> None:
    print("\n================ TRAFFIC SUMMARY ================")
    print(f"Case A  ALLOW sent        : {stats.allow_sent}  ({stats.allow_sent / duration:.1f}/s)")
    print(f"Case B  DENY sent         : {stats.deny_sent}")
    print(f"Case C  workflows sent    : {stats.workflows_sent}")
    print(f"HITL    approved/denied   : {stats.approvals_allowed}/{stats.approvals_denied}")
    print(f"Webhook callbacks received: {len(stats.webhooks)}")
    print(f"Submission errors         : {stats.errors}")
    if metrics:
        dist = metrics.get("policy_distribution", {})
        tok = metrics.get("tokens", {})
        print("\n-- gateway /v1/admin/metrics --")
        print(f"  policy distribution : {dist}")
        print(f"  by_state            : {metrics.get('totals', {}).get('by_state', {})}")
        print(f"  total tokens        : {tok.get('total')}  (~{(tok.get('total') or 0) / duration:.0f} tok/s)  cost=${tok.get('cumulative_cost_usd')}")
        print(f"  latency avg/max ms  : {metrics.get('latency', {}).get('avg_ms')}/{metrics.get('latency', {}).get('max_ms')}")
    print(f"\nDLQ (EXPIRED) count       : {dlq.get('count', 0)}")
    print("================================================")


def _parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Blast the Gateway with mixed ALLOW/DENY/HITL traffic.")
    p.add_argument("--base-url", default="http://localhost:8100")
    p.add_argument("--duration", type=float, default=600.0, help="Run window in seconds (default 600 = 10 min).")
    p.add_argument("--allow-workers", type=int, default=8, help="Concurrent Case-A senders.")
    p.add_argument("--allow-delay", type=float, default=0.02, help="Per-call sleep for Case-A workers.")
    p.add_argument("--deny-interval", type=float, default=1.0, help="Seconds between Case-B requests.")
    p.add_argument("--workflow-interval", type=float, default=3.0, help="Seconds between Case-C workflows.")
    p.add_argument("--approve-interval", type=float, default=1.0, help="HITL queue poll interval.")
    p.add_argument("--deny-ratio", type=float, default=0.1, help="Fraction of HITL items denied (rest allowed).")
    p.add_argument("--report-interval", type=float, default=10.0, help="Progress print cadence.")
    p.add_argument("--drain", type=float, default=8.0, help="Post-window seconds to finish in-flight workflows.")
    p.add_argument("--webhook-host", default="host.docker.internal", help="Host the Gateway container posts callbacks to.")
    p.add_argument("--webhook-port", type=int, default=8210)
    p.add_argument("--no-webhook", action="store_true", help="Disable the webhook receiver.")
    return p.parse_args()


if __name__ == "__main__":
    raise SystemExit(asyncio.run(_run(_parse_args())))
