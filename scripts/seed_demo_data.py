"""Multi-tenant demo data seeder (UOW 06 Task 6.1).

Populates the containerized Postgres with a realistic baseline so the control
plane is non-empty before live traffic is simulated:

* **2 distinct clients** (tenants) onboarded with registration tokens.
* **3 registered agents** spread across those tenants, each carrying a
  ``capabilities`` mapping -- the per-agent tool access-control list that the
  trust engine evaluates against.
* **Initial tool access-control policies** materialized into the immutable
  ``audit_ledger`` as ``policy.seeded`` rows, one per agent, recording the
  effective verdict (``ALLOW`` / ``REQUIRE_APPROVAL`` / ``DENY``) the static
  :class:`PolicyEngine` resolves for every tool the agent may call.

The writes reuse the canonical data-access layer
(:class:`shared.database.Database`), so the same idempotent ``ON CONFLICT``
upserts that back the live onboarding/registration endpoints are exercised --
re-running the seeder is safe and converges to the same state.

Usage (from the repo root, with the stack's Postgres reachable)::

    python -m scripts.seed_demo_data
    python scripts/seed_demo_data.py --database-url postgresql://user:pass@host:5439/db

Connection string resolution order: ``--database-url`` flag, then the
``DATABASE_URL`` environment / ``.env`` setting, then the local compose default
(host-mapped ``localhost:5439``).
"""

import argparse
import asyncio
import os
import sys
from pathlib import Path
from typing import Any

# Allow `python scripts/seed_demo_data.py` (direct) as well as `-m` execution by
# ensuring the repo root is importable for the shared / services packages.
_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from services.policy.engine import PolicyRequest, default_engine  # noqa: E402
from shared.config import settings  # noqa: E402
from shared.database import Database  # noqa: E402

# Local docker-compose maps Postgres to host port 5439 (see docker-compose.yml).
DEFAULT_LOCAL_DSN = "postgresql://tcp_admin:tcp_local_password@localhost:5439/ai_trust_db"

POLICY_SEED_EVENT = "policy.seeded"


# ---------------------------------------------------------------------------
# Seed blueprint: 2 tenants, 3 agents, each with a tool access-control list.
# The chosen tool names intentionally span all three policy effects so the
# seeded baseline exercises ALLOW (read), REQUIRE_APPROVAL (mutating), and
# DENY (destructive) verdicts out of the box.
# ---------------------------------------------------------------------------
SEED_CLIENTS: tuple[dict[str, Any], ...] = (
    {
        "name": "Acme Robotics",
        "email": "ops@acme.example",
        "agents": (
            {
                "name": "acme-scheduler",
                "capabilities": [
                    "calendar.read",        # ALLOW   (read-only)
                    "calendar.create_event",  # APPROVE (mutating)
                    "gmail.send",           # APPROVE (mutating)
                ],
            },
            {
                "name": "acme-archivist",
                "capabilities": [
                    "gdrive.search",        # ALLOW   (read-only)
                    "gdrive.read",          # ALLOW   (read-only)
                    "gdrive.delete_file",   # DENY    (destructive)
                ],
            },
        ),
    },
    {
        "name": "Globex Analytics",
        "email": "data@globex.example",
        "agents": (
            {
                "name": "globex-reporter",
                "capabilities": [
                    "bigquery.read",        # ALLOW   (read-only)
                    "sheets.update",        # APPROVE (mutating)
                    "gchat.post",           # APPROVE (mutating)
                ],
            },
        ),
    },
)


def _resolve_dsn(cli_dsn: str | None) -> str:
    """Pick the connection string from flag, environment, then local default."""
    return cli_dsn or settings.database_url or os.environ.get("DATABASE_URL") or DEFAULT_LOCAL_DSN


def _effective_policy(agent_id: str, capabilities: list[str]) -> dict[str, str]:
    """Resolve the trust engine's verdict for each tool the agent may call."""
    return {
        tool: default_engine.evaluate(
            PolicyRequest(agent_id=agent_id, tool_name=tool)
        ).effect.value
        for tool in capabilities
    }


async def seed(db: Database) -> dict[str, int]:
    """Idempotently write the demo tenants, agents, and policy baseline.

    Returns counts of the rows touched so the caller can print a summary.
    """
    clients_n = agents_n = policies_n = 0

    for client_spec in SEED_CLIENTS:
        client = await db.onboard_client(client_spec["name"], client_spec["email"])
        clients_n += 1
        print(
            f"  client  {client['name']!r:24} "
            f"id={client['id']} token={client['registration_token'][:12]}…"
        )

        for agent_spec in client_spec["agents"]:
            agent = await db.register_agent(
                client_id=client["id"],
                name=agent_spec["name"],
                capabilities=agent_spec["capabilities"],
            )
            agents_n += 1
            agent_id = str(agent["id"])

            effects = _effective_policy(agent_id, agent_spec["capabilities"])
            await db.record_audit(
                POLICY_SEED_EVENT,
                agent_id,
                metadata={
                    "client_id": str(client["id"]),
                    "client_name": client["name"],
                    "agent_name": agent["name"],
                    "capabilities": agent_spec["capabilities"],
                    "effects": effects,
                },
            )
            policies_n += 1

            verdicts = ", ".join(f"{t}→{e}" for t, e in effects.items())
            print(
                f"    agent {agent['name']!r:22} token={agent['access_token'][:12]}…\n"
                f"      policy: {verdicts}"
            )

    return {"clients": clients_n, "agents": agents_n, "policies": policies_n}


async def _main() -> None:
    parser = argparse.ArgumentParser(description="Seed multi-tenant demo data.")
    parser.add_argument(
        "--database-url",
        default=None,
        help="Postgres DSN override (defaults to DATABASE_URL or the local compose mapping).",
    )
    args = parser.parse_args()

    dsn = _resolve_dsn(args.database_url)
    safe_dsn = dsn.split("@")[-1] if "@" in dsn else dsn
    print(f"Seeding demo data → {safe_dsn}")

    db = Database(dsn)
    await db.connect()  # bootstraps the idempotent schema if absent
    try:
        counts = await seed(db)
    finally:
        await db.close()

    print(
        f"Done. clients={counts['clients']} agents={counts['agents']} "
        f"policies={counts['policies']} (idempotent — safe to re-run)."
    )


if __name__ == "__main__":
    asyncio.run(_main())
