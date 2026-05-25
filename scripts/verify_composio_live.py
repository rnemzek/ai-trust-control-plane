"""Live Composio provider verification (UOW 06 Task 6.2).

Proves the *abstract* tool adapter -- :class:`ComposioToolProvider`, driven
through the normalized :class:`ExecutionRequest` / :class:`ExecutionResult`
schemas -- executes a real external API request and catches the true JSON
response payload. The provider is backed by the v3 client shim
(:class:`ComposioV3Client`), so this exercises the exact code path the
integrations worker runs when ``COMPOSIO_API_KEY`` is configured.

To avoid hardcoding account ids, the script discovers the first ACTIVE
connected account on the key, picks a safe read-only action for its toolkit,
then runs catalog lookup + execution entirely through the abstract provider.

Usage (repo root, with COMPOSIO_API_KEY in .env / env)::

    python -m scripts.verify_composio_live
    python -m scripts.verify_composio_live --tool SALESFORCE_GET_ORG_LIMITS \\
        --entity-id <composio-user-id>

Exits non-zero if no live key, no ACTIVE account, or the call does not succeed.
"""

import argparse
import asyncio
import json
import sys
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from services.integrations.composio_adapter import build_composio_provider  # noqa: E402
from shared.config import settings  # noqa: E402
from shared.tools_base import ExecutionRequest, ExecutionStatus  # noqa: E402

# Safe, read-only, zero/low-argument actions per toolkit, used when a tool slug
# is not supplied explicitly. All are inspection-only (no state mutation).
SAFE_READONLY: dict[str, str] = {
    "salesforce": "SALESFORCE_GET_ORG_LIMITS",
    "slack": "SLACK_API_TEST",
    "gmail": "GMAIL_GET_PROFILE",
    "github": "GITHUB_GET_THE_AUTHENTICATED_USER",
    "googlecalendar": "GOOGLECALENDAR_GET_CURRENT_DATE_TIME",
}


def _discover_active() -> tuple[str, str]:
    """Return (toolkit_slug, entity_id) for the first ACTIVE connected account."""
    from composio import Composio

    client = Composio(api_key=settings.composio_api_key)
    accounts = client.connected_accounts.list()
    items = getattr(accounts, "items", accounts) or []
    for acct in items:
        d = acct.model_dump() if hasattr(acct, "model_dump") else dict(acct)
        if str(d.get("status")).upper() != "ACTIVE":
            continue
        toolkit = d.get("toolkit") or {}
        tk = toolkit.get("slug") if isinstance(toolkit, dict) else getattr(toolkit, "slug", None)
        entity = d.get("user_id")
        if tk and entity:
            return str(tk).lower(), str(entity)
    raise SystemExit("no ACTIVE connected account found on this Composio key")


async def _main() -> int:
    parser = argparse.ArgumentParser(description="Verify a live Composio call via the adapter.")
    parser.add_argument("--tool", default=None, help="Action slug to execute (default: per-toolkit safe read-only).")
    parser.add_argument("--entity-id", default=None, help="Composio user/entity id (default: auto-discovered).")
    parser.add_argument("--arguments", default="{}", help="JSON object of tool arguments.")
    args = parser.parse_args()

    if not settings.composio_api_key:
        print("COMPOSIO_API_KEY is not configured; nothing to verify.", file=sys.stderr)
        return 2

    tool = args.tool
    entity_id = args.entity_id
    if tool is None or entity_id is None:
        toolkit, discovered_entity = _discover_active()
        entity_id = entity_id or discovered_entity
        if tool is None:
            tool = SAFE_READONLY.get(toolkit)
            if tool is None:
                raise SystemExit(f"no default read-only action mapped for toolkit '{toolkit}'")
        print(f"Discovered ACTIVE account → toolkit={toolkit} entity_id={entity_id}")

    print(f"Verifying via ComposioToolProvider → tool={tool}")
    provider = build_composio_provider(api_key=settings.composio_api_key, entity_id=entity_id)

    # 1) Catalog mapping: native schema → normalized ToolDefinition.
    definition = await provider.get_tool(tool)
    if definition is not None:
        print(f"  catalog: {definition.name} ({definition.provider}) params={len(definition.parameters)}")
    else:
        print("  catalog: (schema not returned; proceeding to execution)")

    # 2) Live execution through the normalized request/result schemas.
    request = ExecutionRequest(
        agent_id="verify-composio",
        tool_name=tool,
        arguments=json.loads(args.arguments),
    )
    result = await provider.execute(request)

    print(f"  status:   {result.status.value}")
    print(f"  provider: {result.provider}  duration_ms={result.duration_ms:.1f}" if result.duration_ms else f"  provider: {result.provider}")
    if result.status is ExecutionStatus.SUCCESS:
        preview = json.dumps(result.output, default=str)
        print(f"  output:   {preview[:600]}{'…' if len(preview) > 600 else ''}")
        print("RESULT: PASS — abstract adapter executed a live call and caught the JSON payload.")
        return 0

    print(f"  error:    {result.error}")
    print("RESULT: FAIL — live execution did not succeed.", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(_main()))
