"""Rule-based trust policy engine for the decoupled policy worker.

Evaluates a normalized agent request and returns an explicit, deterministic
:class:`PolicyDecision` of ``ALLOW``, ``DENY``, or ``REQUIRE_APPROVAL``
(human-in-the-loop). Evaluation is static and side-effect free: the first
matching rule wins, falling back to a configurable default. Matching depends
only on the action verb (tool name) and the calling agent, so the engine stays
independent of any provider's execution format.
"""

from enum import Enum

from pydantic import BaseModel, ConfigDict, Field


class PolicyEffect(str, Enum):
    """The three explicit outcomes the trust engine can return."""

    ALLOW = "ALLOW"
    DENY = "DENY"
    REQUIRE_APPROVAL = "REQUIRE_APPROVAL"


class PolicyRequest(BaseModel):
    """Minimal normalized input the engine evaluates a verdict against."""

    model_config = ConfigDict(extra="ignore")

    agent_id: str
    tool_name: str


class PolicyDecision(BaseModel):
    """The resolved verdict for an evaluated request."""

    model_config = ConfigDict(extra="forbid")

    effect: PolicyEffect
    reason: str
    matched_rule: str | None = None


class PolicyRule(BaseModel):
    """A single static matching rule.

    A condition left as ``None`` is ignored; all *provided* conditions must
    match for the rule to apply. A rule with no conditions is a catch-all.
    Matching against tool names is case-insensitive.
    """

    model_config = ConfigDict(extra="forbid")

    name: str
    effect: PolicyEffect
    description: str = ""
    # Exact tool-name match (case-insensitive).
    tool_names: frozenset[str] | None = None
    # Substrings; the rule matches if any appears in the tool name.
    tool_keywords: tuple[str, ...] | None = None
    # Restrict the rule to a specific set of agents.
    agent_ids: frozenset[str] | None = None

    def matches(self, request: PolicyRequest) -> bool:
        tool_lower = request.tool_name.lower()

        if self.tool_names is not None:
            if tool_lower not in {n.lower() for n in self.tool_names}:
                return False

        if self.tool_keywords is not None:
            if not any(kw.lower() in tool_lower for kw in self.tool_keywords):
                return False

        if self.agent_ids is not None:
            if request.agent_id not in self.agent_ids:
                return False

        return True


# Static default ruleset, evaluated in order. Destructive intent is denied
# outright; mutating actions require human approval; read-only actions are
# allowed. Anything unmatched falls through to the engine default.
DEFAULT_RULES: tuple[PolicyRule, ...] = (
    PolicyRule(
        name="deny-destructive",
        effect=PolicyEffect.DENY,
        description="Block irreversible/destructive operations.",
        tool_keywords=("delete", "drop", "destroy", "purge", "truncate", "wipe"),
    ),
    PolicyRule(
        name="approve-mutating",
        effect=PolicyEffect.REQUIRE_APPROVAL,
        description="Route state-changing actions through a human reviewer.",
        tool_keywords=(
            "create",
            "update",
            "send",
            "write",
            "post",
            "execute",
            "transfer",
            "pay",
            "deploy",
        ),
    ),
    PolicyRule(
        name="allow-readonly",
        effect=PolicyEffect.ALLOW,
        description="Permit read-only / inspection actions.",
        tool_keywords=("get", "list", "search", "read", "fetch", "describe"),
    ),
)


class PolicyEngine:
    """Evaluates agent requests against an ordered list of static rules."""

    def __init__(
        self,
        rules: tuple[PolicyRule, ...] | None = None,
        default_effect: PolicyEffect = PolicyEffect.REQUIRE_APPROVAL,
    ) -> None:
        # Default to human approval when no rule matches: safe by default.
        self._rules: tuple[PolicyRule, ...] = (
            rules if rules is not None else DEFAULT_RULES
        )
        self._default_effect = default_effect

    @property
    def rules(self) -> tuple[PolicyRule, ...]:
        return self._rules

    def evaluate(self, request: PolicyRequest) -> PolicyDecision:
        """Return the verdict for ``request`` using first-match semantics."""
        for rule in self._rules:
            if rule.matches(request):
                return PolicyDecision(
                    effect=rule.effect,
                    reason=rule.description or f"matched rule '{rule.name}'",
                    matched_rule=rule.name,
                )
        return PolicyDecision(
            effect=self._default_effect,
            reason="no rule matched; applied engine default",
            matched_rule=None,
        )


#: Process-wide default engine instance using the static default ruleset.
default_engine = PolicyEngine()
