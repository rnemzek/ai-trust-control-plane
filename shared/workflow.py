"""Provider-agnostic multi-step workflow schemas + DAG primitives (UOW 05).

Defines the normalized blueprint a caller submits to orchestrate several tool
actions as a Directed Acyclic Graph (DAG), plus the pure scheduling helpers the
workflow runner uses to decide which steps are ready to execute. Keeping these
here (rather than inside the workflow service) lets the gateway ingress validate
a blueprint at the edge with the *same* strict schema the runner executes.

A step declares its dependencies via ``depends_on``; the graph supports:

* **Linear pipelines** — each step depends on the previous one, so step N only
  runs after step N-1 succeeds.
* **Parallel branches** — independent steps (no shared dependency edge) are
  dispatched simultaneously and their results aggregated.

Validation is strict and happens at construction time: step ids must be unique
slugs, every ``depends_on`` must reference a declared step, and the graph must be
acyclic. A cyclic or dangling blueprint is rejected before any side effects.
"""

from __future__ import annotations

import re
from typing import Any

from pydantic import (
    AnyHttpUrl,
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)

# Child-trace correlation: a workflow step is dispatched onto the normal agent
# request path under a structured trace id so the existing policy/egress/HITL
# machinery treats it like any other request. The runner parses the parent
# workflow + step back out of this id when it observes verdict/result events.
_CHILD_PREFIX = "wf"
_CHILD_DELIM = "::"

_STEP_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


class WorkflowStep(BaseModel):
    """A single node in the workflow DAG."""

    model_config = ConfigDict(extra="forbid")

    id: str
    tool_name: str
    arguments: dict[str, Any] = Field(default_factory=dict)
    # Ids of steps that must complete successfully before this step runs.
    depends_on: list[str] = Field(default_factory=list)

    @field_validator("id")
    @classmethod
    def _validate_id(cls, value: str) -> str:
        if not _STEP_ID_RE.match(value):
            raise ValueError(
                "step id must be 1-64 chars of [A-Za-z0-9_-] "
                f"(got {value!r}); the '::' delimiter is reserved"
            )
        return value


class WorkflowDefinition(BaseModel):
    """A normalized, validated multi-step workflow blueprint."""

    model_config = ConfigDict(extra="forbid")

    agent_id: str
    name: str = "workflow"
    steps: list[WorkflowStep] = Field(min_length=1)
    # Optional out-of-band callback the runner pushes the aggregate result to.
    callback_url: AnyHttpUrl | None = None

    @model_validator(mode="after")
    def _validate_dag(self) -> WorkflowDefinition:
        ids = [s.id for s in self.steps]
        if len(ids) != len(set(ids)):
            raise ValueError("workflow step ids must be unique")
        id_set = set(ids)
        for step in self.steps:
            for dep in step.depends_on:
                if dep == step.id:
                    raise ValueError(f"step {step.id!r} cannot depend on itself")
                if dep not in id_set:
                    raise ValueError(
                        f"step {step.id!r} depends on unknown step {dep!r}"
                    )
        _assert_acyclic(self.steps)
        return self

    def step_map(self) -> dict[str, WorkflowStep]:
        return {s.id: s for s in self.steps}


def _assert_acyclic(steps: list[WorkflowStep]) -> None:
    """Raise ``ValueError`` if the dependency graph contains a cycle."""
    deps = {s.id: set(s.depends_on) for s in steps}
    # Kahn's algorithm: repeatedly remove nodes with no remaining deps.
    resolved: set[str] = set()
    pending = dict(deps)
    while pending:
        ready = [sid for sid, d in pending.items() if d <= resolved]
        if not ready:
            raise ValueError(
                f"workflow graph has a cycle among steps: {sorted(pending)}"
            )
        for sid in ready:
            resolved.add(sid)
            del pending[sid]


def ready_steps(
    definition: WorkflowDefinition,
    *,
    completed: set[str],
    dispatched: set[str],
) -> list[WorkflowStep]:
    """Return steps whose dependencies are all satisfied and not yet dispatched.

    Returning a *list* (not one step) is what enables parallel branches: every
    independent step that becomes ready in the same pass is dispatched together.
    """
    return [
        step
        for step in definition.steps
        if step.id not in dispatched
        and set(step.depends_on) <= completed
    ]


def is_complete(definition: WorkflowDefinition, completed: set[str]) -> bool:
    """Whether every declared step has completed successfully."""
    return completed >= {s.id for s in definition.steps}


def topological_layers(definition: WorkflowDefinition) -> list[list[str]]:
    """Group step ids into dependency layers (each layer runs in parallel).

    Useful for visualizing the execution plan and asserting parallelism in
    tests: layer 0 has no dependencies, layer N depends only on earlier layers.
    """
    deps = {s.id: set(s.depends_on) for s in definition.steps}
    resolved: set[str] = set()
    layers: list[list[str]] = []
    pending = dict(deps)
    while pending:
        layer = sorted(sid for sid, d in pending.items() if d <= resolved)
        if not layer:  # defensive: validation already rejects cycles
            raise ValueError("workflow graph has a cycle")
        layers.append(layer)
        for sid in layer:
            resolved.add(sid)
            del pending[sid]
    return layers


def child_trace_id(workflow_id: str, step_id: str) -> str:
    """Build the structured child trace id for a workflow step dispatch."""
    return f"{_CHILD_PREFIX}{_CHILD_DELIM}{workflow_id}{_CHILD_DELIM}{step_id}"


def parse_child_trace(trace_id: str | None) -> tuple[str, str] | None:
    """Parse ``(workflow_id, step_id)`` from a child trace id, else ``None``.

    Lets the runner cheaply tell its own dispatched step events apart from
    ordinary single-shot requests sharing the verdict/result streams.
    """
    if not trace_id or not trace_id.startswith(_CHILD_PREFIX + _CHILD_DELIM):
        return None
    parts = trace_id.split(_CHILD_DELIM)
    if len(parts) != 3 or not parts[1] or not parts[2]:
        return None
    return parts[1], parts[2]
