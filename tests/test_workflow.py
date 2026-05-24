"""UOW 05 workflow orchestration verification (Tasks 5.1 / 5.2).

Exercises the pure DAG engine (validation + scheduling) and the workflow runner
(linear pipelines, parallel branches, step-level DENY/HITL) with in-memory fakes
— no live Redis/Postgres — using ``asyncio.run`` to match the existing suite.
"""

import asyncio
from typing import Any

import pytest
from pydantic import ValidationError

from services.workflow.runner import WorkflowRunner
from shared.workflow import (
    WorkflowDefinition,
    child_trace_id,
    is_complete,
    parse_child_trace,
    ready_steps,
    topological_layers,
)


# ---------------------------------------------------------------------------
# Pure DAG engine (Task 5.1)
# ---------------------------------------------------------------------------
def _linear() -> WorkflowDefinition:
    return WorkflowDefinition(
        agent_id="agent-1",
        name="linear",
        steps=[
            {"id": "write", "tool_name": "write_gdrive_file", "arguments": {"x": 1}},
            {"id": "notify", "tool_name": "send_gchat", "depends_on": ["write"]},
        ],
    )


def _diamond() -> WorkflowDefinition:
    return WorkflowDefinition(
        agent_id="agent-1",
        name="diamond",
        steps=[
            {"id": "root", "tool_name": "get_seed"},
            {"id": "left", "tool_name": "write_a", "depends_on": ["root"]},
            {"id": "right", "tool_name": "write_b", "depends_on": ["root"]},
            {"id": "join", "tool_name": "send_summary", "depends_on": ["left", "right"]},
        ],
    )


def test_topological_layers_capture_parallelism() -> None:
    assert topological_layers(_linear()) == [["write"], ["notify"]]
    assert topological_layers(_diamond()) == [["root"], ["left", "right"], ["join"]]


def test_ready_steps_and_completion() -> None:
    wf = _diamond()
    assert [s.id for s in ready_steps(wf, completed=set(), dispatched=set())] == ["root"]
    ready = ready_steps(wf, completed={"root"}, dispatched={"root"})
    assert sorted(s.id for s in ready) == ["left", "right"]  # parallel branch
    assert not is_complete(wf, {"root", "left", "right"})
    assert is_complete(wf, {"root", "left", "right", "join"})


def test_cycle_is_rejected() -> None:
    with pytest.raises(ValidationError):
        WorkflowDefinition(
            agent_id="a",
            steps=[
                {"id": "x", "tool_name": "t", "depends_on": ["y"]},
                {"id": "y", "tool_name": "t", "depends_on": ["x"]},
            ],
        )


def test_unknown_dependency_is_rejected() -> None:
    with pytest.raises(ValidationError):
        WorkflowDefinition(
            agent_id="a",
            steps=[{"id": "x", "tool_name": "t", "depends_on": ["ghost"]}],
        )


def test_duplicate_and_bad_step_ids_are_rejected() -> None:
    with pytest.raises(ValidationError):
        WorkflowDefinition(
            agent_id="a",
            steps=[
                {"id": "dup", "tool_name": "t"},
                {"id": "dup", "tool_name": "t"},
            ],
        )
    with pytest.raises(ValidationError):
        WorkflowDefinition(agent_id="a", steps=[{"id": "bad::id", "tool_name": "t"}])


def test_child_trace_roundtrip() -> None:
    tid = child_trace_id("wf-123", "notify")
    assert parse_child_trace(tid) == ("wf-123", "notify")
    assert parse_child_trace("plain-uuid") is None
    assert parse_child_trace(None) is None


# ---------------------------------------------------------------------------
# Runner orchestration fakes
# ---------------------------------------------------------------------------
class FakeBroker:
    def __init__(self) -> None:
        self.published: list[tuple[str, dict[str, Any]]] = []

    async def publish(self, stream: str, payload: dict[str, Any]) -> str:
        self.published.append((stream, payload))
        return f"{stream}-{len(self.published)}"


class FakeStatusStore:
    def __init__(self) -> None:
        self.records: dict[str, dict[str, Any]] = {}

    async def initialize(self, trace_id: str, **fields: Any) -> None:
        self.records[trace_id] = {"trace_id": trace_id, **fields}

    async def update(self, trace_id: str, **fields: Any) -> None:
        self.records.setdefault(trace_id, {"trace_id": trace_id}).update(fields)

    async def get(self, trace_id: str) -> dict[str, Any] | None:
        return self.records.get(trace_id)


class FakeWorkflowStore:
    def __init__(self) -> None:
        self.records: dict[str, dict[str, Any]] = {}

    async def update(self, workflow_id: str, **fields: Any) -> None:
        self.records.setdefault(workflow_id, {"workflow_id": workflow_id}).update(fields)

    async def list_records(self, *, state: str | None = None, limit: int = 1000):
        return [
            r for r in self.records.values()
            if state is None or r.get("state") == state
        ]


def _runner() -> tuple[WorkflowRunner, FakeBroker, FakeStatusStore, FakeWorkflowStore]:
    broker = FakeBroker()
    status = FakeStatusStore()
    wf_store = FakeWorkflowStore()
    runner = WorkflowRunner(
        broker=broker, workflow_store=wf_store, status_store=status, db=None, http=None
    )
    return runner, broker, status, wf_store


def _submit(runner: WorkflowRunner, wf: WorkflowDefinition, wid: str = "w1") -> None:
    asyncio.run(
        runner._handle_workflow(
            {"workflow_id": wid, "definition": wf.model_dump(mode="json")}
        )
    )


def _dispatched_steps(broker: FakeBroker) -> list[str]:
    """Step ids dispatched onto the agent stream, in order."""
    out = []
    for stream, payload in broker.published:
        parsed = parse_child_trace(payload.get("trace_id"))
        if parsed is not None:
            out.append(parsed[1])
    return out


def _result(wid: str, step: str, output: Any = None) -> dict[str, Any]:
    return {"trace_id": child_trace_id(wid, step), "status": "SUCCESS", "output": output}


# ---------------------------------------------------------------------------
# Runner: linear pipeline (Task 5.1)
# ---------------------------------------------------------------------------
def test_linear_pipeline_chains_steps() -> None:
    runner, broker, _status, wf_store = _runner()
    _submit(runner, _linear())

    # Only the root step is dispatched until it completes.
    assert _dispatched_steps(broker) == ["write"]

    asyncio.run(runner._handle_result(_result("w1", "write", {"file": "id-1"})))
    assert _dispatched_steps(broker) == ["write", "notify"]
    assert wf_store.records["w1"]["state"] == "RUNNING"

    asyncio.run(runner._handle_result(_result("w1", "notify", {"sent": True})))
    rec = wf_store.records["w1"]
    assert rec["state"] == "COMPLETED"
    assert rec["completed"] == {"write": {"file": "id-1"}, "notify": {"sent": True}}


# ---------------------------------------------------------------------------
# Runner: parallel branches (Task 5.1)
# ---------------------------------------------------------------------------
def test_parallel_branches_fan_out_and_aggregate() -> None:
    runner, broker, _status, wf_store = _runner()
    _submit(runner, _diamond())

    # root only, first.
    assert _dispatched_steps(broker) == ["root"]
    asyncio.run(runner._handle_result(_result("w1", "root", {"seed": 1})))

    # left + right become ready together -> dispatched in parallel.
    assert sorted(_dispatched_steps(broker)[1:]) == ["left", "right"]

    asyncio.run(runner._handle_result(_result("w1", "left", {"a": 1})))
    assert "join" not in _dispatched_steps(broker)  # waits on right
    asyncio.run(runner._handle_result(_result("w1", "right", {"b": 2})))
    assert "join" in _dispatched_steps(broker)

    asyncio.run(runner._handle_result(_result("w1", "join", {"ok": True})))
    assert wf_store.records["w1"]["state"] == "COMPLETED"
    assert set(wf_store.records["w1"]["completed"]) == {"root", "left", "right", "join"}


# ---------------------------------------------------------------------------
# Runner: step-level guardrails (Task 5.2)
# ---------------------------------------------------------------------------
def test_step_deny_fails_workflow_fast() -> None:
    runner, broker, _status, wf_store = _runner()
    _submit(runner, _linear())

    asyncio.run(
        runner._handle_verdict(
            {"trace_id": child_trace_id("w1", "write"), "effect": "DENY", "reason": "blocked"}
        )
    )
    rec = wf_store.records["w1"]
    assert rec["state"] == "FAILED"
    assert "write" in rec["failed"]
    # Downstream step is never dispatched after a fail-fast.
    assert _dispatched_steps(broker) == ["write"]


def test_step_hitl_pauses_then_resumes() -> None:
    runner, broker, _status, wf_store = _runner()
    _submit(runner, _linear())

    # Policy parks the step for human approval; the run stays RUNNING.
    asyncio.run(
        runner._handle_verdict(
            {"trace_id": child_trace_id("w1", "write"), "effect": "REQUIRE_APPROVAL"}
        )
    )
    rec = wf_store.records["w1"]
    assert rec["state"] == "RUNNING"
    assert rec["step_states"]["write"] == "AWAITING_APPROVAL"

    # After an admin ALLOW, the released tool result resumes the pipeline.
    asyncio.run(runner._handle_result(_result("w1", "write", {"file": "id-1"})))
    assert _dispatched_steps(broker) == ["write", "notify"]


def test_runner_ignores_non_workflow_events() -> None:
    runner, _broker, _status, wf_store = _runner()
    _submit(runner, _linear())
    # A plain single-shot request shares the verdict/result streams; ignore it.
    asyncio.run(runner._handle_result({"trace_id": "plain-uuid", "status": "SUCCESS"}))
    asyncio.run(runner._handle_verdict({"trace_id": "plain-uuid", "effect": "DENY"}))
    assert wf_store.records["w1"]["state"] == "RUNNING"
