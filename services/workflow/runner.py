"""Workflow runner: a DAG orchestrator over the existing single-step pipeline.

Rather than re-implement policy evaluation, HITL, or tool execution, the runner
*reuses the whole control plane*: each workflow step is dispatched as an ordinary
agent request (under a structured child Trace-ID) onto the agent stream, so it
flows through the policy engine independently (Task 5.2 — step-level ALLOW / DENY
/ HITL). The runner additionally subscribes to the verdict and result streams
(its own consumer group, alongside the gateway egress worker) and:

* advances the workflow as each step's terminal outcome arrives,
* dispatches newly-ready steps — multiple at once for parallel branches
  (Task 5.1), one-after-another for linear pipelines,
* fails the whole run fast if any step is denied or errors,
* aggregates every step output and fires the workflow callback on completion.

Run state is mirrored to the :class:`WorkflowStore` after every transition so a
runner restart rehydrates in-flight runs and keeps reacting to their child
events, and so the gateway polling endpoint + DLQ reaper can inspect progress.
"""

import logging
from typing import Any

import httpx
from pydantic import ValidationError

from services.workflow.store import WorkflowStore
from shared.config import settings
from shared.database import Database
from shared.logging_utils import log_event
from shared.redis_broker import RedisStreamBroker
from shared.workflow import (
    WorkflowDefinition,
    child_trace_id,
    is_complete,
    parse_child_trace,
    ready_steps,
)

logger = logging.getLogger("workflow.runner")

GROUP = "workflow-runner"
RECEIVED_EVENT = "request.received"


class WorkflowRun:
    """In-memory orchestration state for one active workflow run."""

    def __init__(
        self,
        workflow_id: str,
        definition: WorkflowDefinition,
        *,
        state: str = "RUNNING",
    ) -> None:
        self.workflow_id = workflow_id
        self.definition = definition
        self.state = state
        self.dispatched: set[str] = set()
        self.completed: set[str] = set()
        self.outputs: dict[str, Any] = {}
        self.failed: dict[str, str] = {}
        self.step_states: dict[str, str] = {}
        self.error: str | None = None

    def to_record(self) -> dict[str, Any]:
        return {
            "state": self.state,
            "agent_id": self.definition.agent_id,
            "name": self.definition.name,
            "callback_url": (
                str(self.definition.callback_url)
                if self.definition.callback_url
                else None
            ),
            "definition": self.definition.model_dump(mode="json"),
            "completed": self.outputs,
            "failed": self.failed,
            "step_states": self.step_states,
            "total_steps": len(self.definition.steps),
            "completed_count": len(self.completed),
            "error": self.error,
        }

    @classmethod
    def from_record(cls, record: dict[str, Any]) -> "WorkflowRun | None":
        raw = record.get("definition")
        if not isinstance(raw, dict):
            return None
        try:
            definition = WorkflowDefinition.model_validate(raw)
        except ValidationError:
            return None
        run = cls(
            record["workflow_id"],
            definition,
            state=str(record.get("state", "RUNNING")),
        )
        run.outputs = dict(record.get("completed") or {})
        run.completed = set(run.outputs)
        run.failed = dict(record.get("failed") or {})
        run.step_states = dict(record.get("step_states") or {})
        # Any step seen (any state) has already been dispatched onto the bus.
        run.dispatched = set(run.step_states) | run.completed | set(run.failed)
        run.error = record.get("error")
        return run


class WorkflowRunner:
    """Drives workflow DAGs by reusing the single-step request pipeline."""

    def __init__(
        self,
        *,
        broker: RedisStreamBroker,
        workflow_store: WorkflowStore,
        status_store: Any,
        db: Database | None = None,
        http: httpx.AsyncClient | None = None,
    ) -> None:
        self._broker = broker
        self._store = workflow_store
        self._status = status_store
        self._db = db
        self._http = http
        self._runs: dict[str, WorkflowRun] = {}

    # -- persistence / audit / webhook helpers --------------------------

    async def _persist(self, run: WorkflowRun) -> None:
        await self._store.update(run.workflow_id, **run.to_record())

    async def _record_audit(self, event: str, workflow_id: str, **meta: Any) -> None:
        if self._db is None:
            return
        try:
            await self._db.record_audit(event, workflow_id, metadata=meta)
        except Exception:  # audit is best-effort
            logger.debug(
                "audit_skipped", extra={"context": {"workflow_id": workflow_id}}
            )

    async def _dispatch_webhook(self, run: WorkflowRun, body: dict[str, Any]) -> None:
        callback = run.definition.callback_url
        if not callback or self._http is None:
            return
        url = str(callback)
        try:
            resp = await self._http.post(url, json=body)
            log_event(
                logger,
                "workflow_webhook_dispatched",
                workflow_id=run.workflow_id,
                callback_url=url,
                status_code=resp.status_code,
            )
        except Exception as exc:
            logger.error(
                "workflow_webhook_failed",
                extra={
                    "context": {
                        "event": "workflow_error",
                        "workflow_id": run.workflow_id,
                        "callback_url": url,
                        "error": str(exc),
                    }
                },
            )

    # -- step dispatch ---------------------------------------------------

    async def _dispatch_step(self, run: WorkflowRun, step_id: str) -> None:
        """Seed a child status record and publish the step onto the agent bus."""
        step = run.definition.step_map()[step_id]
        trace_id = child_trace_id(run.workflow_id, step_id)

        # Seed the pollable child status record before publishing so policy +
        # egress + the HITL queue all treat it as a first-class request.
        if self._status is not None:
            try:
                await self._status.initialize(
                    trace_id,
                    state="RECEIVED",
                    agent_id=run.definition.agent_id,
                    tool_name=step.tool_name,
                    arguments=step.arguments,
                    callback_url=None,
                    workflow_id=run.workflow_id,
                    workflow_step=step_id,
                )
            except Exception as exc:  # status is best-effort; never block dispatch
                logger.error(
                    "workflow_status_seed_failed",
                    extra={
                        "context": {
                            "event": "workflow_error",
                            "trace_id": trace_id,
                            "error": str(exc),
                        }
                    },
                )

        event = {
            "event_type": RECEIVED_EVENT,
            "trace_id": trace_id,
            "agent_id": run.definition.agent_id,
            "tool_name": step.tool_name,
            "arguments": step.arguments,
            "callback_url": None,
        }
        await self._broker.publish(settings.agent_stream, event)

        run.dispatched.add(step_id)
        run.step_states[step_id] = "DISPATCHED"
        log_event(
            logger,
            "workflow_step_dispatched",
            workflow_id=run.workflow_id,
            step=step_id,
            tool_name=step.tool_name,
            trace_id=trace_id,
        )

    async def _dispatch_ready(self, run: WorkflowRun) -> None:
        """Dispatch every step whose dependencies are now satisfied.

        Returning a *batch* of ready steps is what realizes parallel branches:
        independent steps become ready in the same pass and are fired together.
        """
        if run.state != "RUNNING":
            return
        for step in ready_steps(
            run.definition, completed=run.completed, dispatched=run.dispatched
        ):
            await self._dispatch_step(run, step.id)

    # -- lifecycle transitions ------------------------------------------

    async def _handle_workflow(self, payload: dict[str, Any]) -> None:
        """Accept a submitted blueprint and dispatch its root steps."""
        workflow_id = payload.get("workflow_id")
        definition_raw = payload.get("definition")
        if not workflow_id or not isinstance(definition_raw, dict):
            return
        if workflow_id in self._runs:  # at-least-once delivery: ignore replays
            return
        try:
            definition = WorkflowDefinition.model_validate(definition_raw)
        except ValidationError as exc:
            logger.error(
                "workflow_invalid",
                extra={
                    "context": {
                        "event": "workflow_error",
                        "workflow_id": workflow_id,
                        "error": str(exc),
                    }
                },
            )
            await self._store.update(
                workflow_id, state="FAILED", error=f"invalid blueprint: {exc}"
            )
            return

        run = WorkflowRun(workflow_id, definition)
        self._runs[workflow_id] = run
        await self._persist(run)
        await self._record_audit(
            "WORKFLOW_STARTED",
            workflow_id,
            name=definition.name,
            steps=len(definition.steps),
        )
        log_event(
            logger,
            "workflow_started",
            workflow_id=workflow_id,
            name=definition.name,
            steps=len(definition.steps),
        )
        await self._dispatch_ready(run)
        await self._persist(run)

    async def _handle_verdict(self, payload: dict[str, Any]) -> None:
        parsed = parse_child_trace(payload.get("trace_id"))
        if parsed is None:
            return  # not a workflow step; the egress worker owns it
        workflow_id, step_id = parsed
        run = self._runs.get(workflow_id)
        if run is None:
            return
        effect = str(payload.get("effect", ""))
        if effect == "DENY":
            await self._fail_step(
                run, step_id, payload.get("reason") or "denied by policy"
            )
        elif effect == "REQUIRE_APPROVAL":
            run.step_states[step_id] = "AWAITING_APPROVAL"
            await self._persist(run)
            log_event(
                logger,
                "workflow_step_awaiting_approval",
                workflow_id=workflow_id,
                step=step_id,
            )
        else:  # ALLOW: execution follows on the result stream
            run.step_states[step_id] = "EXECUTING_TOOL"
            await self._persist(run)

    async def _handle_result(self, payload: dict[str, Any]) -> None:
        parsed = parse_child_trace(payload.get("trace_id"))
        if parsed is None:
            return
        workflow_id, step_id = parsed
        run = self._runs.get(workflow_id)
        if run is None:
            return
        status = str(payload.get("status", "")).upper()
        if status == "SUCCESS":
            await self._complete_step(run, step_id, payload.get("output"))
        else:
            await self._fail_step(
                run, step_id, payload.get("error") or "tool execution failed"
            )

    async def _complete_step(
        self, run: WorkflowRun, step_id: str, output: Any
    ) -> None:
        if step_id in run.completed:  # idempotent under at-least-once delivery
            return
        run.completed.add(step_id)
        run.outputs[step_id] = output
        run.step_states[step_id] = "COMPLETED"
        log_event(
            logger,
            "workflow_step_completed",
            workflow_id=run.workflow_id,
            step=step_id,
            completed=len(run.completed),
            total=len(run.definition.steps),
        )
        await self._dispatch_ready(run)
        if is_complete(run.definition, run.completed):
            await self._complete_workflow(run)
        await self._persist(run)

    async def _fail_step(self, run: WorkflowRun, step_id: str, error: str) -> None:
        if step_id in run.failed:
            return
        run.failed[step_id] = error
        run.step_states[step_id] = "FAILED"
        log_event(
            logger,
            "workflow_step_failed",
            workflow_id=run.workflow_id,
            step=step_id,
            error=error,
        )
        # Fail-fast: one denied/errored step terminates the run. Already-running
        # parallel steps may still resolve, but no new steps are dispatched.
        if run.state == "RUNNING":
            run.state = "FAILED"
            run.error = f"step '{step_id}' failed: {error}"
            await self._record_audit(
                "WORKFLOW_FAILED", run.workflow_id, step=step_id, error=error
            )
            await self._dispatch_webhook(
                run,
                {
                    "workflow_id": run.workflow_id,
                    "state": "FAILED",
                    "failed_step": step_id,
                    "error": error,
                    "results": run.outputs,
                },
            )
        await self._persist(run)

    async def _complete_workflow(self, run: WorkflowRun) -> None:
        run.state = "COMPLETED"
        await self._record_audit(
            "WORKFLOW_COMPLETED",
            run.workflow_id,
            steps=len(run.definition.steps),
        )
        log_event(
            logger,
            "workflow_completed",
            workflow_id=run.workflow_id,
            steps=len(run.definition.steps),
        )
        await self._dispatch_webhook(
            run,
            {
                "workflow_id": run.workflow_id,
                "state": "COMPLETED",
                "results": run.outputs,
            },
        )

    # -- stream draining / startup --------------------------------------

    async def rehydrate(self) -> None:
        """Reload in-flight runs so a restart keeps reacting to child events."""
        try:
            records = await self._store.list_records(state="RUNNING")
        except Exception as exc:
            logger.error(
                "workflow_rehydrate_failed",
                extra={"context": {"event": "startup_error", "error": str(exc)}},
            )
            return
        for record in records:
            run = WorkflowRun.from_record(record)
            if run is not None:
                self._runs[run.workflow_id] = run
        if self._runs:
            log_event(logger, "workflow_rehydrated", count=len(self._runs))

    async def _drain(self, stream: str, handler) -> None:
        async for message in self._broker.consume(
            stream, group=GROUP, consumer=settings.service_name
        ):
            try:
                await handler(message.payload)
            except Exception as exc:  # a poison event must not stall the stream
                logger.error(
                    "workflow_handle_failed",
                    extra={
                        "context": {
                            "event": "workflow_error",
                            "stream": stream,
                            "message_id": message.message_id,
                            "error": str(exc),
                        }
                    },
                )
            finally:
                await self._broker.ack(stream, GROUP, message.message_id)

    async def run(self) -> None:
        """Drain the workflow, verdict, and result streams concurrently."""
        import asyncio

        await self.rehydrate()
        log_event(
            logger,
            "workflow_runner_started",
            workflow_stream=settings.workflow_stream,
            verdict_stream=settings.verdict_stream,
            result_stream=settings.result_stream,
            group=GROUP,
        )
        await asyncio.gather(
            self._drain(settings.workflow_stream, self._handle_workflow),
            self._drain(settings.verdict_stream, self._handle_verdict),
            self._drain(settings.result_stream, self._handle_result),
        )
