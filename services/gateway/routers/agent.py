"""Agent persona router.

Hosts three surfaces:

* **Registration** (Task 3.1) — mint a secure agent access token under an
  onboarded tenant and persist its capabilities mapping.
* **Async ingress** (Task 3.2) — fast Pydantic verification, stamp an immutable
  ``Trace-ID``, drop a ``request.received`` event onto the broker stream, and
  return ``202 Accepted`` with a tracking token (no synchronous work).
* **Status polling** (Task 3.3) — let synchronous clients read execution
  progress/results back by ``Trace-ID``.
"""

import logging
import uuid
from typing import Any

from fastapi import APIRouter, HTTPException, Request, Response
from pydantic import AnyHttpUrl, BaseModel, ConfigDict, Field

from shared.config import settings
from shared.workflow import WorkflowDefinition

logger = logging.getLogger("gateway.agent")

router = APIRouter(prefix="/v1/agent", tags=["agent"])

TRACE_HEADER = "Trace-ID"
RECEIVED_EVENT = "request.received"
WORKFLOW_EVENT = "workflow.received"


# ---------------------------------------------------------------------------
# Registration (Task 3.1)
# ---------------------------------------------------------------------------
class AgentRegistrationRequest(BaseModel):
    """Self-service agent registration under a previously onboarded tenant."""

    model_config = ConfigDict(extra="forbid")

    registration_token: str
    name: str
    capabilities: list[str] = Field(default_factory=list)


class AgentRegistrationResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    agent_id: str
    name: str
    access_token: str
    capabilities: list[str]
    operational_status: str


@router.post(
    "/register", response_model=AgentRegistrationResponse, status_code=201
)
async def register_agent(
    payload: AgentRegistrationRequest, request: Request
) -> AgentRegistrationResponse:
    """Register an agent, returning its secure access token."""
    db = getattr(request.app.state, "db", None)
    if db is None:
        raise HTTPException(status_code=503, detail="registry backend unavailable")

    client = await db.client_by_token(payload.registration_token)
    if client is None:
        raise HTTPException(status_code=401, detail="invalid registration token")

    agent = await db.register_agent(
        client_id=client["id"],
        name=payload.name,
        capabilities=payload.capabilities,
    )
    capabilities = agent["capabilities"]
    if isinstance(capabilities, str):  # asyncpg may return JSONB as text
        import json

        capabilities = json.loads(capabilities)

    logger.info(
        "agent_registered",
        extra={
            "context": {
                "event": "agent_register",
                "agent_id": str(agent["id"]),
                "client_id": str(client["id"]),
                "name": agent["name"],
            }
        },
    )
    return AgentRegistrationResponse(
        agent_id=str(agent["id"]),
        name=agent["name"],
        access_token=agent["access_token"],
        capabilities=list(capabilities),
        operational_status=agent["operational_status"],
    )


# ---------------------------------------------------------------------------
# Async ingress (Task 3.2)
# ---------------------------------------------------------------------------
class AgentIngressRequest(BaseModel):
    """Loosely-typed agent tool-invocation payload accepted at the edge."""

    model_config = ConfigDict(extra="allow")

    agent_id: str
    tool_name: str
    arguments: dict[str, Any] = Field(default_factory=dict)
    # Optional out-of-band callback the egress worker pushes the result to.
    callback_url: AnyHttpUrl | None = None


class AgentIngressResponse(BaseModel):
    """Acknowledgement returned once an event is accepted into the plane."""

    model_config = ConfigDict(extra="forbid")

    trace_id: str
    status: str
    message_id: str | None = None
    poll_url: str | None = None


async def _ingest(
    payload: AgentIngressRequest, request: Request, response: Response
) -> AgentIngressResponse:
    """Stamp a Trace-ID, seed status, publish the event, ack with 202."""
    trace_id = request.headers.get(TRACE_HEADER) or str(uuid.uuid4())
    response.headers[TRACE_HEADER] = trace_id

    callback_url = str(payload.callback_url) if payload.callback_url else None

    # Seed the pollable status record before publishing so a fast follow-up
    # GET never races ahead of the record's existence.
    status_store = getattr(request.app.state, "status_store", None)
    if status_store is not None:
        try:
            await status_store.initialize(
                trace_id,
                state="RECEIVED",
                agent_id=payload.agent_id,
                tool_name=payload.tool_name,
                arguments=payload.arguments,
                callback_url=callback_url,
            )
        except Exception as exc:  # status is best-effort; never block ingress
            logger.error(
                "status_seed_failed",
                extra={"context": {"event": "ingest_error", "trace_id": trace_id, "error": str(exc)}},
            )

    # Immutable RECEIVED audit row (best-effort).
    db = getattr(request.app.state, "db", None)
    if db is not None:
        try:
            await db.record_audit(
                RECEIVED_EVENT,
                trace_id,
                metadata={
                    "state": "RECEIVED",
                    "agent_id": payload.agent_id,
                    "tool_name": payload.tool_name,
                },
            )
        except Exception:  # audit must never crash the edge
            logger.debug("audit_received_skipped", extra={"context": {"trace_id": trace_id}})

    event = {
        "event_type": RECEIVED_EVENT,
        "trace_id": trace_id,
        "agent_id": payload.agent_id,
        "tool_name": payload.tool_name,
        "arguments": payload.arguments,
        "callback_url": callback_url,
    }

    broker = request.app.state.broker
    message_id: str | None = None
    status = "accepted"
    try:
        message_id = await broker.publish(settings.agent_stream, event)
    except Exception as exc:  # broker outage must not crash the edge
        status = "broker_unavailable"
        response.status_code = 503
        logger.error(
            "ingest_publish_failed",
            extra={"context": {"event": "ingest_error", "trace_id": trace_id, "error": str(exc)}},
        )

    logger.info(
        "agent_request_ingested",
        extra={
            "context": {
                "event": "ingest",
                "trace_id": trace_id,
                "agent_id": payload.agent_id,
                "tool_name": payload.tool_name,
                "stream": settings.agent_stream,
                "message_id": message_id,
                "status": status,
            }
        },
    )

    return AgentIngressResponse(
        trace_id=trace_id,
        status=status,
        message_id=message_id,
        poll_url=f"/v1/agent/request/{trace_id}",
    )


@router.post("/request", response_model=AgentIngressResponse, status_code=202)
async def ingest_agent_request(
    payload: AgentIngressRequest, request: Request, response: Response
) -> AgentIngressResponse:
    """Ingest an agent request and enqueue it for policy evaluation."""
    return await _ingest(payload, request, response)


# Backwards-compatible plural alias retained from UOW 01.
@router.post("/requests", response_model=AgentIngressResponse, status_code=202)
async def ingest_agent_request_legacy(
    payload: AgentIngressRequest, request: Request, response: Response
) -> AgentIngressResponse:
    return await _ingest(payload, request, response)


# ---------------------------------------------------------------------------
# Status polling (Task 3.3)
# ---------------------------------------------------------------------------
@router.get("/request/{trace_id}")
async def get_request_status(trace_id: str, request: Request) -> dict[str, Any]:
    """Return the current lifecycle status / result for a tracked request."""
    status_store = getattr(request.app.state, "status_store", None)
    if status_store is None:
        raise HTTPException(status_code=503, detail="status backend unavailable")

    record = await status_store.get(trace_id)
    if record is None:
        raise HTTPException(status_code=404, detail="unknown trace_id")
    return record


# ---------------------------------------------------------------------------
# Multi-step workflow ingress + polling (UOW 05 Task 5.1)
# ---------------------------------------------------------------------------
class WorkflowSubmitResponse(BaseModel):
    """Acknowledgement returned once a workflow blueprint is accepted."""

    model_config = ConfigDict(extra="forbid")

    workflow_id: str
    status: str
    steps: int
    message_id: str | None = None
    poll_url: str | None = None


@router.post("/workflow", response_model=WorkflowSubmitResponse, status_code=202)
async def submit_workflow(
    payload: WorkflowDefinition, request: Request, response: Response
) -> WorkflowSubmitResponse:
    """Accept a validated DAG blueprint and hand it to the workflow runner.

    Strict validation (unique slug ids, resolvable deps, acyclic) runs at the
    edge via the shared :class:`WorkflowDefinition` schema before any event is
    published, so a malformed blueprint is rejected with ``422`` up front.
    """
    workflow_id = str(uuid.uuid4())
    definition = payload.model_dump(mode="json")

    # Seed the pollable workflow run record before publishing so a fast GET
    # never races ahead of the record's existence.
    wf_store = getattr(request.app.state, "workflow_store", None)
    if wf_store is not None:
        try:
            await wf_store.initialize(
                workflow_id,
                state="SUBMITTED",
                name=payload.name,
                agent_id=payload.agent_id,
                callback_url=str(payload.callback_url) if payload.callback_url else None,
                definition=definition,
                total_steps=len(payload.steps),
                completed_count=0,
            )
        except Exception as exc:  # best-effort; never block submission
            logger.error(
                "workflow_seed_failed",
                extra={"context": {"event": "workflow_error", "workflow_id": workflow_id, "error": str(exc)}},
            )

    db = getattr(request.app.state, "db", None)
    if db is not None:
        try:
            await db.record_audit(
                WORKFLOW_EVENT,
                workflow_id,
                metadata={"state": "SUBMITTED", "name": payload.name, "steps": len(payload.steps)},
            )
        except Exception:
            logger.debug("audit_workflow_skipped", extra={"context": {"workflow_id": workflow_id}})

    event = {
        "event_type": WORKFLOW_EVENT,
        "workflow_id": workflow_id,
        "definition": definition,
    }
    broker = request.app.state.broker
    message_id: str | None = None
    status = "accepted"
    try:
        message_id = await broker.publish(settings.workflow_stream, event)
    except Exception as exc:
        status = "broker_unavailable"
        response.status_code = 503
        logger.error(
            "workflow_publish_failed",
            extra={"context": {"event": "workflow_error", "workflow_id": workflow_id, "error": str(exc)}},
        )

    logger.info(
        "workflow_submitted",
        extra={
            "context": {
                "event": "workflow_submit",
                "workflow_id": workflow_id,
                "name": payload.name,
                "steps": len(payload.steps),
                "stream": settings.workflow_stream,
                "message_id": message_id,
                "status": status,
            }
        },
    )
    return WorkflowSubmitResponse(
        workflow_id=workflow_id,
        status=status,
        steps=len(payload.steps),
        message_id=message_id,
        poll_url=f"/v1/agent/workflow/{workflow_id}",
    )


@router.get("/workflow/{workflow_id}")
async def get_workflow_status(workflow_id: str, request: Request) -> dict[str, Any]:
    """Return the current aggregate run state for a submitted workflow."""
    wf_store = getattr(request.app.state, "workflow_store", None)
    if wf_store is None:
        raise HTTPException(status_code=503, detail="workflow backend unavailable")

    record = await wf_store.get(workflow_id)
    if record is None:
        raise HTTPException(status_code=404, detail="unknown workflow_id")
    return record
