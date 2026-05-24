"""Client persona router.

Self-service tenant onboarding (Task 3.1): a prospective tenant posts their
identity and receives a one-time ``registration_token`` used to register agents
against the control plane.
"""

import logging

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, ConfigDict, EmailStr

logger = logging.getLogger("gateway.client")

router = APIRouter(prefix="/v1/client", tags=["client"])


class ClientOnboardRequest(BaseModel):
    """Self-service tenant onboarding payload."""

    model_config = ConfigDict(extra="forbid")

    name: str
    email: EmailStr


class ClientOnboardResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    client_id: str
    name: str
    email: EmailStr
    registration_token: str
    is_active: bool


@router.post("/onboard", response_model=ClientOnboardResponse, status_code=201)
async def onboard_client(
    payload: ClientOnboardRequest, request: Request
) -> ClientOnboardResponse:
    """Onboard a tenant and return its agent registration token."""
    db = getattr(request.app.state, "db", None)
    if db is None:
        raise HTTPException(status_code=503, detail="registry backend unavailable")

    client = await db.onboard_client(name=payload.name, email=str(payload.email))
    logger.info(
        "client_onboarded",
        extra={
            "context": {
                "event": "client_onboard",
                "client_id": str(client["id"]),
                "email": client["email"],
            }
        },
    )
    return ClientOnboardResponse(
        client_id=str(client["id"]),
        name=client["name"],
        email=client["email"],
        registration_token=client["registration_token"],
        is_active=client["is_active"],
    )


@router.get("/ping")
async def ping() -> dict[str, str]:
    """Confirm the client persona surface is mounted and reachable."""
    return {"persona": "client", "status": "ok"}
