"""Pydantic request/response schemas for the drill API."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field


class DrillCreate(BaseModel):
    """Submit a stateful Pod disk-provisioning drill.

    ``zones`` is the ordered list of availability zones the Pod is allowed to
    run in. The first zone with enough free capacity is used for the first
    create attempt; a create timeout/failure may fail over to a later one.
    """

    name: str | None = Field(
        default=None,
        min_length=1,
        max_length=63,
        pattern=r"^[a-z0-9]([a-z0-9-]*[a-z0-9])?$",
        description="StatefulSet/Pod base name; generated when omitted.",
    )
    zones: list[str] = Field(
        ...,
        min_length=1,
        description="Runnable availability zones, in preference order.",
    )
    size_gib: int = Field(..., gt=0, le=10240, description="PVC size in GiB.")
    create_timeout_seconds: float | None = Field(
        default=None, ge=0.2, le=300,
        description="Wait for a create result before failing over; defaults to server setting.",
    )
    inherit_from_drill: str | None = Field(
        default=None,
        max_length=64,
        description=(
            "Old drill id whose retained volume should be taken over by this new "
            "drill (StatefulSet scale-down -> replacement Pod reattaches the same "
            "volume). Requires the same size_gib, the original zone in zones, and "
            "a still-active retention before retain_until; the claim is atomic and "
            "reuses the existing volume id (no new disk is created)."
        ),
    )


class RetentionDeleteRequest(BaseModel):
    """Optional body for ``DELETE /api/v1/drills/{id}``.

    When ``retain_seconds`` is a positive value the bound volume is kept for
    that many seconds instead of being deleted immediately; the drill enters
    ``retained`` with a ``retain_until`` deadline and the zone capacity stays
    occupied for the whole window. The same value may be passed as the
    ``?retain_seconds=`` query parameter.
    """

    retain_seconds: int = Field(
        ..., ge=1, le=86400,
        description="Keep the bound volume for this many seconds before automatic expiry deletion.",
    )


class CreateOpResolve(BaseModel):
    outcome: Literal["created", "failed"]
    error: str | None = Field(default=None, max_length=500)


class DeleteOpResolve(BaseModel):
    outcome: Literal["deleted", "failed"]
    error: str | None = Field(default=None, max_length=500)


class PolicyUpdate(BaseModel):
    """Control the simulated cloud's automatic behaviour for *new* operations.

    ``manual`` (default) means every create/delete operation stays pending
    until a control-plane resolve request drives its result.
    """

    create_mode: Literal["manual", "success", "failure"] = "manual"
    create_delay_seconds: float = Field(default=0.2, ge=0.0, le=300)
    delete_mode: Literal["manual", "success", "failure"] = "manual"
    delete_delay_seconds: float = Field(default=0.1, ge=0.0, le=300)


class LateSwitchScenarioRequest(BaseModel):
    size_gib: int = Field(default=10, gt=0, le=10240)
    create_timeout_seconds: float = Field(default=1.2, ge=0.2, le=60)
    late_success_delay_seconds: float = Field(default=3.0, ge=0.0, le=120)
    delete_delay_seconds: float = Field(default=0.2, ge=0.0, le=120)
