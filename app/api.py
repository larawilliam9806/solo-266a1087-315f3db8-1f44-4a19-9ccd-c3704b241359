"""HTTP routes: the drill resource API (``/api/v1``) and the simulation
control plane (``/control``) used to script create/delete outcomes."""

from __future__ import annotations

import time

from fastapi import APIRouter, Body, Query, Request

from .container import Runtime
from .errors import ApiError
from .provisioner import submit_drill, submit_reclaim, watch_bound_deletion, watch_retention_expiry
from .scenario import run_late_switch_scenario
from .schemas import (
    CreateOpResolve,
    DeleteOpResolve,
    DrillCreate,
    LateSwitchScenarioRequest,
    PolicyUpdate,
    RetentionDeleteRequest,
)
from .simcloud import CloudConflict
from .store import CapacityError, DrillNotFound, DrillStateConflict, ReclaimError

api_router = APIRouter(prefix="/api/v1", tags=["drills"])
control_router = APIRouter(prefix="/control", tags=["simulation-control"])


def _rt(request: Request) -> Runtime:
    return request.app.state.rt


# ------------------------------------------------------------------- health
# (health route itself lives in main.py)


# --------------------------------------------------------------------- zones
@api_router.get("/zones", summary="List AZ capacity ledgers")
async def list_zones(request: Request) -> dict:
    rt = _rt(request)
    return {
        "generated_at": time.time(),
        "zones": rt.store.zone_snapshot(),
    }


# -------------------------------------------------------------------- drills
@api_router.post(
    "/drills",
    status_code=201,
    summary="Submit a stateful-Pod disk provisioning drill",
)
async def create_drill(body: DrillCreate, request: Request) -> dict:
    rt = _rt(request)
    try:
        if body.inherit_from_drill:
            drill = await submit_reclaim(rt, body)
            return {
                "drill": drill.to_dict(),
                "reclaim": {
                    "source_drill_id": body.inherit_from_drill,
                    "volume_id": drill.bound_volume_id,
                    "zone": drill.bound_zone,
                    "size_gib": drill.size_gib,
                    "reused_existing_volume": True,
                    "capacity_occupancy_transferred": True,
                },
            }
        drill = await submit_drill(rt, body)
    except ReclaimError as exc:
        raise ApiError(
            exc.status_code, exc.code, exc.message, details=exc.details
        ) from exc
    except DrillNotFound as exc:
        if body.inherit_from_drill:
            raise ApiError(
                404,
                "DRILL_NOT_FOUND",
                f"source drill {body.inherit_from_drill} does not exist; "
                "cannot reclaim its retained volume",
            ) from exc
        raise ApiError(404, "DRILL_NOT_FOUND", f"drill {exc} does not exist") from exc
    except ValueError as exc:
        raise ApiError(400, "INVALID_REQUEST", str(exc)) from exc
    except CapacityError as exc:
        raise ApiError(
            409,
            "NO_CAPACITY",
            str(exc),
            details={"zone_free_gib": exc.zone_free},
        ) from exc
    return {"drill": drill.to_dict()}


@api_router.get("/drills", summary="List all drills")
async def list_drills(request: Request) -> dict:
    rt = _rt(request)
    return {"drills": [d.to_dict() for d in rt.store.list_drills()]}


@api_router.get("/drills/{drill_id}", summary="Get a drill with attempts/history")
async def get_drill(drill_id: str, request: Request) -> dict:
    rt = _rt(request)
    try:
        drill = rt.store.get_drill(drill_id)
    except DrillNotFound as exc:
        raise ApiError(404, "DRILL_NOT_FOUND", f"drill {drill_id} does not exist") from exc
    return {"drill": drill.to_dict()}


@api_router.get(
    "/retentions",
    summary="List retained volumes with their reclaim deadlines",
)
async def list_retentions(request: Request) -> dict:
    rt = _rt(request)
    return {"retentions": rt.store.list_retentions()}


@api_router.delete(
    "/drills/{drill_id}",
    summary=(
        "Delete the bound volume of a finished drill, or end the drill while "
        "retaining its volume for reclaim (retain_seconds query/body)"
    ),
)
async def delete_drill(
    drill_id: str,
    request: Request,
    retain_seconds: int | None = Query(
        default=None,
        ge=1,
        le=86400,
        description="Keep the bound volume for N seconds before automatic expiry deletion.",
    ),
    body: RetentionDeleteRequest | None = Body(default=None),
) -> dict:
    rt = _rt(request)
    effective_retain = retain_seconds
    if body is not None:
        # A JSON body takes precedence over the query parameter.
        effective_retain = body.retain_seconds

    if effective_retain is not None:
        if effective_retain > rt.settings.retention_max_seconds:
            raise ApiError(
                400,
                "INVALID_REQUEST",
                f"retain_seconds={effective_retain} exceeds server maximum "
                f"RETENTION_MAX_SECONDS={rt.settings.retention_max_seconds}",
            )
        try:
            drill = await rt.store.begin_retention(drill_id, effective_retain)
        except DrillNotFound as exc:
            raise ApiError(
                404, "DRILL_NOT_FOUND", f"drill {drill_id} does not exist"
            ) from exc
        except DrillStateConflict as exc:
            raise ApiError(409, "RETENTION_STATE_CONFLICT", str(exc)) from exc

        watcher = rt.store.spawn(watch_retention_expiry(rt, drill.id))
        rt.store.retention_watchers[drill.id] = watcher
        return {
            "drill": drill.to_dict(),
            "message": (
                f"drill ended; volume {drill.bound_volume_id} retained in "
                f"{drill.bound_zone} until {drill.retention.retain_until_iso} "
                f"({effective_retain}s). Reclaim before the deadline with "
                "POST /api/v1/drills using inherit_from_drill=<drill_id>, the "
                "same size_gib and a zones list containing the original zone; "
                "if unclaimed, the volume is deleted through the normal flow "
                "after the deadline."
            ),
        }

    try:
        drill, attempt, dop, created_new = await rt.store.begin_drill_deletion(drill_id)
    except DrillNotFound as exc:
        raise ApiError(404, "DRILL_NOT_FOUND", f"drill {drill_id} does not exist") from exc
    except DrillStateConflict as exc:
        raise ApiError(409, "DRILL_NOT_BOUND", str(exc)) from exc

    if created_new and attempt is not None and dop is not None:
        rt.store.spawn(
            watch_bound_deletion(rt, drill.id, attempt.id, dop.id)
        )
    return {"drill": drill.to_dict(), "message": "bound volume deletion started"}


# ------------------------------------------------------------------- volumes
@api_router.get("/volumes", summary="List simulated cloud volumes")
async def list_volumes(request: Request) -> dict:
    rt = _rt(request)
    volumes = sorted(rt.cloud.volumes.values(), key=lambda v: v.created_at)
    return {"volumes": [v.to_dict() for v in volumes]}


# --------------------------------------------------------------- control plane
@control_router.get("/policy", summary="Get automatic operation policy")
async def get_policy(request: Request) -> dict:
    return {"policy": _rt(request).cloud.policy_dict()}


@control_router.put("/policy", summary="Set automatic operation policy (new ops only)")
async def put_policy(body: PolicyUpdate, request: Request) -> dict:
    rt = _rt(request)
    policy = rt.cloud.update_policy(body)
    return {"policy": policy.model_dump()}


@control_router.get("/create-ops", summary="List cloud create operations")
async def list_create_ops(request: Request, status: str | None = None) -> dict:
    ops = list(_rt(request).cloud.create_ops.values())
    if status:
        ops = [op for op in ops if op.status == status]
    return {
        "create_operations": [op.to_dict() for op in sorted(ops, key=lambda o: o.created_at)]
    }


@control_router.get("/delete-ops", summary="List cloud delete operations")
async def list_delete_ops(request: Request, status: str | None = None) -> dict:
    ops = list(_rt(request).cloud.delete_ops.values())
    if status:
        ops = [op for op in ops if op.status == status]
    return {
        "delete_operations": [op.to_dict() for op in sorted(ops, key=lambda o: o.created_at)]
    }


@control_router.post(
    "/create-ops/{op_id}/resolve",
    summary="Control a local disk-create result: created or failed",
)
async def resolve_create_op(
    op_id: str, body: CreateOpResolve, request: Request
) -> dict:
    rt = _rt(request)
    try:
        op = rt.cloud.resolve_create(op_id, body.outcome, body.error)
    except KeyError as exc:
        raise ApiError(404, "CREATE_OP_NOT_FOUND", f"create operation {op_id} not found") from exc
    except CloudConflict as exc:
        raise ApiError(409, "OP_ALREADY_RESOLVED", str(exc)) from exc
    return {
        "operation": op.to_dict(),
        "volume": rt.cloud.volumes.get(op.volume_id).to_dict() if op.volume_id else None,
    }


@control_router.post(
    "/delete-ops/{op_id}/resolve",
    summary="Control a local disk-delete result: deleted or failed",
)
async def resolve_delete_op(
    op_id: str, body: DeleteOpResolve, request: Request
) -> dict:
    rt = _rt(request)
    try:
        dop = rt.cloud.resolve_delete(op_id, body.outcome, body.error)
    except KeyError as exc:
        raise ApiError(404, "DELETE_OP_NOT_FOUND", f"delete operation {op_id} not found") from exc
    except CloudConflict as exc:
        raise ApiError(409, "OP_ALREADY_RESOLVED", str(exc)) from exc
    volume = rt.cloud.volumes.get(dop.volume_id)
    return {"operation": dop.to_dict(), "volume": volume.to_dict() if volume else None}


@control_router.post("/reset", summary="Reset all drills, operations and capacity ledgers")
async def reset_state(request: Request) -> dict:
    rt = _rt(request)
    await rt.store.reset()
    return {"reset": True, "zones": rt.store.zone_snapshot()}


@control_router.get("/snapshot", summary="Full debug snapshot of the drill runtime")
async def snapshot(request: Request) -> dict:
    rt = _rt(request)
    return {
        "settings": {
            "zone_capacities": rt.settings.zone_capacities,
            "create_timeout_seconds": rt.settings.create_timeout_seconds,
            "delete_retry_delay_seconds": rt.settings.delete_retry_delay_seconds,
            "wait_poll_seconds": rt.settings.wait_poll_seconds,
            "retention_max_seconds": rt.settings.retention_max_seconds,
        },
        "policy": rt.cloud.policy_dict(),
        "zones": rt.store.zone_snapshot(),
        "drills": [d.to_dict() for d in rt.store.list_drills()],
        "volumes": [v.to_dict() for v in rt.cloud.volumes.values()],
        "create_operations": [o.to_dict() for o in rt.cloud.create_ops.values()],
        "delete_operations": [o.to_dict() for o in rt.cloud.delete_ops.values()],
    }


@control_router.post(
    "/scenarios/late-switch",
    status_code=201,
    summary="One-call scripted late-old-volume-after-failover scenario",
)
async def late_switch_scenario(body: LateSwitchScenarioRequest, request: Request) -> dict:
    rt = _rt(request)
    if body.late_success_delay_seconds <= body.create_timeout_seconds + 0.1:
        raise ApiError(
            400,
            "INVALID_SCENARIO",
            "late_success_delay_seconds must be greater than create_timeout_seconds "
            "so the first attempt times out before its late success arrives",
        )
    try:
        drill, script = await run_late_switch_scenario(rt, body)
    except ValueError as exc:
        raise ApiError(400, "INVALID_SCENARIO", str(exc)) from exc
    return {"drill": drill, "script": script}
