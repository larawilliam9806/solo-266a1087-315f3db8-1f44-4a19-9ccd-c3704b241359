"""FastAPI application entrypoint for the Kubernetes stateful-Pod
disk-provisioning drill API."""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from . import __version__
from .api import api_router, control_router
from .container import Runtime, build_runtime
from .errors import ApiError, api_error_handler
from .simcloud import CloudConflict
from .store import CapacityError, DrillNotFound, DrillStateConflict

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
)
logger = logging.getLogger("disk-drill")


@asynccontextmanager
async def lifespan(app: FastAPI):
    rt: Runtime = build_runtime()
    app.state.rt = rt
    logger.info(
        "disk-provision drill API %s starting; zone capacities=%s; "
        "create timeout=%.2fs",
        __version__,
        rt.settings.zone_capacities,
        rt.settings.create_timeout_seconds,
    )
    try:
        yield
    finally:
        await rt.store.reset()
        logger.info("disk-provision drill API stopped; background tasks drained")


app = FastAPI(
    title="Kubernetes 有状态 Pod 供盘演练 API",
    description=(
        "FastAPI drill for stateful-Pod PVC provisioning with two capped AZs, "
        "capacity-held-during-wait, timeout failover, guaranteed cleanup of "
        "volumes built by superseded attempts, and StatefulSet scale-down "
        "volume retention with atomic reclaim by a replacement drill "
        "(inherit_from_drill). The `/control` plane drives local fake-cloud "
        "create/delete results."
    ),
    version=__version__,
    lifespan=lifespan,
)

app.add_exception_handler(ApiError, api_error_handler)


@app.exception_handler(DrillNotFound)
async def drill_not_found_handler(request: Request, exc: DrillNotFound) -> JSONResponse:
    return JSONResponse(
        status_code=404,
        content={"error": {"code": "DRILL_NOT_FOUND", "message": str(exc)}},
    )


@app.exception_handler(CapacityError)
async def capacity_handler(request: Request, exc: CapacityError) -> JSONResponse:
    return JSONResponse(
        status_code=409,
        content={
            "error": {
                "code": "NO_CAPACITY",
                "message": str(exc),
                "details": {"zone_free_gib": exc.zone_free},
            }
        },
    )


@app.exception_handler(DrillStateConflict)
async def state_conflict_handler(
    request: Request, exc: DrillStateConflict
) -> JSONResponse:
    return JSONResponse(
        status_code=409,
        content={"error": {"code": "DRILL_STATE_CONFLICT", "message": str(exc)}},
    )


@app.exception_handler(CloudConflict)
async def cloud_conflict_handler(request: Request, exc: CloudConflict) -> JSONResponse:
    return JSONResponse(
        status_code=409,
        content={"error": {"code": "OP_ALREADY_RESOLVED", "message": str(exc)}},
    )


@app.get("/healthz", tags=["meta"], summary="Liveness/readiness probe")
async def healthz() -> dict:
    return {"status": "ok", "service": "disk-provision-drill", "version": __version__}


@app.get("/", tags=["meta"], summary="Service index")
async def index(request: Request) -> dict:
    rt: Runtime | None = getattr(request.app.state, "rt", None)
    return {
        "service": "kubernetes-stateful-pod-disk-drill",
        "version": __version__,
        "docs": "/docs",
        "health": "/healthz",
        "api": {
            "zones": "GET /api/v1/zones",
            "create_drill": "POST /api/v1/drills",
            "reclaim_volume": "POST /api/v1/drills {\"inherit_from_drill\": \"drill-...\"}",
            "get_drill": "GET /api/v1/drills/{id}",
            "list_drills": "GET /api/v1/drills",
            "retentions": "GET /api/v1/retentions",
            "delete_drill": "DELETE /api/v1/drills/{id}?retain_seconds=N",
            "volumes": "GET /api/v1/volumes",
        },
        "control": {
            "policy": "GET/PUT /control/policy",
            "resolve_create": "POST /control/create-ops/{op_id}/resolve",
            "resolve_delete": "POST /control/delete-ops/{op_id}/resolve",
            "list_create_ops": "GET /control/create-ops",
            "list_delete_ops": "GET /control/delete-ops",
            "reset": "POST /control/reset",
            "late_switch_scenario": "POST /control/scenarios/late-switch",
            "snapshot": "GET /control/snapshot",
        },
        "zones": rt.settings.zone_capacities if rt else {},
    }


app.include_router(api_router)
app.include_router(control_router)
