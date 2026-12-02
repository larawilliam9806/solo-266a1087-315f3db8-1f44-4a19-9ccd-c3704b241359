"""One-shot scripted scenarios that drive the same control primitives as the
curl demos. These are convenience wrappers around the manual control endpoints;
the scripted resolves call ``SimCloud.resolve_*`` exactly like the HTTP
control routes do."""

from __future__ import annotations

import asyncio
import time

from .container import Runtime
from .provisioner import submit_drill
from .schemas import DrillCreate, LateSwitchScenarioRequest
from .simcloud import CloudConflict


async def run_late_switch_scenario(
    rt: Runtime, req: LateSwitchScenarioRequest
) -> tuple[dict, dict]:
    zones = rt.settings.zone_names[:2]
    if len(zones) < 2:
        raise ValueError("late-switch scenario requires at least two configured zones")

    payload = DrillCreate(
        name=f"late-scenario-{int(time.time()) % 100000}",
        zones=zones,
        size_gib=req.size_gib,
        create_timeout_seconds=req.create_timeout_seconds,
    )
    drill = await submit_drill(rt, payload)
    store = rt.store
    op_a = drill.attempts[0].create_op_id

    script = {
        "drill_id": drill.id,
        "zone_first": zones[0],
        "zone_second": zones[1],
        "create_op_first": op_a,
        "timeline": (
            f"first create in {zones[0]} stays pending until "
            f"{req.late_success_delay_seconds}s (after the "
            f"{req.create_timeout_seconds}s timeout); "
            f"second create in {zones[1]} is resolved created as soon as it "
            "exists; the late first volume is auto-deleted with a "
            f"{req.delete_delay_seconds}s delete result delay"
        ),
    }

    async def resolve_first_late() -> None:
        await asyncio.sleep(req.late_success_delay_seconds)
        try:
            rt.cloud.resolve_create(op_a, "created")
        except (KeyError, CloudConflict):
            pass  # already resolved/reset by a concurrent control call

    async def resolve_second_when_started() -> None:
        deadline = time.time() + 20
        while time.time() < deadline:
            current = store.get_drill(drill.id)
            if len(current.attempts) >= 2:
                op_b = current.attempts[1].create_op_id
                if op_b:
                    try:
                        rt.cloud.resolve_create(op_b, "created")
                    except (KeyError, CloudConflict):
                        pass
                    return
            await asyncio.sleep(0.05)

    async def resolve_late_delete_when_started() -> None:
        deadline = time.time() + 30
        while time.time() < deadline:
            current = store.get_drill(drill.id)
            first_attempt = current.attempts[0]
            if first_attempt.delete_op_ids:
                dop_id = first_attempt.delete_op_ids[-1]
                await asyncio.sleep(req.delete_delay_seconds)
                try:
                    rt.cloud.resolve_delete(dop_id, "deleted")
                except (KeyError, CloudConflict):
                    pass
                return
            await asyncio.sleep(0.05)

    store.spawn(resolve_first_late())
    store.spawn(resolve_second_when_started())
    store.spawn(resolve_late_delete_when_started())
    return drill.to_dict(), script
