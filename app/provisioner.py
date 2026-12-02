"""Background provisioning orchestration.

Per drill a supervisor drives the current create attempt:

* wait for the cloud create operation or for ``create_timeout_seconds``;
* on a confirmed create -> bind that exact volume to the drill;
* on a confirmed failure -> release that attempt's capacity and fail over;
* on timeout -> mark the attempt ``timed_out`` **without releasing capacity**,
  arm a dedicated "superseded attempt watcher", then reserve a fresh attempt
  in the next runnable zone that has room.

Every superseded attempt keeps a watcher alive for the whole lifetime of its
cloud operation: if the old create later resolves as ``created`` (the late
build), the watcher deletes the orphan volume with retries and only releases
the old zone's capacity after delete is confirmed. If the operation resolves
as ``failed``, capacity is released immediately (nothing was built).
"""

from __future__ import annotations

import asyncio
import logging
import time

from .container import Runtime
from .schemas import DrillCreate
from .store import Attempt, Drill

logger = logging.getLogger("disk-drill.provisioner")

EXHAUSTED_REASON = (
    "提交的所有可运行区都已尝试建盘，且没有在各自超时内取得建成结果；"
    "各旧尝试的迟到结果仍在后台跟踪，确认未建成或删除成功后会归还对应区容量，"
    "可在容量释放后重新提交演练"
)


async def submit_drill(rt: Runtime, payload: DrillCreate) -> Drill:
    """Create the drill record + first attempt and arm its supervisor."""
    drill = await rt.store.create_drill(payload)
    rt.store.spawn(run_supervisor(rt, drill.id))
    return drill


async def submit_reclaim(rt: Runtime, payload: DrillCreate) -> Drill:
    """Claim a retained volume for a replacement drill.

    The returned drill is already ``bound`` to the source volume (no create
    operation, no supervisor); all validation and the atomic claim happen
    inside ``Store.claim_retained_drill``.
    """
    return await rt.store.claim_retained_drill(payload)


async def _wait_create_outcome(op, timeout_seconds: float) -> str:
    """Return ``created``/``failed`` when the op resolves, else ``timeout``."""
    try:
        await asyncio.wait_for(op.event.wait(), timeout=timeout_seconds)
    except asyncio.TimeoutError:
        return "timeout"
    return op.status


async def _failover_or_wait(
    rt: Runtime, drill_id: str, reason: str
) -> tuple[str, Attempt | None]:
    """After an attempt ends, acquire the next attempt.

    Returns ``("next", attempt)`` when a fresh attempt is running,
    ``("failed", None)`` when every submitted zone has been tried and the
    drill is marked failed, or ``("stopped", None)`` when the task was
    cancelled/reset while waiting for capacity.
    """
    store = rt.store
    nxt = await store.start_failover(drill_id, reason=reason)
    if nxt is not None:
        return "next", nxt

    drill = store.get_drill(drill_id)
    tried = {a.zone for a in drill.attempts}
    unattempted = [zone for zone in drill.zones if zone not in tried]
    if not unattempted:
        await store.mark_failed(drill_id, EXHAUSTED_REASON)
        return "failed", None

    # Unattempted zones exist but none currently has room: wait for capacity
    # to free (e.g. a delete completing in another drill).
    await store.mark_waiting_capacity(
        drill_id, f"{reason} 后没有有余量的未尝试可运行区，等待容量释放"
    )
    nxt = await _wait_for_candidate(rt, drill_id)
    if nxt is None:
        return "stopped", None
    await store.mark_provisioning(drill_id)
    return "next", nxt


async def run_supervisor(rt: Runtime, drill_id: str) -> None:
    store = rt.store
    try:
        while True:
            drill = store.get_drill(drill_id)
            if drill.status in ("bound", "failed", "deleted", "cancelled", "deleting"):
                return

            attempt = drill.attempt_by_id(drill.current_attempt_id)  # type: ignore[arg-type]
            op = rt.cloud.create_ops[attempt.create_op_id]  # type: ignore[index]
            timeout = drill.create_timeout_seconds

            outcome = await _wait_create_outcome(op, timeout)

            if outcome == "created":
                volume = rt.cloud.volumes[op.volume_id]  # type: ignore[index]
                await store.bind(drill_id, attempt.id, volume.id)
                logger.info(
                    "drill %s bound to %s in zone %s (attempt %s)",
                    drill_id, volume.id, attempt.zone, attempt.id,
                )
                return

            if outcome == "failed":
                logger.info(
                    "drill %s attempt %s in %s confirmed failed: %s",
                    drill_id, attempt.id, attempt.zone, op.error,
                )
                await store.confirm_create_failed(drill_id, attempt.id, op.error)
                action, _ = await _failover_or_wait(rt, drill_id, "create_failed")
                if action != "next":
                    return
                continue

            # Our wait timed out; the cloud operation is still unknown.
            logger.info(
                "drill %s attempt %s in %s timed out after %.1fs; "
                "keeping %d GiB held and arming late-result watcher",
                drill_id, attempt.id, attempt.zone, timeout, attempt.size_gib,
            )
            await store.mark_timeout(drill_id, attempt.id)
            # The tail watcher owns the old attempt until the cloud op reaches
            # a terminal state and any late volume is cleaned up.
            store.spawn(watch_superseded_attempt(rt, drill_id, attempt.id))

            action, nxt = await _failover_or_wait(rt, drill_id, "create_timeout")
            if action == "next" and nxt is not None:
                logger.info(
                    "drill %s failed over to zone %s (attempt %s)",
                    drill_id, nxt.zone, nxt.id,
                )
            if action != "next":
                return
    except asyncio.CancelledError:
        logger.info("supervisor for drill %s cancelled", drill_id)
        raise
    except Exception:  # noqa: BLE001 - keep the drill observable instead of dying silently
        logger.exception("supervisor for drill %s crashed", drill_id)
        await store.mark_failed(drill_id, "provisioner 内部错误，详见服务日志")


async def _wait_for_candidate(rt: Runtime, drill_id: str) -> Attempt | None:
    while True:
        drill = rt.store.get_drill(drill_id)
        if drill.status == "cancelled":
            return None
        nxt = await rt.store.start_failover(drill_id, reason="capacity_freed")
        if nxt is not None:
            return nxt
        await asyncio.sleep(rt.settings.wait_poll_seconds)


async def watch_superseded_attempt(
    rt: Runtime, drill_id: str, attempt_id: str
) -> None:
    """Follow a timed-out attempt to its cloud outcome and clean up."""
    store = rt.store
    cloud = rt.cloud
    try:
        drill = store.get_drill(drill_id)
        attempt = drill.attempt_by_id(attempt_id)
        op = cloud.create_ops[attempt.create_op_id]  # type: ignore[index]

        # No timeout here: a late build may arrive much later than our wait.
        await op.event.wait()

        if op.status == "failed":
            # Cloud definitively says no volume was created -> safe to return
            # the old zone's capacity.
            await store.confirm_create_failed(drill_id, attempt_id, op.error)
            logger.info(
                "superseded attempt %s in %s confirmed not built; capacity released",
                attempt_id, attempt.zone,
            )
            return

        # Late success: the old attempt actually built a volume. It must be
        # deleted; the old zone's capacity stays held until delete is
        # confirmed.
        volume = cloud.volumes[op.volume_id]  # type: ignore[index]
        await store.mark_late_created(drill_id, attempt_id, volume.id)
        logger.warning(
            "LATE volume %s appeared for superseded attempt %s in zone %s; "
            "deleting it before releasing %s capacity",
            volume.id, attempt_id, attempt.zone, attempt.zone,
        )
        await delete_volume_with_retry(
            rt, drill_id, attempt_id, volume, mode="superseded"
        )
        logger.info(
            "late volume %s of attempt %s deleted; old zone capacity released",
            volume.id, attempt_id,
        )
    except asyncio.CancelledError:
        raise
    except Exception:  # noqa: BLE001
        logger.exception(
            "superseded watcher crashed for drill %s attempt %s", drill_id, attempt_id
        )


async def watch_bound_deletion(
    rt: Runtime,
    drill_id: str,
    attempt_id: str,
    initial_delete_op_id: str,
) -> None:
    """Drive deletion of a user-deleted bound volume to completion."""
    drill = rt.store.get_drill(drill_id)
    attempt = drill.attempt_by_id(attempt_id)
    volume = rt.cloud.volumes.get(attempt.volume_id or "")
    if volume is None:
        await rt.store.confirm_drill_deleted(drill_id, attempt_id)
        return
    dop = rt.cloud.delete_ops[initial_delete_op_id]
    await delete_volume_with_retry(
        rt, drill_id, attempt_id, volume, mode="bound", initial_dop=dop
    )


async def watch_retention_expiry(rt: Runtime, drill_id: str) -> None:
    """Count down a retention window, then run the EXISTING delete flow.

    The task is spawned per retained drill, so one volume's delete waiting
    for a control resolve never blocks another expired retention from
    starting its own delete. A successful claim cancels this task while it is
    still sleeping (and ``begin_retention_expiry`` re-checks the claim state
    under the store lock to close the wake-up race).
    """
    store = rt.store
    try:
        while True:
            drill = store.get_drill(drill_id)
            ret = drill.retention
            if ret is None or ret.state != "active":
                return
            delay = ret.retain_until - time.time()
            if delay <= 0:
                break
            await asyncio.sleep(delay)

        started = await store.begin_retention_expiry(drill_id)
        if started is None:
            logger.info(
                "retention watcher for drill %s: retention no longer active "
                "(claimed/reset); no delete started",
                drill_id,
            )
            return
        _drill, attempt, dop = started
        volume = rt.cloud.volumes[dop.volume_id]
        logger.info(
            "retention deadline for drill %s reached; reusing delete/retry "
            "flow for volume %s",
            drill_id, volume.id,
        )
        await delete_volume_with_retry(
            rt, drill_id, attempt.id, volume, mode="bound", initial_dop=dop
        )
    except asyncio.CancelledError:
        logger.info(
            "retention watcher for drill %s cancelled (volume claimed or reset)",
            drill_id,
        )
        raise
    except Exception:  # noqa: BLE001
        logger.exception("retention watcher crashed for drill %s", drill_id)
    finally:
        store.retention_watchers.pop(drill_id, None)


async def delete_volume_with_retry(
    rt: Runtime,
    drill_id: str,
    attempt_id: str,
    volume,
    mode: str,
    initial_dop=None,
) -> None:
    """Delete ``volume``, retrying on simulated delete failure.

    Capacity is only released by the store transition after a ``deleted``
    result. A failed delete keeps the occupancy and schedules a new delete
    operation after ``delete_retry_delay_seconds``.
    """
    store = rt.store
    cloud = rt.cloud
    dop = initial_dop
    while True:
        if dop is None:
            dop = cloud.start_delete(volume)
            await store.record_delete_started(drill_id, attempt_id, dop.id)

        await dop.event.wait()

        if dop.status == "deleted":
            if mode == "bound":
                await store.confirm_drill_deleted(drill_id, attempt_id)
            else:
                await store.confirm_attempt_cleaned(drill_id, attempt_id)
            return

        # Delete failed (cloud still has the volume): record and retry.
        await store.record_delete_failure(drill_id, attempt_id, dop.error)
        await asyncio.sleep(rt.settings.delete_retry_delay_seconds)
        volume = cloud.volumes[volume.id]
        dop = cloud.start_delete(volume)
        await store.record_delete_started(drill_id, attempt_id, dop.id)
