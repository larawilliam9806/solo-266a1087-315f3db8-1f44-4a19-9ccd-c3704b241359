"""In-memory drill state, per-zone capacity ledger and background-task registry.

Capacity invariant (enforced under a single asyncio lock):

    zone.held_gib == sum(size_gib of every attempt with capacity_held=True)

An attempt reserves capacity the moment its create call is issued — while the
create result is still pending, while a late volume is being deleted, and
while a bound volume exists. Capacity is released exactly once, and only when

  * the create operation is confirmed failed (nothing was built), or
  * a late-built / deleted volume's delete operation is confirmed deleted.

A successful bind never moves the ledger: the same reservation becomes the
occupancy of the bound PVC/volume.
"""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Optional

from .config import Settings
from .schemas import DrillCreate
from .simcloud import SimCloud

logger = logging.getLogger("disk-drill.store")


def _new_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:10]}"


def iso_utc(ts: float) -> str:
    """Format an epoch timestamp as a UTC ISO-8601 string."""
    return (
        datetime.fromtimestamp(ts, tz=timezone.utc)
        .strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3]
        + "Z"
    )


class DrillNotFound(KeyError):
    """Raised when a drill id does not exist."""


class CapacityError(RuntimeError):
    """No runnable zone can admit a request right now."""

    def __init__(self, message: str, zone_free: dict[str, int] | None = None):
        super().__init__(message)
        self.zone_free = zone_free or {}


class DrillStateConflict(RuntimeError):
    """A transition is not legal for the drill's current state."""


class ReclaimError(RuntimeError):
    """A retained volume cannot be claimed by the new drill.

    Carries the stable API error ``code`` (mapped to an HTTP error response)
    and machine-readable ``details`` explaining the rejected claim. The claim
    path validates everything before mutating state or calling the cloud, so a
    rejection never creates a replacement/empty disk.
    """

    def __init__(
        self,
        code: str,
        message: str,
        status_code: int = 409,
        details: dict | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.status_code = status_code
        self.details = details or {}


@dataclass
class ZoneLedger:
    name: str
    capacity_gib: int
    held_gib: int = 0


@dataclass
class Retention:
    """A bound volume kept after its drill ended (StatefulSet scale-down).

    Lifecycle of ``state``:

      active --claim--> claimed   (successor drill owns the volume; the old
                                   expiry watcher is cancelled)
      active --deadline--> deleting --delete confirmed--> deleted
    """

    retain_seconds: int
    retained_at: float
    retain_until: float
    volume_id: str
    zone: str
    size_gib: int
    state: str = "active"  # active | claimed | deleting | deleted
    claimed_by_drill_id: Optional[str] = None
    claimed_at: Optional[float] = None
    expire_started_at: Optional[float] = None
    deleted_at: Optional[float] = None

    @property
    def retain_until_iso(self) -> str:
        return iso_utc(self.retain_until)

    def to_dict(self) -> dict:
        now = time.time()
        return {
            "retain_seconds": self.retain_seconds,
            "retained_at": self.retained_at,
            "retain_until": self.retain_until,
            "retain_until_iso": self.retain_until_iso,
            "remaining_seconds": round(max(0.0, self.retain_until - now), 3),
            "state": self.state,
            "volume_id": self.volume_id,
            "zone": self.zone,
            "size_gib": self.size_gib,
            "claimed_by_drill_id": self.claimed_by_drill_id,
            "claimed_at": self.claimed_at,
            "expire_started_at": self.expire_started_at,
            "deleted_at": self.deleted_at,
        }


@dataclass
class Attempt:
    id: str
    drill_id: str
    zone: str
    size_gib: int
    seq: int
    reason: str
    state: str = "creating"
    create_op_id: Optional[str] = None
    volume_id: Optional[str] = None
    delete_op_ids: list[str] = field(default_factory=list)
    delete_failures: int = 0
    capacity_held: bool = True
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)

    def touch(self) -> None:
        self.updated_at = time.time()

    def to_dict(self) -> dict:
        return {
            "attempt_id": self.id,
            "seq": self.seq,
            "zone": self.zone,
            "size_gib": self.size_gib,
            "reason": self.reason,
            "state": self.state,
            "create_op_id": self.create_op_id,
            "volume_id": self.volume_id,
            "delete_op_ids": list(self.delete_op_ids),
            "delete_failures": self.delete_failures,
            "capacity_held": self.capacity_held,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }


@dataclass
class Drill:
    id: str
    name: str
    pod: str
    pvc: str
    zones: list[str]
    size_gib: int
    create_timeout_seconds: float
    status: str = "provisioning"
    current_attempt_id: Optional[str] = None
    bound_attempt_id: Optional[str] = None
    bound_volume_id: Optional[str] = None
    bound_zone: Optional[str] = None
    failure_reason: Optional[str] = None
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)
    attempts: list[Attempt] = field(default_factory=list)
    history: list[dict] = field(default_factory=list)
    retention: Optional[Retention] = None

    def touch(self) -> None:
        self.updated_at = time.time()

    def attempt_by_id(self, attempt_id: str) -> Attempt:
        for attempt in self.attempts:
            if attempt.id == attempt_id:
                return attempt
        raise DrillNotFound(f"attempt {attempt_id} not found on drill {self.id}")

    def latest_attempt(self) -> Attempt:
        return self.attempts[-1]

    def log(self, event: str, detail: dict | None = None) -> None:
        self.history.append(
            {"ts": time.time(), "event": event, "detail": detail or {}}
        )
        self.touch()

    def to_dict(self) -> dict:
        return {
            "drill_id": self.id,
            "name": self.name,
            "pod": self.pod,
            "pvc": self.pvc,
            "zones": list(self.zones),
            "size_gib": self.size_gib,
            "create_timeout_seconds": self.create_timeout_seconds,
            "status": self.status,
            "current_attempt_id": self.current_attempt_id,
            "bound_attempt_id": self.bound_attempt_id,
            "bound_volume_id": self.bound_volume_id,
            "bound_zone": self.bound_zone,
            "failure_reason": self.failure_reason,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "attempts": [a.to_dict() for a in self.attempts],
            "history": list(self.history),
            "retention": self.retention.to_dict() if self.retention is not None else None,
        }


class Store:
    def __init__(self, settings: Settings, cloud: SimCloud) -> None:
        self.settings = settings
        self.cloud = cloud
        self.zones: dict[str, ZoneLedger] = {
            name: ZoneLedger(name=name, capacity_gib=cap)
            for name, cap in settings.zone_capacities.items()
        }
        self.drills: dict[str, Drill] = {}
        self.lock = asyncio.Lock()
        self._tasks: set[asyncio.Task] = set()
        # drill_id -> expiry watcher task for drills ended with retain_seconds.
        # A successful claim cancels the old source drill's watcher so the old
        # cleanup path can never delete a volume the successor now owns.
        self.retention_watchers: dict[str, asyncio.Task] = {}
        self._name_counter = 0

    # ------------------------------------------------------------- task registry
    def spawn(self, coro) -> asyncio.Task:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    async def cancel_background_tasks(self) -> None:
        tasks = [t for t in list(self._tasks) if not t.done()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._tasks.clear()

    # ----------------------------------------------------------------- queries
    def get_drill(self, drill_id: str) -> Drill:
        drill = self.drills.get(drill_id)
        if drill is None:
            raise DrillNotFound(drill_id)
        return drill

    def list_drills(self) -> list[Drill]:
        return sorted(self.drills.values(), key=lambda d: d.created_at)

    def zone_snapshot(self) -> list[dict]:
        rows = []
        for name, zone in self.zones.items():
            occupancy: list[dict] = []
            for drill in self.drills.values():
                for attempt in drill.attempts:
                    if attempt.zone == name and attempt.capacity_held:
                        occupancy.append(
                            {
                                "drill_id": drill.id,
                                "drill_name": drill.name,
                                "attempt_id": attempt.id,
                                "size_gib": attempt.size_gib,
                                "attempt_state": attempt.state,
                            }
                        )
            rows.append(
                {
                    "zone": name,
                    "capacity_gib": zone.capacity_gib,
                    "held_gib": zone.held_gib,
                    "free_gib": zone.capacity_gib - zone.held_gib,
                    "occupancy": occupancy,
                }
            )
        return rows

    def ledger_totals(self) -> dict[str, int]:
        return {name: z.held_gib for name, z in self.zones.items()}

    # ------------------------------------------------------------- selection
    def _select_zone_locked(
        self, zones: list[str], size_gib: int, excluded: set[str]
    ) -> Optional[str]:
        for name in zones:
            if name in excluded:
                continue
            zone = self.zones.get(name)
            if zone is None:
                continue
            if zone.held_gib + size_gib <= zone.capacity_gib:
                return name
        return None

    def _free_map_locked(self) -> dict[str, int]:
        return {name: z.capacity_gib - z.held_gib for name, z in self.zones.items()}

    # ----------------------------------------------------------------- create
    async def create_drill(self, payload: DrillCreate) -> Drill:
        async with self.lock:
            unknown = [z for z in payload.zones if z not in self.zones]
            if unknown:
                raise ValueError(f"unknown zone(s): {unknown}")
            if len(set(payload.zones)) != len(payload.zones):
                raise ValueError("zones must not contain duplicates")
            size = payload.size_gib
            candidate = self._select_zone_locked(payload.zones, size, excluded=set())
            if candidate is None:
                raise CapacityError(
                    "no runnable zone has enough free capacity for this PVC",
                    zone_free=self._free_map_locked(),
                )

            self._name_counter += 1
            if payload.name:
                name = payload.name
            else:
                name = f"statefulpod-{self._name_counter:03d}-{uuid.uuid4().hex[:6]}"
            drill = Drill(
                id=_new_id("drill"),
                name=name,
                pod=f"statefulset/{name}",
                pvc=f"pvc/{name}",
                zones=list(payload.zones),
                size_gib=size,
                create_timeout_seconds=(
                    payload.create_timeout_seconds
                    or self.settings.create_timeout_seconds
                ),
            )
            self.drills[drill.id] = drill
            attempt = self._reserve_attempt_locked(drill, candidate, reason="initial")
            drill.log(
                "submitted",
                {
                    "zones": drill.zones,
                    "size_gib": size,
                    "selected_zone": candidate,
                    "attempt_id": attempt.id,
                    "create_op_id": attempt.create_op_id,
                    "create_timeout_seconds": drill.create_timeout_seconds,
                },
            )
            return drill

    def _reserve_attempt_locked(
        self, drill: Drill, zone_name: str, reason: str
    ) -> Attempt:
        zone = self.zones[zone_name]
        if zone.held_gib + drill.size_gib > zone.capacity_gib:
            # Defensive: callers must have selected via _select_zone_locked.
            raise CapacityError(
                f"zone {zone_name} over capacity", zone_free=self._free_map_locked()
            )
        zone.held_gib += drill.size_gib
        attempt = Attempt(
            id=_new_id("att"),
            drill_id=drill.id,
            zone=zone_name,
            size_gib=drill.size_gib,
            seq=len(drill.attempts) + 1,
            reason=reason,
            create_op_id=None,
        )
        op = self.cloud.start_create(zone_name, drill.size_gib)
        attempt.create_op_id = op.id
        drill.attempts.append(attempt)
        drill.current_attempt_id = attempt.id
        drill.status = "provisioning"
        drill.failure_reason = None
        attempt.touch()
        return attempt

    async def start_failover(
        self, drill_id: str, reason: str
    ) -> Optional[Attempt]:
        """Reserve a new attempt in the next not-yet-tried runnable zone that
        currently has room. Returns None when no such zone exists."""
        async with self.lock:
            drill = self.drills.get(drill_id)
            if drill is None:
                raise DrillNotFound(drill_id)
            tried = {a.zone for a in drill.attempts}
            candidate = self._select_zone_locked(
                drill.zones, drill.size_gib, excluded=tried
            )
            if candidate is None:
                return None
            attempt = self._reserve_attempt_locked(drill, candidate, reason=reason)
            drill.log(
                "failover_started",
                {
                    "reason": reason,
                    "zone": candidate,
                    "attempt_id": attempt.id,
                    "create_op_id": attempt.create_op_id,
                    "tried_zones": sorted(tried),
                    "zone_held_gib": self.zones[candidate].held_gib,
                },
            )
            return attempt

    # ------------------------------------------------------------- transitions
    async def mark_timeout(self, drill_id: str, attempt_id: str) -> None:
        async with self.lock:
            drill = self.get_drill(drill_id)
            attempt = drill.attempt_by_id(attempt_id)
            attempt.state = "timed_out"
            attempt.touch()
            drill.log(
                "create_wait_timeout",
                {
                    "attempt_id": attempt_id,
                    "zone": attempt.zone,
                    "create_op_id": attempt.create_op_id,
                    "timeout_seconds": drill.create_timeout_seconds,
                    "note": "cloud result unknown; capacity stays held pending outcome",
                },
            )

    async def confirm_create_failed(
        self, drill_id: str, attempt_id: str, error: str | None
    ) -> None:
        """A create operation resolved as failed: no volume will exist."""
        async with self.lock:
            drill = self.get_drill(drill_id)
            attempt = drill.attempt_by_id(attempt_id)
            if attempt.state in ("create_failed", "cleaned"):
                return
            attempt.state = "create_failed"
            attempt.touch()
            self._release_capacity_locked(
                drill, attempt, "create_failed_capacity_released",
                {"error": error},
            )
            drill.log(
                "create_confirmed_failed",
                {
                    "attempt_id": attempt_id,
                    "zone": attempt.zone,
                    "error": error,
                },
            )

    async def bind(
        self, drill_id: str, attempt_id: str, volume_id: str
    ) -> None:
        async with self.lock:
            drill = self.get_drill(drill_id)
            attempt = drill.attempt_by_id(attempt_id)
            attempt.state = "bound"
            attempt.volume_id = volume_id
            attempt.touch()
            drill.status = "bound"
            drill.current_attempt_id = None
            drill.bound_attempt_id = attempt.id
            drill.bound_volume_id = volume_id
            drill.bound_zone = attempt.zone
            drill.failure_reason = None
            drill.log(
                "bound",
                {
                    "attempt_id": attempt.id,
                    "zone": attempt.zone,
                    "volume_id": volume_id,
                    "pod": drill.pod,
                    "pvc": drill.pvc,
                },
            )

    async def mark_late_created(
        self, drill_id: str, attempt_id: str, volume_id: str
    ) -> None:
        async with self.lock:
            drill = self.get_drill(drill_id)
            attempt = drill.attempt_by_id(attempt_id)
            attempt.state = "late_created"
            attempt.volume_id = volume_id
            attempt.touch()
            drill.log(
                "late_volume_detected",
                {
                    "attempt_id": attempt_id,
                    "zone": attempt.zone,
                    "volume_id": volume_id,
                    "note": "superseded attempt built after timeout; scheduling deletion",
                },
            )

    async def record_delete_started(
        self, drill_id: str, attempt_id: str, delete_op_id: str
    ) -> None:
        async with self.lock:
            drill = self.get_drill(drill_id)
            attempt = drill.attempt_by_id(attempt_id)
            if delete_op_id not in attempt.delete_op_ids:
                attempt.delete_op_ids.append(delete_op_id)
            attempt.state = "deleting"
            attempt.touch()
            drill.log(
                "delete_started",
                {
                    "attempt_id": attempt_id,
                    "zone": attempt.zone,
                    "volume_id": attempt.volume_id,
                    "delete_op_id": delete_op_id,
                    "delete_attempt": len(attempt.delete_op_ids),
                },
            )

    async def record_delete_failure(
        self, drill_id: str, attempt_id: str, error: str | None
    ) -> None:
        async with self.lock:
            drill = self.get_drill(drill_id)
            attempt = drill.attempt_by_id(attempt_id)
            attempt.delete_failures += 1
            attempt.touch()
            drill.log(
                "delete_failed_retry_scheduled",
                {
                    "attempt_id": attempt_id,
                    "volume_id": attempt.volume_id,
                    "error": error,
                    "delete_failures": attempt.delete_failures,
                    "note": "capacity remains held until deletion is confirmed",
                },
            )

    async def confirm_attempt_cleaned(self, drill_id: str, attempt_id: str) -> None:
        """Terminal cleanup for a superseded/late attempt: delete confirmed."""
        async with self.lock:
            drill = self.get_drill(drill_id)
            attempt = drill.attempt_by_id(attempt_id)
            if attempt.state == "cleaned":
                return
            attempt.state = "cleaned"
            attempt.touch()
            self._release_capacity_locked(
                drill,
                attempt,
                "late_volume_deleted_capacity_released",
                {"volume_id": attempt.volume_id},
            )
            drill.log(
                "old_attempt_cleaned",
                {
                    "attempt_id": attempt_id,
                    "zone": attempt.zone,
                    "volume_id": attempt.volume_id,
                },
            )

    async def mark_waiting_capacity(self, drill_id: str, reason: str) -> None:
        async with self.lock:
            drill = self.get_drill(drill_id)
            drill.status = "waiting_capacity"
            drill.touch()
            drill.log("waiting_for_capacity", {"reason": reason})

    async def mark_provisioning(self, drill_id: str) -> None:
        async with self.lock:
            drill = self.get_drill(drill_id)
            if drill.status == "waiting_capacity":
                drill.status = "provisioning"
                drill.touch()
                drill.log("capacity_available_resuming", {})

    async def mark_failed(self, drill_id: str, reason: str) -> None:
        async with self.lock:
            drill = self.get_drill(drill_id)
            if drill.status in ("bound", "deleted"):
                return
            drill.status = "failed"
            drill.current_attempt_id = None
            drill.failure_reason = reason
            drill.touch()
            drill.log("drill_failed", {"reason": reason})

    async def begin_drill_deletion(
        self, drill_id: str
    ) -> tuple[Drill, Attempt | None, object | None, bool]:
        """Start deleting the volume bound to a BOUND drill.

        Returns ``(drill, attempt, delete_op, created_new_op)``. A repeated
        DELETE while deletion is already in flight returns the existing op
        with ``created_new_op=False``.
        """
        async with self.lock:
            drill = self.get_drill(drill_id)
            if drill.status == "deleted":
                return drill, None, None, False
            if drill.status == "deleting":
                bound = drill.attempt_by_id(drill.bound_attempt_id)  # type: ignore[arg-type]
                dop_id = bound.delete_op_ids[-1] if bound.delete_op_ids else None
                dop = self.cloud.delete_ops.get(dop_id) if dop_id else None
                return drill, bound, dop, False
            if drill.status != "bound":
                raise DrillStateConflict(
                    f"drill {drill_id} is {drill.status}; only bound drills can be deleted"
                )
            attempt = drill.attempt_by_id(drill.bound_attempt_id)  # type: ignore[arg-type]
            volume = self.cloud.volumes.get(attempt.volume_id or "")
            if volume is None:
                raise DrillStateConflict(
                    f"bound volume {attempt.volume_id} missing from cloud"
                )
            dop = self.cloud.start_delete(volume)
            attempt.delete_op_ids.append(dop.id)
            attempt.state = "deleting"
            attempt.touch()
            drill.status = "deleting"
            drill.touch()
            drill.log(
                "bound_volume_deletion_started",
                {"volume_id": volume.id, "delete_op_id": dop.id, "zone": volume.zone},
            )
            return drill, attempt, dop, True

    async def confirm_drill_deleted(self, drill_id: str, attempt_id: str) -> None:
        async with self.lock:
            drill = self.get_drill(drill_id)
            attempt = drill.attempt_by_id(attempt_id)
            if drill.status == "deleted":
                return
            attempt.state = "cleaned"
            attempt.touch()
            drill.status = "deleted"
            drill.current_attempt_id = None
            drill.touch()
            if (
                drill.retention is not None
                and drill.retention.volume_id == attempt.volume_id
                and drill.retention.state == "deleting"
            ):
                drill.retention.state = "deleted"
                drill.retention.deleted_at = time.time()
            self._release_capacity_locked(
                drill, attempt, "bound_volume_deleted_capacity_released",
                {"volume_id": attempt.volume_id},
            )
            drill.log(
                "drill_deleted",
                {"attempt_id": attempt_id, "volume_id": attempt.volume_id},
            )

    # ------------------------------------------------------------- retention
    def list_retentions(self) -> list[dict]:
        """All retention records (active/claimed/deleting/deleted), soonest
        deadline first."""
        rows: list[dict] = []
        for drill in self.list_drills():
            if drill.retention is None:
                continue
            rows.append(
                {
                    "drill_id": drill.id,
                    "drill_name": drill.name,
                    "pod": drill.pod,
                    "pvc": drill.pvc,
                    **drill.retention.to_dict(),
                }
            )
        rows.sort(key=lambda row: row["retain_until"])
        return rows

    async def begin_retention(self, drill_id: str, retain_seconds: int) -> Drill:
        """End a BOUND drill but keep its bound volume for ``retain_seconds``.

        The drill moves to ``retained`` with a deadline; the bound attempt keeps
        ``capacity_held=True`` so the cloud volume keeps occupying the original
        zone's capacity for the whole window. No cloud operation is issued.
        """
        async with self.lock:
            drill = self.get_drill(drill_id)
            if drill.status == "deleted":
                raise DrillStateConflict(f"drill {drill_id} is already deleted")
            if drill.status == "deleting":
                raise DrillStateConflict(
                    f"drill {drill_id} deletion is already in flight"
                )
            if drill.retention is not None or drill.status == "retained":
                raise DrillStateConflict(
                    f"drill {drill_id} already has a retention window; "
                    "a retained drill can only be claimed via "
                    "POST /api/v1/drills with inherit_from_drill"
                )
            if drill.status != "bound":
                raise DrillStateConflict(
                    f"drill {drill_id} is {drill.status}; only a bound drill "
                    "can be ended with volume retention"
                )
            attempt = drill.attempt_by_id(drill.bound_attempt_id)  # type: ignore[arg-type]
            volume = self.cloud.volumes.get(attempt.volume_id or "")
            if volume is None:
                raise DrillStateConflict(
                    f"bound volume {attempt.volume_id} missing from cloud"
                )
            if volume.state == "deleted":
                raise DrillStateConflict(
                    f"bound volume {volume.id} is already deleted"
                )

            now = time.time()
            retention = Retention(
                retain_seconds=retain_seconds,
                retained_at=now,
                retain_until=now + retain_seconds,
                volume_id=volume.id,
                zone=attempt.zone,
                size_gib=drill.size_gib,
            )
            drill.retention = retention
            drill.status = "retained"
            attempt.state = "retained"
            attempt.touch()
            drill.touch()
            drill.log(
                "retention_started",
                {
                    "retain_seconds": retain_seconds,
                    "retained_at": now,
                    "retain_until": retention.retain_until,
                    "retain_until_iso": retention.retain_until_iso,
                    "volume_id": volume.id,
                    "zone": attempt.zone,
                    "capacity_still_held": attempt.capacity_held,
                    "reclaim_hint": (
                        "before retain_until, POST /api/v1/drills with "
                        "inherit_from_drill=<drill_id>, the same size_gib and "
                        "a zones list containing the original zone"
                    ),
                },
            )
            logger.info(
                "drill %s retained volume %s in %s for %ss (deadline %s)",
                drill_id, volume.id, attempt.zone, retain_seconds,
                retention.retain_until_iso,
            )
            return drill

    async def claim_retained_drill(self, payload: DrillCreate) -> Drill:
        """Atomically claim a source drill's retained volume for a new drill.

        Every rejection reason is a :class:`ReclaimError` raised BEFORE any
        state mutation or cloud call, so failed claims never open an empty
        replacement disk. The whole check-and-commit runs under the store
        lock, which makes concurrent claims resolve exactly once.

        On success the new drill is born ``bound`` to the SAME ``volume_id``
        in the original zone; the zone ledger total is untouched and the
        capacity-occupancy carrier moves from the source attempt to the new
        attempt (``zone.held_gib == Σ held attempts`` stays true).
        """
        async with self.lock:
            source_id = payload.inherit_from_drill or ""
            source = self.drills.get(source_id)
            if source is None:
                raise DrillNotFound(source_id)

            # Validate the replacement request's topology exactly like a
            # ordinary submission (unknown/duplicate zones -> 400).
            unknown = [z for z in payload.zones if z not in self.zones]
            if unknown:
                raise ValueError(f"unknown zone(s): {unknown}")
            if len(set(payload.zones)) != len(payload.zones):
                raise ValueError("zones must not contain duplicates")

            ret = source.retention
            if ret is None:
                raise ReclaimError(
                    "RETENTION_NOT_ACTIVE",
                    f"drill {source_id} has no retained volume at all "
                    f"(drill status={source.status}); end a bound drill with "
                    "DELETE /api/v1/drills/{id}?retain_seconds=N first",
                    details={
                        "source_drill_id": source_id,
                        "source_status": source.status,
                    },
                )
            if ret.state == "claimed":
                raise ReclaimError(
                    "VOLUME_ALREADY_CLAIMED",
                    f"retained volume {ret.volume_id} of drill {source_id} was "
                    f"already claimed by replacement drill "
                    f"{ret.claimed_by_drill_id}; concurrent/repeated claims "
                    "succeed exactly once",
                    details={
                        "source_drill_id": source_id,
                        "volume_id": ret.volume_id,
                        "claimed_by_drill_id": ret.claimed_by_drill_id,
                    },
                )

            now = time.time()
            # The deadline is the hard reclaim boundary: once it has passed the
            # unclaimed volume is on (or about to enter) the delete flow, even
            # if the reaper has not flipped the state yet.
            if now >= ret.retain_until or ret.state in ("deleting", "deleted"):
                raise ReclaimError(
                    "RETENTION_EXPIRED",
                    f"retention deadline {ret.retain_until_iso} for volume "
                    f"{ret.volume_id} has passed (retention state="
                    f"{ret.state}); the unclaimed volume goes through the "
                    "automatic delete flow and can no longer be reclaimed",
                    details={
                        "source_drill_id": source_id,
                        "volume_id": ret.volume_id,
                        "retain_until": ret.retain_until,
                        "retain_until_iso": ret.retain_until_iso,
                        "retention_state": ret.state,
                        "now": now,
                    },
                )
            if ret.state != "active" or source.status != "retained":
                raise ReclaimError(
                    "RETENTION_NOT_ACTIVE",
                    f"retention state {ret.state!r} / drill status "
                    f"{source.status!r} for volume {ret.volume_id} is not "
                    "claimable",
                    details={
                        "source_drill_id": source_id,
                        "retention_state": ret.state,
                        "source_status": source.status,
                    },
                )
            if payload.size_gib != ret.size_gib:
                raise ReclaimError(
                    "RECLAIM_SIZE_MISMATCH",
                    f"new PVC size {payload.size_gib} GiB differs from the "
                    f"retained volume size {ret.size_gib} GiB; reclaiming the "
                    "original volume requires the SAME PVC size (the service "
                    "does not create a new empty disk for a mismatched claim)",
                    details={
                        "requested_size_gib": payload.size_gib,
                        "original_size_gib": ret.size_gib,
                        "volume_id": ret.volume_id,
                    },
                )
            if ret.zone not in payload.zones:
                raise ReclaimError(
                    "RECLAIM_ZONE_NOT_ALLOWED",
                    f"the retained volume {ret.volume_id} resides in zone "
                    f"{ret.zone}, which is not in the replacement Pod's "
                    f"runnable zones {list(payload.zones)}; the Pod must be "
                    f"allowed to run in the volume's original zone {ret.zone}",
                    details={
                        "original_zone": ret.zone,
                        "allowed_zones": list(payload.zones),
                        "volume_id": ret.volume_id,
                    },
                )

            source_attempt = source.attempt_by_id(
                source.bound_attempt_id  # type: ignore[arg-type]
            )

            # ---- atomic commit: birth the successor already bound ----
            self._name_counter += 1
            name = (
                payload.name
                or f"statefulpod-{self._name_counter:03d}-{uuid.uuid4().hex[:6]}"
            )
            new_drill = Drill(
                id=_new_id("drill"),
                name=name,
                pod=f"statefulset/{name}",
                pvc=f"pvc/{name}",
                zones=list(payload.zones),
                size_gib=payload.size_gib,
                create_timeout_seconds=(
                    payload.create_timeout_seconds
                    or self.settings.create_timeout_seconds
                ),
            )
            self.drills[new_drill.id] = new_drill
            new_attempt = Attempt(
                id=_new_id("att"),
                drill_id=new_drill.id,
                zone=ret.zone,
                size_gib=ret.size_gib,
                seq=1,
                reason="reclaim_inherited_volume",
                state="bound",
                create_op_id=None,  # no new CreateVolume: we reuse the volume
                volume_id=ret.volume_id,
                capacity_held=True,
            )
            new_drill.attempts.append(new_attempt)
            new_drill.status = "bound"
            new_drill.bound_attempt_id = new_attempt.id
            new_drill.bound_volume_id = ret.volume_id
            new_drill.bound_zone = ret.zone

            # Move the occupancy carrier without touching zone.held_gib: the
            # same volume keeps occupying the same zone's capacity.
            source_attempt.capacity_held = False
            source_attempt.state = "reclaimed"
            source_attempt.touch()

            ret.state = "claimed"
            ret.claimed_by_drill_id = new_drill.id
            ret.claimed_at = now

            volume = self.cloud.volumes.get(ret.volume_id)
            if volume is not None:
                volume.reclaim_count += 1
                volume.last_owner_drill_id = new_drill.id

            new_drill.log(
                "submitted",
                {
                    "zones": new_drill.zones,
                    "size_gib": new_drill.size_gib,
                    "selected_zone": ret.zone,
                    "reclaim": True,
                    "inherit_from_drill": source.id,
                },
            )
            new_drill.log(
                "volume_reclaimed",
                {
                    "volume_id": ret.volume_id,
                    "zone": ret.zone,
                    "source_drill_id": source.id,
                    "source_attempt_id": source_attempt.id,
                    "reused_existing_volume": True,
                    "capacity_occupancy_transferred": True,
                },
            )
            new_drill.log(
                "bound",
                {
                    "attempt_id": new_attempt.id,
                    "zone": ret.zone,
                    "volume_id": ret.volume_id,
                    "pod": new_drill.pod,
                    "pvc": new_drill.pvc,
                    "reclaimed_from_drill": source.id,
                },
            )
            source.log(
                "retention_claimed",
                {
                    "retention_state": "claimed",
                    "volume_id": ret.volume_id,
                    "claimed_by_drill_id": new_drill.id,
                    "new_attempt_id": new_attempt.id,
                    "capacity_occupancy_moved_to": new_attempt.id,
                },
            )

            # Cancel the old source's expiry timer/cleanup task. The locked
            # state re-check in begin_retention_expiry closes the race where
            # the timer already woke and is queued on this lock.
            watcher = self.retention_watchers.pop(source.id, None)
            if watcher is not None and not watcher.done():
                watcher.cancel()

            logger.info(
                "drill %s claimed retained volume %s (from drill %s); "
                "occupancy moved to new drill %s in %s; old watcher cancelled=%s",
                new_drill.id, ret.volume_id, source.id, new_drill.id,
                ret.zone, watcher is not None,
            )
            return new_drill

    async def begin_retention_expiry(
        self, drill_id: str
    ) -> tuple[Drill, Attempt, object] | None:
        """Deadline reached for an unclaimed retention: enter the SAME delete
        flow used by ``DELETE /drills/{id}`` on a bound drill.

        Returns ``(drill, attempt, delete_op)`` or ``None`` when the retention
        was claimed/cancelled/reset before expiry. Each call creates its own
        delete operation, so delete waits for one volume never block expiry
        deletion of other retained volumes.
        """
        async with self.lock:
            drill = self.drills.get(drill_id)
            if drill is None:
                return None
            ret = drill.retention
            if ret is None or ret.state != "active" or drill.status != "retained":
                return None
            attempt = drill.attempt_by_id(drill.bound_attempt_id)  # type: ignore[arg-type]
            volume = self.cloud.volumes.get(ret.volume_id)
            if volume is None:
                logger.error(
                    "retention expiry for drill %s: volume %s missing",
                    drill_id, ret.volume_id,
                )
                return None

            now = time.time()
            ret.state = "deleting"
            ret.expire_started_at = now
            dop = self.cloud.start_delete(volume)
            attempt.delete_op_ids.append(dop.id)
            attempt.state = "deleting"
            attempt.touch()
            drill.status = "deleting"
            drill.touch()
            drill.log(
                "retention_expired_delete_started",
                {
                    "retention_state": "deleting",
                    "volume_id": volume.id,
                    "delete_op_id": dop.id,
                    "zone": volume.zone,
                    "retain_until": ret.retain_until,
                    "note": (
                        "unclaimed retained volume enters the normal delete/"
                        "retry flow; zone capacity is released only after the "
                        "delete is confirmed"
                    ),
                },
            )
            logger.info(
                "retention of drill %s expired; auto-deleting volume %s "
                "(delete op %s)",
                drill_id, volume.id, dop.id,
            )
            return drill, attempt, dop

    # ------------------------------------------------------------- ledger core
    def _release_capacity_locked(
        self,
        drill: Drill,
        attempt: Attempt,
        event: str,
        detail: dict | None = None,
    ) -> None:
        if not attempt.capacity_held:
            return
        attempt.capacity_held = False
        zone = self.zones[attempt.zone]
        zone.held_gib -= attempt.size_gib
        if zone.held_gib < 0:  # invariant guard; never expected
            zone.held_gib = 0
        payload = {
            "attempt_id": attempt.id,
            "zone": attempt.zone,
            "size_gib": attempt.size_gib,
            "zone_held_gib_after": zone.held_gib,
        }
        if detail:
            payload.update(detail)
        drill.log(event, payload)

    # ------------------------------------------------------------------- reset
    async def reset(self) -> None:
        await self.cancel_background_tasks()
        async with self.lock:
            self.drills.clear()
            self.retention_watchers.clear()
            self._name_counter = 0
            for zone in self.zones.values():
                zone.held_gib = 0
        await self.cloud.areset()
