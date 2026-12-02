"""Configuration for the disk-provisioning drill API.

All values are overridable through environment variables so that the same
image can be used by ``docker compose`` (small, fast demo capacities) and by
the automated self-test (dedicated ports / timings).
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass


def parse_zone_capacities(raw: str) -> dict[str, int]:
    """Parse zone capacities.

    Accepted forms:
      * JSON object: ``{"az-a": 20, "az-b": 20}``
      * Comma list:  ``az-a:20,az-b:20``
    """
    raw = (raw or "").strip()
    if not raw:
        raise ValueError("ZONE_CAPACITIES is empty")
    if raw.startswith("{"):
        data = json.loads(raw)
        if not isinstance(data, dict) or not data:
            raise ValueError("ZONE_CAPACITIES JSON must be a non-empty object")
        return {str(name): int(cap) for name, cap in data.items()}
    zones: dict[str, int] = {}
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        if ":" not in part:
            raise ValueError(f"invalid zone capacity entry {part!r}, expected name:GiB")
        name, cap = part.split(":", 1)
        zones[name.strip()] = int(cap.strip())
    if not zones:
        raise ValueError("ZONE_CAPACITIES did not contain any zone")
    for name, cap in zones.items():
        if cap <= 0:
            raise ValueError(f"capacity for zone {name!r} must be positive")
    return zones


def _float_env(name: str, default: float, minimum: float = 0.0) -> float:
    value = float(os.getenv(name, str(default)))
    if value < minimum:
        raise ValueError(f"{name} must be >= {minimum}, got {value}")
    return value


def _int_env(name: str, default: int, minimum: int = 0) -> int:
    value = int(os.getenv(name, str(default)))
    if value < minimum:
        raise ValueError(f"{name} must be >= {minimum}, got {value}")
    return value


@dataclass(frozen=True)
class Settings:
    zone_capacities: dict[str, int]
    create_timeout_seconds: float
    delete_retry_delay_seconds: float
    wait_poll_seconds: float
    auto_create_delay_seconds: float
    auto_delete_delay_seconds: float
    retention_max_seconds: int
    host: str
    port: int

    @property
    def zone_names(self) -> list[str]:
        return list(self.zone_capacities)


def load_settings() -> Settings:
    return Settings(
        zone_capacities=parse_zone_capacities(
            os.getenv("ZONE_CAPACITIES", '{"az-a": 100, "az-b": 100}')
        ),
        create_timeout_seconds=_float_env("CREATE_TIMEOUT_SECONDS", 2.0, 0.1),
        delete_retry_delay_seconds=_float_env("DELETE_RETRY_DELAY_SECONDS", 1.0, 0.0),
        wait_poll_seconds=_float_env("WAIT_POLL_SECONDS", 0.5, 0.05),
        auto_create_delay_seconds=_float_env("AUTO_CREATE_DELAY_SECONDS", 0.2, 0.0),
        auto_delete_delay_seconds=_float_env("AUTO_DELETE_DELAY_SECONDS", 0.1, 0.0),
        retention_max_seconds=_int_env("RETENTION_MAX_SECONDS", 86400, 1),
        host=os.getenv("HOST", "0.0.0.0"),
        port=int(os.getenv("PORT", "8000")),
    )
