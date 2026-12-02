"""Process-wide runtime bundle constructed in the FastAPI lifespan."""

from __future__ import annotations

from dataclasses import dataclass

from .config import Settings, load_settings
from .simcloud import SimCloud
from .store import Store


@dataclass
class Runtime:
    settings: Settings
    cloud: SimCloud
    store: Store


def build_runtime(settings: Settings | None = None) -> Runtime:
    settings = settings or load_settings()
    cloud = SimCloud()
    store = Store(settings, cloud)
    return Runtime(settings=settings, cloud=cloud, store=store)
