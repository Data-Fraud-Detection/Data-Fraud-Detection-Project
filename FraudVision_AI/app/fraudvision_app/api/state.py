"""Application state built once at start-up."""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from typing import Any

from ..data.clients import DatabricksClient, DuckDbClient
from ..data.demo import load_demo
from ..data.repository import Repository
from ..services.access import AccessService
from ..services.activity import ActivityLog
from ..services.demask import DemaskService
from ..services.offers import OfferNames
from ..settings import Settings
from .cache import TTLCache


log = logging.getLogger(__name__)


@dataclass
class AppState:
    settings: Settings
    repo: Repository
    demask: DemaskService
    cache: TTLCache
    access: AccessService
    activity: ActivityLog

    @property
    def offers(self) -> OfferNames:
        """Package names, cached. If the lookup is missing the app shows codes instead of failing."""
        def load() -> OfferNames:
            try:
                return OfferNames(self.repo.offer_names())
            except Exception:  # noqa: BLE001
                log.warning("offer_names unavailable; showing package codes", exc_info=True)
                return OfferNames()
        return self.cache.get_or_load(("offers",), load)

    def q(self, method: str, *args: Any) -> Any:
        """Cached repository call. Only public repository methods are reachable."""
        if method.startswith("_") or not callable(getattr(self.repo, method, None)):
            raise ValueError(f"unknown query {method!r}")
        return self.cache.get_or_load((method, args), lambda: getattr(self.repo, method)(*args))


def make_state(settings: Settings, client) -> AppState:
    repo = Repository(client, settings)
    return AppState(settings, repo, DemaskService(repo, settings), TTLCache(settings.cache_ttl_s),
                    AccessService(repo, settings), ActivityLog(repo))


def build_state(settings: Settings | None = None) -> AppState:
    settings = settings or Settings.from_env()
    if settings.data_source == "demo":
        client = DuckDbClient(settings.catalog, (settings.gold_schema, settings.silver_schema, settings.secure_schema))
        load_demo(client, settings)
    else:
        client = DatabricksClient(settings.http_path, os.environ.get("DATABRICKS_HOST"))
    return make_state(settings, client)
