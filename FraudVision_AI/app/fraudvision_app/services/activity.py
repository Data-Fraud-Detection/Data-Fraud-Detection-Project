"""Activity log: who opened what, searched, exported or demasked.

Events are queued in memory and written in batches by a background thread, so a slow warehouse
never slows a request. A failed write is retried on the next flush; the queue is capped.
"""

from __future__ import annotations

import logging
import threading
from collections import deque
from datetime import datetime

from ..data.repository import Repository

log = logging.getLogger(__name__)

ACTIONS = {
    "page_open": "Opened a page", "search": "Searched subscribers", "open_subscriber": "Opened a subscriber",
    "export_csv": "Exported CSV", "export_parquet": "Exported Parquet", "demask": "Demasked an ID",
    "demask_batch": "Demasked a batch", "access_change": "Changed access", "access_request": "Requested access",
    "access_denied": "Access denied", "cache_clear": "Cleared cache",
}


class ActivityLog:
    def __init__(self, repo: Repository, flush_s: float = 2.0, max_queue: int = 10_000) -> None:
        self._repo, self._flush_s = repo, flush_s
        self._queue: deque[tuple[datetime, str, str, str, str]] = deque(maxlen=max_queue)
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._ready = False

    def record(self, user: str, action: str, detail: str = "", ip: str = "") -> None:
        if action not in ACTIONS:
            raise ValueError(f"unknown activity action {action!r}")
        event = (datetime.utcnow(), (user or "anonymous")[:200], action, (detail or "")[:300], (ip or "")[:64])
        with self._lock:
            self._queue.append(event)

    def flush(self) -> int:
        """Write queued events now. Returns how many were written."""
        with self._lock:
            batch = list(self._queue)
            self._queue.clear()
        if not batch:
            return 0
        try:
            if not self._ready:
                self._repo.ensure_access_tables()
                self._ready = True
            self._repo.insert_events(batch)
            return len(batch)
        except Exception:  # noqa: BLE001
            log.warning("activity write failed; will retry", exc_info=True)
            with self._lock:  # put them back in front, in order
                self._queue.extendleft(reversed(batch))
            return 0

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, name="activity-writer", daemon=True)
        self._thread.start()

    def _run(self) -> None:
        while not self._stop.wait(self._flush_s):
            self.flush()

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=5)
        self.flush()
