"""SQL clients. Both take positional `?` parameters, so the repository SQL is written once."""

from __future__ import annotations

import logging
import queue
import threading
from collections.abc import Sequence
from typing import Any, Protocol

import pandas as pd

log = logging.getLogger(__name__)


class SqlClient(Protocol):
    def query(self, sql: str, params: Sequence[Any] = ()) -> pd.DataFrame: ...

    def execute(self, sql: str, params: Sequence[Any] = ()) -> None: ...


class DatabricksClient:
    """A small pool of connections to a SQL warehouse, so a page that needs several queries can run them at once.

    Authentication comes from the Databricks SDK, so the same code works in a Databricks App
    (app service principal) and locally (DATABRICKS_TOKEN or a CLI profile).
    """

    POOL_SIZE = 6

    def __init__(self, http_path: str, host: str | None = None) -> None:
        from databricks.sdk.core import Config

        self._http_path = http_path
        self._cfg = Config(host=host) if host else Config()
        self._free: queue.LifoQueue[list] = queue.LifoQueue()
        for _ in range(self.POOL_SIZE):
            self._free.put([None])  # each slot holds one connection, opened on first use

    def _connect(self) -> Any:
        from databricks import sql

        hostname = self._cfg.host.removeprefix("https://").removeprefix("http://").rstrip("/")
        return sql.connect(
            server_hostname=hostname,
            http_path=self._http_path,
            credentials_provider=lambda: self._cfg.authenticate,
        )

    @staticmethod
    def _close_slot(slot: list) -> None:
        conn, slot[0] = slot[0], None
        if conn is not None:
            try:
                conn.close()
            except Exception:  # noqa: BLE001  (already broken, nothing to recover)
                log.debug("error while closing connection", exc_info=True)

    def close(self) -> None:
        slots = []
        while not self._free.empty():
            slots.append(self._free.get_nowait())
        for slot in slots:
            self._close_slot(slot)
            self._free.put(slot)

    @staticmethod
    def _retryable(exc: Exception) -> bool:
        # only connection-level failures are retried, never SQL errors
        from databricks.sql import exc as dbx

        return isinstance(exc, (dbx.OperationalError, dbx.RequestError, dbx.InterfaceError,
                                dbx.CursorAlreadyClosedError, dbx.SessionAlreadyClosedError))

    def _run(self, sql: str, params: Sequence[Any], fetch: bool) -> pd.DataFrame | None:
        slot = self._free.get()  # waits when every connection is busy
        try:
            for attempt in (1, 2):
                try:
                    if slot[0] is None:
                        slot[0] = self._connect()
                    with slot[0].cursor() as cur:
                        cur.execute(sql, list(params) if params else None)
                        return cur.fetchall_arrow().to_pandas() if fetch else None
                except Exception as exc:  # noqa: BLE001
                    if attempt == 2 or not self._retryable(exc):
                        raise
                    log.warning("retrying after connection error: %s", exc)
                    self._close_slot(slot)
            return None  # unreachable, keeps type checkers quiet
        finally:
            self._free.put(slot)

    def query(self, sql: str, params: Sequence[Any] = ()) -> pd.DataFrame:
        result = self._run(sql, params, fetch=True)
        return result if result is not None else pd.DataFrame()

    def execute(self, sql: str, params: Sequence[Any] = ()) -> None:
        self._run(sql, params, fetch=False)


class DuckDbClient:
    """In-memory client used for the demo and for tests. Same SQL, same table names."""

    def __init__(self, catalog: str, schemas: Sequence[str]) -> None:
        import duckdb

        self._lock = threading.Lock()
        self._con = duckdb.connect(":memory:")
        self._con.execute(f"ATTACH ':memory:' AS {catalog}")
        for schema in schemas:
            self._con.execute(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")

    def query(self, sql: str, params: Sequence[Any] = ()) -> pd.DataFrame:
        with self._lock:
            return self._con.execute(sql, list(params)).df()

    def execute(self, sql: str, params: Sequence[Any] = ()) -> None:
        with self._lock:
            self._con.execute(sql, list(params))

    def register(self, name: str, frame: pd.DataFrame) -> None:
        """Create or replace a table from a DataFrame (demo loading only)."""
        with self._lock:
            self._con.register("_tmp_frame", frame)
            self._con.execute(f"CREATE OR REPLACE TABLE {name} AS SELECT * FROM _tmp_frame")
            self._con.unregister("_tmp_frame")
