"""Storage for app users (access approval) and the activity log.

Mixed into `Repository`. Both tables are small, so plain DELETE + INSERT is used for user
changes (works on Delta and DuckDB alike).
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

import pandas as pd


class AccessStoreMixin:
    def ensure_access_tables(self) -> None:
        self._c.execute(
            f"CREATE TABLE IF NOT EXISTS {self._s.users} ("
            "email STRING, role STRING, status STRING, pages STRING, "
            "created_ts TIMESTAMP, updated_ts TIMESTAMP, updated_by STRING)"
        )
        self._c.execute(
            f"CREATE TABLE IF NOT EXISTS {self._s.activity} ("
            "event_ts TIMESTAMP, user_email STRING, action STRING, detail STRING, ip STRING)"
        )

    # ------------------------------------------------------------------ users
    def get_user(self, email: str) -> dict[str, Any] | None:
        df = self._c.query(
            f"SELECT email, role, status, pages, created_ts, updated_ts FROM {self._s.users} WHERE email = ? LIMIT 1",
            [email],
        )
        return None if df.empty else {k: (None if pd.isna(v) else v) for k, v in df.iloc[0].items()}

    def list_users(self) -> pd.DataFrame:
        return self._c.query(
            f"SELECT email, role, status, pages, created_ts, updated_ts, updated_by FROM {self._s.users} "
            "ORDER BY CASE status WHEN 'pending' THEN 0 ELSE 1 END, email"
        )

    def save_user(self, email: str, role: str, status: str, pages: str, by: str, now: datetime | None = None) -> None:
        now = now or datetime.utcnow()
        existing = self.get_user(email)
        created = existing["created_ts"] if existing and existing.get("created_ts") is not None else now
        self._c.execute(f"DELETE FROM {self._s.users} WHERE email = ?", [email])
        self._c.execute(
            f"INSERT INTO {self._s.users} VALUES (?, ?, ?, ?, ?, ?, ?)",
            [email, role, status, pages, created, now, by],
        )

    def delete_user(self, email: str) -> None:
        self._c.execute(f"DELETE FROM {self._s.users} WHERE email = ?", [email])

    # ------------------------------------------------------------------ activity
    def insert_events(self, events: list[tuple[datetime, str, str, str, str]]) -> None:
        """Insert in chunks so one statement never carries thousands of parameters."""
        for i in range(0, len(events), 50):
            chunk = events[i:i + 50]
            values = ", ".join(["(?, ?, ?, ?, ?)"] * len(chunk))
            self._c.execute(f"INSERT INTO {self._s.activity} VALUES {values}", [v for e in chunk for v in e])

    def activity_totals(self, since: datetime) -> dict[str, int]:
        df = self._c.query(
            "SELECT count(*) AS events, count(DISTINCT user_email) AS active_users, "
            "count_if(action = 'page_open') AS views, "
            "count_if(action IN ('export_csv', 'export_parquet')) AS exports, "
            "count_if(action IN ('demask', 'demask_batch')) AS demasks "
            f"FROM {self._s.activity} WHERE event_ts >= ?",
            [since],
        )
        return {k: int(v) if pd.notna(v) else 0 for k, v in df.iloc[0].items()}

    def activity_by_day(self, since: datetime) -> pd.DataFrame:
        df = self._c.query(
            "SELECT CAST(event_ts AS DATE) AS day, count(*) AS events, count(DISTINCT user_email) AS users "
            f"FROM {self._s.activity} WHERE event_ts >= ? GROUP BY 1 ORDER BY 1",
            [since],
        )
        df["day"] = pd.to_datetime(df["day"])
        return df

    def activity_pages(self, since: datetime) -> pd.DataFrame:
        return self._c.query(
            "SELECT detail AS page, count(*) AS views, count(DISTINCT user_email) AS users "
            f"FROM {self._s.activity} WHERE action = 'page_open' AND event_ts >= ? "
            "GROUP BY 1 ORDER BY views DESC, 1",
            [since],
        )

    def activity_people(self, since: datetime) -> pd.DataFrame:
        return self._c.query(
            "SELECT user_email, count(*) AS events, count_if(action = 'page_open') AS views, "
            "count_if(action IN ('export_csv', 'export_parquet')) AS exports, "
            "count_if(action IN ('demask', 'demask_batch')) AS demasks, max(event_ts) AS last_active "
            f"FROM {self._s.activity} WHERE event_ts >= ? GROUP BY 1 ORDER BY events DESC, 1",
            [since],
        )

    def activity_log(self, since: datetime, user: str | None, action: str | None,
                     limit: int, offset: int) -> tuple[pd.DataFrame, int]:
        where, params = " WHERE event_ts >= ?", [since]
        if user:
            where += " AND user_email = ?"
            params.append(user)
        if action:
            where += " AND action = ?"
            params.append(action)
        total = self._c.query(f"SELECT count(*) FROM {self._s.activity}{where}", params)
        df = self._c.query(
            f"SELECT event_ts, user_email, action, detail, ip FROM {self._s.activity}{where} "
            f"ORDER BY event_ts DESC LIMIT {max(1, min(int(limit), 500))} OFFSET {max(0, int(offset))}",
            params,
        )
        df["event_ts"] = pd.to_datetime(df["event_ts"])
        return df, int(total.iloc[0, 0])
