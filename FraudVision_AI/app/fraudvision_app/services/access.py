"""Who may open which page.

- Users named in FV_ADMINS are always approved admins.
- Anyone else who reaches the app is stored as "pending" and sees a waiting screen until an
  admin approves them.
- If FV_ADMINS is empty the app is open (no access control), which is meant for local demos.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from ..api.cache import TTLCache
from ..data.repository import Repository
from ..settings import Settings

PAGES = ("executive", "subscribers", "risk", "demask", "users", "activity")
ROLE_PAGES: dict[str, tuple[str, ...]] = {
    "admin": PAGES,
    "analyst": ("executive", "subscribers", "risk", "demask"),
    "viewer": ("executive", "risk"),
}
STATUSES = ("approved", "pending", "blocked")
_EMAIL = re.compile(r"^[^@\s]{1,64}@[^@\s]{1,255}\.[^@\s]{2,}$")


class AccessError(Exception):
    """Message is safe to show to the user."""


@dataclass(frozen=True)
class Principal:
    email: str
    role: str
    status: str                  # approved | pending | blocked | denied
    pages: tuple[str, ...]
    enforced: bool

    def can(self, page: str) -> bool:
        return self.status == "approved" and page in self.pages

    @property
    def is_admin(self) -> bool:
        return self.status == "approved" and self.role == "admin"


class AccessService:
    def __init__(self, repo: Repository, settings: Settings, ttl_s: int = 30) -> None:
        self._repo, self._s = repo, settings
        self._cache = TTLCache(ttl_s, 1024)
        self._ready = False

    @property
    def enforced(self) -> bool:
        return bool(self._s.admins)

    def _ensure(self) -> None:
        if not self._ready:
            self._repo.ensure_access_tables()
            self._ready = True

    def resolve(self, email: str) -> Principal:
        email = (email or "").strip().lower()
        if not self.enforced:
            return Principal(email or "anonymous", "admin", "approved", PAGES, False)
        if not email:
            return Principal("", "none", "denied", (), True)
        if email in self._s.admins:
            return Principal(email, "admin", "approved", PAGES, True)
        return self._cache.get_or_load(email, lambda: self._load(email))

    def _load(self, email: str) -> Principal:
        self._ensure()
        row = self._repo.get_user(email)
        if row is None:  # first visit: register as pending
            self._repo.save_user(email, "viewer", "pending", "", by="self")
            return Principal(email, "viewer", "pending", (), True)
        pages = tuple(p for p in (row["pages"] or "").split(",") if p in PAGES) or ROLE_PAGES.get(row["role"], ())
        status = row["status"] if row["status"] in STATUSES else "blocked"
        return Principal(email, row["role"], status, pages if status == "approved" else (), True)

    # ------------------------------------------------------------------ admin actions
    def users(self) -> list[dict]:
        self._ensure()
        rows = self._repo.list_users().to_dict(orient="records")
        known = {r["email"] for r in rows}
        extra = [{"email": e, "role": "admin", "status": "approved", "pages": "", "created_ts": None,
                  "updated_ts": None, "updated_by": "FV_ADMINS", "locked": True}
                 for e in self._s.admins if e not in known]
        for r in rows:
            r["locked"] = r["email"] in self._s.admins
            if r["locked"]:  # FV_ADMINS wins over any older stored row, so the list shows what the person really gets
                r["role"], r["status"], r["pages"] = "admin", "approved", ""
        return extra + rows

    def set_access(self, actor: Principal, email: str, role: str, status: str, pages: list[str] | None) -> None:
        if not actor.is_admin:
            raise AccessError("Only admins can change access.")
        email = (email or "").strip().lower()
        if not _EMAIL.match(email):
            raise AccessError("Enter a valid email address.")
        if role not in ROLE_PAGES:
            raise AccessError(f"Role must be one of {list(ROLE_PAGES)}.")
        if status not in STATUSES:
            raise AccessError(f"Status must be one of {list(STATUSES)}.")
        if email in self._s.admins:
            raise AccessError("This admin is set in the app configuration and cannot be changed here.")
        if email == actor.email and status != "approved":
            raise AccessError("You cannot block yourself.")
        chosen = [p for p in (pages or []) if p in PAGES]
        if pages and len(chosen) != len(pages):
            raise AccessError("Unknown page in the permission list.")
        if role != "admin" and any(p in ("users", "activity") for p in chosen):
            raise AccessError("Only admins can open Users & access and Activity.")
        self._ensure()
        # an empty list means "the role's default pages"
        self._repo.save_user(email, role, status, ",".join(chosen), by=actor.email)
        self._cache.clear()

    def remove(self, actor: Principal, email: str) -> None:
        if not actor.is_admin:
            raise AccessError("Only admins can change access.")
        email = (email or "").strip().lower()
        if email in self._s.admins or email == actor.email:
            raise AccessError("This user cannot be removed.")
        self._ensure()
        self._repo.delete_user(email)
        self._cache.clear()
