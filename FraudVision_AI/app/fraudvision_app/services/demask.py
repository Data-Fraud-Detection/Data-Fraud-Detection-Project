"""Controlled reveal of a customer's phone number.

Rules:
- only listed users can reveal; the feature can be switched off completely;
- every attempt is written to the audit table, successful or not;
- the number is returned only after its audit row is written (fail closed);
- each user has a daily reveal limit.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timezone

from ..data.repository import Repository, check_id
from ..settings import Settings

_TICKET = re.compile(r"^[A-Za-z0-9_-]{3,32}$")
MIN_REASON_CHARS = 15


class DemaskError(Exception):
    """Raised with a message that is safe to show to the user."""


@dataclass(frozen=True)
class RevealResult:
    subscriber: str
    msisdn: str
    remaining_today: int


@dataclass(frozen=True)
class BatchResult:
    rows: list[dict]
    revealed: int
    not_found: int
    remaining_today: int


def mask_for_display(msisdn: str) -> str:
    """947XXXX1234 style preview that never exposes the middle digits."""
    return msisdn[:3] + "X" * max(len(msisdn) - 7, 0) + msisdn[-4:] if len(msisdn) > 7 else "X" * len(msisdn)


class DemaskService:
    def __init__(self, repo: Repository, settings: Settings) -> None:
        self._repo = repo
        self._s = settings
        self._audit_ready = False

    def is_allowed(self, user: str) -> bool:
        u = (user or "").strip().lower()
        return self._s.demask_enabled and u in (*self._s.demask_users, *self._s.demask_admins)

    def is_admin(self, user: str) -> bool:
        return (user or "").strip().lower() in self._s.demask_admins

    def _today_start(self) -> datetime:
        return datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0, tzinfo=None)

    def _ensure_audit(self) -> None:
        if not self._audit_ready:
            self._repo.ensure_audit_table()
            self._audit_ready = True

    def remaining_today(self, user: str) -> int:
        self._ensure_audit()
        used = self._repo.reveals_since(user.strip().lower(), self._today_start())
        return max(self._s.demask_daily_limit - used, 0)

    def reveal(self, user: str, subscriber: str, reason: str, ticket: str) -> RevealResult:
        user = (user or "").strip().lower()
        if not self._s.demask_enabled:
            raise DemaskError("Demasking is switched off.")
        try:
            sub = check_id(subscriber)
        except ValueError as exc:
            raise DemaskError(str(exc)) from exc
        reason, ticket = (reason or "").strip(), (ticket or "").strip()

        if not self.is_allowed(user):
            self._audit(user, sub, reason, ticket, "DENIED_NOT_AUTHORISED")
            raise DemaskError("You are not authorised to reveal phone numbers.")
        if len(reason) < MIN_REASON_CHARS:
            raise DemaskError(f"Give a reason of at least {MIN_REASON_CHARS} characters.")
        if not _TICKET.match(ticket):
            raise DemaskError("Ticket must be 3-32 letters, digits, '_' or '-'.")
        remaining = self.remaining_today(user)
        if remaining <= 0:
            self._audit(user, sub, reason, ticket, "DENIED_DAILY_LIMIT")
            raise DemaskError(f"Daily limit of {self._s.demask_daily_limit} reveals reached.")

        msisdn = self._repo.lookup_msisdn(sub)
        if msisdn is None:
            self._audit(user, sub, reason, ticket, "NOT_FOUND")
            raise DemaskError("No phone number is stored for this subscriber.")
        self._audit(user, sub, reason, ticket, "REVEALED", strict=True)
        return RevealResult(sub, msisdn, remaining - 1)

    def reveal_batch(self, user: str, subscribers: list[str], reason: str, ticket: str) -> "BatchResult":
        """Reveal many ids at once. Every id counts against the daily limit and gets its own audit row."""
        user = (user or "").strip().lower()
        if not self._s.demask_enabled:
            raise DemaskError("Demasking is switched off.")
        ids = list(dict.fromkeys(s.strip() for s in subscribers if s and s.strip()))
        if not ids:
            raise DemaskError("The file has no subscriber ids.")
        if len(ids) > self._s.demask_batch_limit:
            raise DemaskError(f"At most {self._s.demask_batch_limit} ids per batch (the file has {len(ids)}).")
        try:
            ids = [check_id(i) for i in ids]
        except ValueError as exc:
            raise DemaskError(f"A subscriber id is not valid: {exc}") from exc
        reason, ticket = (reason or "").strip(), (ticket or "").strip()
        if not self.is_allowed(user):
            self._audit(user, "(batch)", reason, ticket, "DENIED_NOT_AUTHORISED")
            raise DemaskError("You are not authorised to reveal phone numbers.")
        if len(reason) < MIN_REASON_CHARS:
            raise DemaskError(f"Give a reason of at least {MIN_REASON_CHARS} characters.")
        if not _TICKET.match(ticket):
            raise DemaskError("Ticket must be 3-32 letters, digits, '_' or '-'.")
        remaining = self.remaining_today(user)
        if len(ids) > remaining:
            self._audit(user, "(batch)", reason, ticket, "DENIED_DAILY_LIMIT")
            raise DemaskError(f"This batch has {len(ids)} ids but you have {remaining} reveals left today.")
        found = self._repo.lookup_msisdns(ids)
        try:  # no audit rows, no numbers
            self._ensure_audit()
            self._repo.write_audit_many(user, list(found), reason[:500], ticket, "REVEALED")
            missing = [i for i in ids if i not in found]
            if missing:
                self._repo.write_audit_many(user, missing, reason[:500], ticket, "NOT_FOUND")
        except Exception as exc:
            raise DemaskError("Audit log is unavailable, so nothing was revealed.") from exc
        rows = [{"subscriber": i, "msisdn": found.get(i)} for i in ids]
        return BatchResult(rows, len(found), len(ids) - len(found), remaining - len(found))

    def _audit(self, user: str, sub: str, reason: str, ticket: str, outcome: str,
               strict: bool = False) -> None:
        try:
            self._ensure_audit()
            self._repo.write_audit(user, sub, reason[:500], ticket, outcome)
        except Exception as exc:
            if strict:  # no audit row, no reveal
                raise DemaskError("Audit log is unavailable, so the number was not revealed.") from exc
            # a failed denial log must not hide the denial itself
