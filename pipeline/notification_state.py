"""Persistent idempotency state for outgoing decision notifications."""

from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Optional


class NotificationState:
    def __init__(self, database_path: Path) -> None:
        self.database_path = Path(database_path).expanduser()
        self._initialize()

    def _connect(self) -> sqlite3.Connection:
        self.database_path.parent.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(str(self.database_path), timeout=15)
        connection.execute("PRAGMA busy_timeout = 15000")
        return connection

    def _initialize(self) -> None:
        with self._connect() as connection:
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS notification_dispatch (
                    idempotency_key TEXT PRIMARY KEY,
                    month TEXT NOT NULL,
                    channel TEXT NOT NULL,
                    attempted_at_utc TEXT NOT NULL,
                    status TEXT NOT NULL,
                    safe_detail TEXT NOT NULL DEFAULT ''
                )
                """
            )

    def reserve(self, idempotency_key: str, month: str, channel: str) -> bool:
        attempted_at = datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
        with self._connect() as connection:
            cursor = connection.execute(
                """
                INSERT OR IGNORE INTO notification_dispatch
                    (idempotency_key, month, channel, attempted_at_utc, status, safe_detail)
                VALUES (?, ?, ?, ?, 'in_progress', '')
                """,
                (idempotency_key, month, channel, attempted_at),
            )
            return cursor.rowcount == 1

    def finish(self, idempotency_key: str, status: str, safe_detail: str = "") -> None:
        if status not in {"sent", "failed"}:
            raise ValueError("Dispatch status must be sent or failed.")
        with self._connect() as connection:
            connection.execute(
                "UPDATE notification_dispatch SET status = ?, safe_detail = ? WHERE idempotency_key = ?",
                (status, str(safe_detail)[:160], idempotency_key),
            )

    def get(self, idempotency_key: str) -> Optional[Dict[str, str]]:
        with self._connect() as connection:
            row = connection.execute(
                """
                SELECT month, channel, attempted_at_utc, status, safe_detail
                FROM notification_dispatch WHERE idempotency_key = ?
                """,
                (idempotency_key,),
            ).fetchone()
        if row is None:
            return None
        return {
            "month": str(row[0]),
            "channel": str(row[1]),
            "attempted_at_utc": str(row[2]),
            "status": str(row[3]),
            "safe_detail": str(row[4]),
        }
