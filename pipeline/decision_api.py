"""Local API for reviewing P95 flags and dispatching controlled notifications."""

from __future__ import annotations

import csv
import hashlib
import hmac
import os
import re
from dataclasses import dataclass, replace
from enum import Enum
from pathlib import Path
from typing import Dict, List, Optional

from fastapi import Depends, FastAPI, Header, HTTPException, Query
from pydantic import BaseModel, Field, validator

from .decisions import QUEUE_COLUMNS
from .manifest import read_csv_rows
from .notification_state import NotificationState
from .notifications import (
    DeliveryResult,
    NotificationPayload,
    create_adapters,
    notification_payload_from_row,
    preview_payload,
)


QUEUE_RELATIVE_PATH = Path("data/gold/decision/monthly_review_queue.csv")
QUEUE_REQUIRED_COLUMNS = set(QUEUE_COLUMNS)
API_SCHEMA_VERSION = 1
MONTH_PATTERN = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")


@dataclass(frozen=True)
class Settings:
    queue_csv: Path
    state_db: Path
    notifications_enabled: bool = False
    api_key: str = ""
    webhook_url: Optional[str] = None
    smtp_host: Optional[str] = None
    smtp_port: int = 587
    smtp_username: Optional[str] = None
    smtp_password: Optional[str] = None
    email_from: Optional[str] = None
    email_to: Optional[str] = None
    telegram_bot_token: Optional[str] = None
    telegram_chat_id: Optional[str] = None

    @classmethod
    def from_env(cls) -> "Settings":
        project_root = Path(__file__).resolve().parent.parent
        enabled = os.environ.get("DECISION_NOTIFICATIONS_ENABLED", "false").strip().lower()
        return cls(
            queue_csv=Path(os.environ.get("DECISION_QUEUE_CSV", str(project_root / QUEUE_RELATIVE_PATH))).expanduser(),
            state_db=Path(os.environ.get(
                "DECISION_STATE_DB",
                str(project_root / "data/gold/decision/notification_state.sqlite"),
            )).expanduser(),
            notifications_enabled=enabled in {"1", "true", "yes", "on"},
            api_key=os.environ.get("DECISION_API_KEY", ""),
            webhook_url=os.environ.get("DECISION_WEBHOOK_URL") or None,
            smtp_host=os.environ.get("DECISION_SMTP_HOST") or None,
            smtp_port=int(os.environ.get("DECISION_SMTP_PORT", "587")),
            smtp_username=os.environ.get("DECISION_SMTP_USERNAME") or None,
            smtp_password=os.environ.get("DECISION_SMTP_PASSWORD") or None,
            email_from=os.environ.get("DECISION_EMAIL_FROM") or None,
            email_to=os.environ.get("DECISION_EMAIL_TO") or None,
            telegram_bot_token=os.environ.get("DECISION_TELEGRAM_BOT_TOKEN") or None,
            telegram_chat_id=os.environ.get("DECISION_TELEGRAM_CHAT_ID") or None,
        )


class MonthSelection(BaseModel):
    months: List[str] = Field(..., min_items=1, max_items=12)

    @validator("months")
    def validate_months(cls, month_values: List[str]) -> List[str]:
        for value in month_values:
            if not MONTH_PATTERN.fullmatch(value):
                raise ValueError("Month values must use YYYY-MM format.")
        if len(month_values) != len(set(month_values)):
            raise ValueError("Month values must be unique.")
        return month_values


class NotificationChannel(str, Enum):
    webhook = "webhook"
    email = "email"
    telegram = "telegram"


class DispatchRequest(MonthSelection):
    channels: List[NotificationChannel] = Field(..., min_items=1, max_items=3)

    @validator("channels")
    def validate_channels(cls, channel_values: List[NotificationChannel]) -> List[NotificationChannel]:
        if len(channel_values) != len(set(channel_values)):
            raise ValueError("Channel values must be unique.")
        return channel_values


def _read_review_rows(queue_path: Path) -> List[dict]:
    columns, rows = read_csv_rows(queue_path)
    missing = sorted(QUEUE_REQUIRED_COLUMNS.difference(columns))
    if missing:
        raise ValueError("Review queue is missing required columns: " + ", ".join(missing))
    months = [row.get("month", "") for row in rows]
    if len(months) != len(set(months)):
        raise ValueError("Review queue contains duplicate months.")
    return rows


def _month_to_row(rows: List[dict], requested_months: List[str], eligible_only: bool) -> List[dict]:
    by_month = {row.get("month", ""): row for row in rows}
    missing = [month for month in requested_months if month not in by_month]
    if missing:
        raise HTTPException(status_code=404, detail="Unknown month(s): " + ", ".join(missing))
    selected = [by_month[month] for month in requested_months]
    if eligible_only:
        ineligible = [
            row.get("month", "")
            for row in selected
            if row.get("status") != "review_required"
            or row.get("dataset_role") != "backtest"
            or row.get("alert", "").lower() != "true"
            or not row.get("actual_total_revenue_usd")
        ]
        if ineligible:
            raise HTTPException(
                status_code=422,
                detail="Only holdout rows with status review_required can be previewed or dispatched: "
                + ", ".join(ineligible),
            )
    return selected


def _build_preview_item(row: dict) -> dict:
    try:
        return preview_payload(notification_payload_from_row(row))
    except (KeyError, TypeError, ValueError):
        raise HTTPException(status_code=503, detail="Review queue contains invalid numeric data.")


def _queue_or_http_error(queue_path: Path) -> List[dict]:
    try:
        return _read_review_rows(queue_path)
    except (FileNotFoundError, ValueError, csv.Error, OSError):
        raise HTTPException(status_code=503, detail="Review queue is unavailable or invalid.")


def create_app(
    queue_path: Optional[Path] = None,
    state_db_path: Optional[Path] = None,
    settings: Optional[Settings] = None,
) -> FastAPI:
    active_settings = settings or Settings.from_env()
    if queue_path is not None:
        active_settings = replace(active_settings, queue_csv=Path(queue_path))
    if state_db_path is not None:
        active_settings = replace(active_settings, state_db=Path(state_db_path))

    app = FastAPI(title="NYC TLC Decision API", version=str(API_SCHEMA_VERSION))
    app.state.decision_settings = active_settings

    @app.on_event("startup")
    def validate_queue_on_startup() -> None:
        _read_review_rows(active_settings.queue_csv)

    @app.get("/health")
    def health() -> dict:
        return {"status": "ok", "schema_version": API_SCHEMA_VERSION}

    @app.get("/reviews")
    def list_reviews(
        status: Optional[str] = Query(default=None),
        month: Optional[str] = Query(default=None),
    ) -> dict:
        if month is not None and not MONTH_PATTERN.fullmatch(month):
            raise HTTPException(status_code=422, detail="Month must use YYYY-MM format.")
        rows = _queue_or_http_error(active_settings.queue_csv)
        if status is not None:
            rows = [row for row in rows if row.get("status") == status]
        if month is not None:
            rows = [row for row in rows if row.get("month") == month]
        return {"count": len(rows), "items": rows}

    @app.post("/notifications/preview")
    def preview_notifications(request: MonthSelection) -> dict:
        rows = _queue_or_http_error(active_settings.queue_csv)
        selected = _month_to_row(rows, request.months, eligible_only=True)
        return {
            "mode": "preview_only",
            "sent": False,
            "count": len(selected),
            "items": [_build_preview_item(row) for row in selected],
        }

    def require_dispatch_key(
        x_api_key: Optional[str] = Header(default=None, alias="X-API-Key"),
    ) -> None:
        if not active_settings.notifications_enabled:
            raise HTTPException(status_code=403, detail="Notification dispatch is disabled.")
        if not active_settings.api_key:
            raise HTTPException(status_code=503, detail="Notification API key is not configured.")
        if x_api_key is None or not hmac.compare_digest(
            x_api_key.encode("utf-8"), active_settings.api_key.encode("utf-8")
        ):
            raise HTTPException(status_code=401, detail="Invalid API key.")

    @app.post("/notifications/dispatch")
    def dispatch_notifications(
        request: DispatchRequest,
        _: None = Depends(require_dispatch_key),
    ) -> dict:
        rows = _queue_or_http_error(active_settings.queue_csv)
        selected = _month_to_row(rows, request.months, eligible_only=True)
        adapters = create_adapters(active_settings)
        state = NotificationState(active_settings.state_db)
        results: List[dict] = []
        for row in selected:
            try:
                payload: NotificationPayload = notification_payload_from_row(row)
            except (KeyError, TypeError, ValueError):
                raise HTTPException(status_code=503, detail="Review queue contains invalid numeric data.")
            for channel_value in request.channels:
                channel = channel_value.value
                adapter = adapters.get(channel)
                if adapter is None:
                    results.append({"month": row["month"], "channel": channel, "status": "unconfigured"})
                    continue
                key_source = "\0".join((row["dataset_role"], row["month"], row["status"], channel))
                idempotency_key = hashlib.sha256(key_source.encode("utf-8")).hexdigest()
                if not state.reserve(idempotency_key, row["month"], channel):
                    previous: Optional[Dict[str, str]] = state.get(idempotency_key)
                    results.append({
                        "month": row["month"],
                        "channel": channel,
                        "status": "already_attempted",
                        "previous_status": previous["status"] if previous else "unknown",
                    })
                    continue
                try:
                    delivery: DeliveryResult = adapter.send(payload)
                except Exception:
                    delivery = DeliveryResult(channel, "failed", "provider error")
                state.finish(idempotency_key, delivery.status, delivery.detail)
                results.append({
                    "month": row["month"],
                    "channel": channel,
                    "status": delivery.status,
                    "detail": delivery.detail,
                })
        return {"count": len(results), "results": results}

    return app


app = create_app()
