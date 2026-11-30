"""Optional Webhook, SMTP, and Telegram notification adapters."""

from __future__ import annotations

import json
import math
import smtplib
import socket
import ssl
import urllib.error
import urllib.request
from dataclasses import dataclass
from email.message import EmailMessage
from typing import Dict, Mapping, Optional, Protocol, Tuple
from urllib.parse import urlsplit


DELIVERY_TIMEOUT_SECONDS = 10


@dataclass(frozen=True)
class NotificationPayload:
    month: str
    subject: str
    text: str
    data: Mapping[str, object]


@dataclass(frozen=True)
class DeliveryResult:
    channel: str
    status: str
    detail: str = ""


class NotificationAdapter(Protocol):
    channel: str

    def send(self, payload: NotificationPayload) -> DeliveryResult:
        ...


def _finite_number(row: Mapping[str, str], key: str) -> float:
    value = float(row[key])
    if not math.isfinite(value):
        raise ValueError("Notification row contains non-finite numeric data.")
    return value


def notification_payload_from_row(row: Mapping[str, str]) -> NotificationPayload:
    data: Dict[str, object] = {
        "event": "nyc_tlc.review_required",
        "dataset_role": row["dataset_role"],
        "month": row["month"],
        "actual_total_revenue_usd": _finite_number(row, "actual_total_revenue_usd"),
        "forecast_total_revenue_usd": _finite_number(row, "forecast_total_revenue_usd"),
        "ape_pct": _finite_number(row, "ape_pct"),
        "threshold_pct": _finite_number(row, "threshold_pct"),
        "source_file": row["source_file"],
        "review_action": row["review_action"],
    }
    text = (
        "Tháng: {month}\n"
        "APE doanh thu: {ape:.2f}% (ngưỡng P95: {threshold:.2f}%)\n"
        "Actual: ${actual:,.2f}\n"
        "Dự báo: ${forecast:,.2f}\n"
        "Nguồn: {source}\n"
        "Đề xuất: {action}\n"
        "Người phụ trách cần kiểm tra và quyết định bước tiếp theo."
    ).format(
        month=row["month"],
        ape=data["ape_pct"],
        threshold=data["threshold_pct"],
        actual=data["actual_total_revenue_usd"],
        forecast=data["forecast_total_revenue_usd"],
        source=row["source_file"],
        action=row["review_action"],
    )
    return NotificationPayload(
        month=row["month"],
        subject="NYC TLC cần rà soát sai số tháng " + row["month"],
        text=text,
        data=data,
    )


def preview_payload(payload: NotificationPayload) -> dict:
    return {
        "month": payload.month,
        "subject": payload.subject,
        "text": payload.text,
        "data": dict(payload.data),
    }


def _post_json(url: str, body: Mapping[str, object]) -> Tuple[Optional[bytes], Optional[str]]:
    request = urllib.request.Request(
        url,
        data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
        headers={"Content-Type": "application/json", "Accept": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=DELIVERY_TIMEOUT_SECONDS) as response:
            status_code = int(response.getcode())
            response_body = response.read()
        if 200 <= status_code < 300:
            return response_body, None
        return None, "HTTP " + str(status_code)
    except urllib.error.HTTPError as exc:
        return None, "HTTP " + str(exc.code)
    except (socket.timeout, TimeoutError):
        return None, "timeout"
    except urllib.error.URLError:
        return None, "network error"
    except Exception:
        return None, "provider error"


class WebhookAdapter:
    channel = "webhook"

    def __init__(self, url: str) -> None:
        parsed = urlsplit(url)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            raise ValueError("Webhook URL must be an absolute HTTP or HTTPS URL.")
        self._url = url

    def send(self, payload: NotificationPayload) -> DeliveryResult:
        _, error = _post_json(self._url, dict(payload.data))
        if error is not None:
            return DeliveryResult(self.channel, "failed", error)
        return DeliveryResult(self.channel, "sent", "Webhook accepted message")


class SMTPAdapter:
    channel = "email"

    def __init__(
        self,
        host: str,
        port: int,
        sender: str,
        recipient: str,
        username: Optional[str] = None,
        password: Optional[str] = None,
    ) -> None:
        self._host = host
        self._port = port
        self._sender = sender
        self._recipient = recipient
        self._username = username
        self._password = password

    def send(self, payload: NotificationPayload) -> DeliveryResult:
        message = EmailMessage()
        message["Subject"] = payload.subject
        message["From"] = self._sender
        message["To"] = self._recipient
        message.set_content(payload.text)
        try:
            with smtplib.SMTP(self._host, self._port, timeout=DELIVERY_TIMEOUT_SECONDS) as client:
                client.ehlo()
                client.starttls(context=ssl.create_default_context())
                client.ehlo()
                if self._username and self._password:
                    client.login(self._username, self._password)
                refused = client.send_message(message)
            if refused:
                return DeliveryResult(self.channel, "failed", "SMTP refused recipient")
            return DeliveryResult(self.channel, "sent", "SMTP accepted message")
        except smtplib.SMTPAuthenticationError as exc:
            return DeliveryResult(self.channel, "failed", "SMTP authentication failed ({})".format(exc.smtp_code))
        except smtplib.SMTPResponseException as exc:
            return DeliveryResult(self.channel, "failed", "SMTP error ({})".format(exc.smtp_code))
        except (socket.timeout, TimeoutError):
            return DeliveryResult(self.channel, "failed", "timeout")
        except (OSError, smtplib.SMTPException):
            return DeliveryResult(self.channel, "failed", "SMTP network or protocol error")
        except Exception:
            return DeliveryResult(self.channel, "failed", "provider error")


class TelegramAdapter:
    channel = "telegram"

    def __init__(self, bot_token: str, chat_id: str) -> None:
        self._url = "https://api.telegram.org/bot{}/sendMessage".format(bot_token)
        self._chat_id = chat_id

    def send(self, payload: NotificationPayload) -> DeliveryResult:
        body = {"chat_id": self._chat_id, "text": payload.subject + "\n" + payload.text}
        response_body, error = _post_json(self._url, body)
        if error is not None or response_body is None:
            return DeliveryResult(self.channel, "failed", error or "provider error")
        try:
            result_body = json.loads(response_body.decode("utf-8"))
            if result_body.get("ok") is True:
                return DeliveryResult(self.channel, "sent", "Telegram accepted message")
            code = result_body.get("error_code")
            detail = "Telegram rejected message" if code is None else "Telegram error ({})".format(code)
            return DeliveryResult(self.channel, "failed", detail)
        except (ValueError, TypeError):
            return DeliveryResult(self.channel, "failed", "invalid provider response")
        except Exception:
            return DeliveryResult(self.channel, "failed", "provider error")


def create_adapters(settings: object) -> Dict[str, NotificationAdapter]:
    adapters: Dict[str, NotificationAdapter] = {}
    webhook_url = getattr(settings, "webhook_url", None)
    if webhook_url:
        try:
            adapters["webhook"] = WebhookAdapter(str(webhook_url))
        except ValueError:
            pass

    smtp_host = getattr(settings, "smtp_host", None)
    email_from = getattr(settings, "email_from", None)
    email_to = getattr(settings, "email_to", None)
    username = getattr(settings, "smtp_username", None)
    password = getattr(settings, "smtp_password", None)
    auth_is_complete = bool(username) == bool(password)
    if smtp_host and email_from and email_to and auth_is_complete:
        adapters["email"] = SMTPAdapter(
            str(smtp_host),
            int(getattr(settings, "smtp_port", 587)),
            str(email_from),
            str(email_to),
            str(username) if username else None,
            str(password) if password else None,
        )

    bot_token = getattr(settings, "telegram_bot_token", None)
    chat_id = getattr(settings, "telegram_chat_id", None)
    if bot_token and chat_id:
        adapters["telegram"] = TelegramAdapter(str(bot_token), str(chat_id))
    return adapters
