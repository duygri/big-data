# Decision/Action API Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [x]`) syntax for tracking.

**Goal:** Add a local FastAPI service around the existing P95 review queue, with guarded Webhook, SMTP email, and Telegram notification adapters.

**Architecture:** Keep `pipeline/decisions.py` as the source of truth for P95 and queue generation. Add a read/preview API, isolated notification adapters, and a SQLite dispatch ledger; bind to loopback and require an explicit enable flag plus an API key before any send.

**Tech Stack:** Python, FastAPI, Uvicorn, standard-library `sqlite3`, `smtplib`, `urllib`; optional dependency file.

**Spec:** `docs/superpowers/specs/decision-action-fastapi-notifications.md`

## Global Constraints

- Keep the existing 24-month P95 calibration, 12-month holdout, and review queue results unchanged.
- Dispatch only actual holdout months with `review_required`; never dispatch future forecasts without actuals.
- Bind to `127.0.0.1` by default; do not add public hosting or a Colab tunnel.
- Sending is disabled by default and requires `DECISION_NOTIFICATIONS_ENABLED=true`, channel configuration, and an API key.
- Keep credentials out of Git, logs, manifests, and shared evidence.
- Keep a human responsible for reviewing alerts and taking any business action.
- Do not add or run tests unless the user asks for tests or implementation verification.

## Review Focus

- Duplicate API requests must not send the same month/channel alert twice; persist dispatch keys in SQLite before attempting delivery.
- Timeout or provider errors must return a sanitized per-channel failure and must not expose credentials or response bodies that may contain secrets.
- Missing optional credentials must leave health, review listing, and preview usable; dispatch must identify the channel as unconfigured without attempting a send.
- Malformed months, unknown months, calibration rows, within-threshold rows, and future forecasts must be rejected for dispatch.
- A service started in Colab must remain loopback-only and must not require public tunneling or credentials for preview.

---

## File Map

- `pipeline/decision_api.py`: FastAPI app factory, request/response models, queue reads, preview, dispatch route, API-key dependency.
- `pipeline/notifications.py`: payload rendering, adapter interface, and Webhook, SMTP, Telegram implementations.
- `pipeline/notification_state.py`: SQLite schema, idempotency reservation, and dispatch outcome persistence.
- `requirements-decision-api.txt`: optional API dependencies, separate from the existing runner.
- `DECISION_API.md`: settings, local/Colab commands, preview and dispatch usage, and operational limits.
- `COLAB_RUN.md`, `README.md`, `plan.md`, `ARCHITECTURE.md`, `RULES.md`, `TASKS.md`, `PROGRESS.md`, `REVIEW.md`, and `docs/superpowers/specs/full-pipeline-nyc-tlc.md`: concise pipeline and run instructions consistent with the feature.
- `Bao_cao_NYC_Yellow_Taxi_Pipeline_Analytics.docx` and `.pdf`: update Decision/Action after implementation evidence exists, then render and inspect the synchronized Word/PDF outputs before delivery.

## Task 1: FastAPI queue, health, and preview endpoints

**Files:**
- Create: `pipeline/decision_api.py`
- Create: `requirements-decision-api.txt`
- Create: `DECISION_API.md`

**Interfaces:**
- `create_app(queue_path: Path | None = None, state_db_path: Path | None = None, settings: Settings | None = None) -> FastAPI`
- `Settings`: queue CSV path, SQLite path, enable flag, API key, webhook URL, SMTP fields, and Telegram token/chat ID.
- `GET /health -> {status: "ok", schema_version: 1}`
- `GET /reviews?status=&month= -> {count, items}`
- `POST /notifications/preview` accepts `{"months": ["YYYY-MM", ...]}` and returns rendered aggregate alerts without sending.

- [x] Add `fastapi>=0.115,<1.0` and `uvicorn>=0.32,<1.0` to the optional dependency file; leave existing CLI dependencies unchanged.
- [x] Implement `Settings.from_env()` using `DECISION_QUEUE_CSV`, `DECISION_STATE_DB`, `DECISION_NOTIFICATIONS_ENABLED`, `DECISION_API_KEY`, `DECISION_WEBHOOK_URL`, `DECISION_SMTP_HOST`, `DECISION_SMTP_PORT`, `DECISION_SMTP_USERNAME`, `DECISION_SMTP_PASSWORD`, `DECISION_EMAIL_FROM`, `DECISION_EMAIL_TO`, `DECISION_TELEGRAM_BOT_TOKEN`, and `DECISION_TELEGRAM_CHAT_ID`; keep notifications disabled if the flag is absent.
- [x] Implement `create_app(...)`, read the CSV queue with standard-library CSV parsing, and validate query months as `YYYY-MM`.
- [x] Make preview accept only existing `review_required` holdout rows and return actual, forecast, APE, threshold, source file, and human review action.
- [x] Add a startup check that produces a clear configuration error when the queue is missing or has required columns absent.
- [x] Add local launch and loopback-only preview instructions to `DECISION_API.md`.

## Task 2: Notification adapters and dispatch ledger

**Files:**
- Create: `pipeline/notifications.py`
- Create: `pipeline/notification_state.py`
- Modify: `pipeline/decision_api.py`

**Interfaces:**
- `NotificationPayload(month: str, subject: str, text: str, data: Mapping[str, object])`
- `NotificationAdapter.send(payload: NotificationPayload) -> DeliveryResult`
- `DeliveryResult(channel: str, status: str, detail: str = "")`
- `NotificationState.reserve(idempotency_key: str, month: str, channel: str) -> bool`
- `NotificationState.finish(idempotency_key: str, status: str, safe_detail: str = "") -> None`
- `POST /notifications/dispatch` accepts `{"months": [...], "channels": ["webhook", "email", "telegram"]}` and requires `X-API-Key`.

- [x] Build sanitized JSON payloads from the same rows accepted by preview; exclude trip-level information and secrets.
- [x] Implement Webhook POST with JSON, SMTP email with TLS, and Telegram Bot API using standard-library network clients and finite timeouts.
- [x] Read endpoint, sender/recipient, tokens, and passwords only from named environment variables; never include their values in errors.
- [x] Do not log the webhook URL, even if it contains a provider token.
- [x] Create SQLite dispatch table with unique idempotency key, timestamp, month, channel, status, and sanitized detail; reserve before network I/O.
- [x] Implement dispatch authorization: require a configured API key, enabled flag, explicitly requested configured channel, and one or more eligible review rows.
- [x] Return per-month/per-channel results; skip an already reserved key and report it as already attempted without sending again.
- [x] Keep health, reviews, and preview available when optional channel credentials are missing.

## Task 3: Colab and local operation guide

**Files:**
- Modify: `DECISION_API.md`
- Modify: `COLAB_RUN.md`

**Interfaces:**
- Local service command: `python -m uvicorn pipeline.decision_api:app --host 127.0.0.1 --port 8000`
- Colab calls the service through `http://127.0.0.1:8000`; no tunnel or public host.

- [x] Document optional dependency installation without changing the pipeline runner installation path.
- [x] Document environment-variable setup, Colab Secrets usage, safe preview, API-key creation, and explicit dispatch opt-in.
- [x] State that preview over the real review queue is the default demo; do not claim provider delivery without a configured channel and a recorded successful response.
- [x] Explain how to stop the local/Colab service and where the SQLite dispatch ledger is stored.

## Task 4: Pipeline documentation and report update

**Files:**
- Modify: `README.md`
- Modify: `plan.md`
- Modify: `ARCHITECTURE.md`
- Modify: `RULES.md`
- Modify: `TASKS.md`
- Modify: `PROGRESS.md`
- Modify: `REVIEW.md`
- Modify: `docs/superpowers/specs/full-pipeline-nyc-tlc.md`
- Modify: `Bao_cao_NYC_Yellow_Taxi_Pipeline_Analytics.docx`
- Regenerate: `Bao_cao_NYC_Yellow_Taxi_Pipeline_Analytics.pdf` from the rendered DOCX.

- [x] Update Decision/Action wording and diagrams to show P95 queue → FastAPI preview/API → optional configured channels, with human review as the final decision.
- [x] Record security defaults, eligible queue states, idempotency, and the fact that forecast-only rows remain pending actuals.
- [x] Record implementation status and evidence without claiming notification delivery when only preview was demonstrated.
- [x] Update only the relevant report sections, preserving existing uncommitted edits; add a compact technology/flow figure and a real preview artifact or screenshot from the actual queue. Retain slide-aligned terminology and avoid long prose.
- [x] Render the DOCX to page images and inspect the changed pages for layout, figure legibility, and page breaks.
- [x] Confirm only the intended source, docs, and report files changed; leave unrelated dashboard and report edits untouched.

## Execution method

Implement sequentially in this session using `superpowers:executing-plans`. Keep existing user changes in the worktree; do not commit or publish unless separately requested.
