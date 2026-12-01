# Decision/Action API

The service exposes the real P95 review queue through FastAPI. It supports a no-send preview and optional Webhook, SMTP email, and Telegram delivery. The P95 calculation remains in `pipeline/decisions.py`.

## Start locally

Use Python 3.8 or newer. Create the queue with the existing CLI if it is not present; this packages existing artifacts and does not rerun Spark or the forecast models.

```powershell
python -m pip install -r requirements-decision-api.txt
python run_full_pipeline.py --root .
$env:DECISION_QUEUE_CSV = "data/gold/decision/monthly_review_queue.csv"
$env:DECISION_NOTIFICATIONS_ENABLED = "false"
python -m uvicorn pipeline.decision_api:app --host 127.0.0.1 --port 8000
```

The server listens only on the local machine. Open a second terminal to read the queue or preview an eligible month:

```powershell
Invoke-RestMethod http://127.0.0.1:8000/health
Invoke-RestMethod http://127.0.0.1:8000/reviews?status=review_required
$body = '{"months":["2025-10"]}'
Invoke-RestMethod http://127.0.0.1:8000/notifications/preview -Method Post -ContentType "application/json" -Body $body
```

Preview returns aggregate actual, forecast, APE, threshold, source, and review action. It does not send anything. The current real queue flags `2025-10`, `2025-11`, and `2025-12` for review; later forecast months remain pending actuals.

## Recorded one-time Webhook demo

On 2026-11-30, the API dispatched the real holdout alert for 2025-10 to a temporary free Webhook.site URL. The API returned sent, and the receiver recorded one POST with the aggregate payload. The URL/token is omitted. Separately, one test email was sent from Gmail through the connected Gmail API; its masked metadata summary is in [Gmail test evidence](evidence/gmail_api_test_2026_11_30.json). This did not call the project SMTP adapter or prove that the recipient opened the message. The SMTP adapter and Telegram remain untested. See [Webhook request evidence](evidence/decision_webhook_delivery_2025_10.json) and [delivery figure](artifacts/decision_webhook_delivery_2025_10.png).

## Run in Colab

After the project bundle and generated queue are available on Drive, install the optional dependencies and start the API in a notebook cell. The service remains reachable only inside that Colab runtime.

```python
%cd /content/drive/MyDrive/NYC_TLC_Full_Pipeline
%pip install -r requirements-decision-api.txt

import os
import threading
import time
import urllib.request
import json
import uvicorn

os.environ["DECISION_QUEUE_CSV"] = "data/gold/decision/monthly_review_queue.csv"
os.environ["DECISION_NOTIFICATIONS_ENABLED"] = "false"
api_server = uvicorn.Server(uvicorn.Config(
    "pipeline.decision_api:app", host="127.0.0.1", port=8000, log_level="warning"
))
api_thread = threading.Thread(target=api_server.run, daemon=True)
api_thread.start()
time.sleep(2)

request = urllib.request.Request(
    "http://127.0.0.1:8000/notifications/preview",
    data=json.dumps({"months": ["2025-10"]}).encode("utf-8"),
    headers={"Content-Type": "application/json"},
    method="POST",
)
print(urllib.request.urlopen(request).read().decode("utf-8"))
```

Stop the server at the end of the session:

```python
api_server.should_exit = True
```

## Optional delivery channels

Set credentials in the process environment or Colab Secrets. Do not put real values in a notebook, `.env` committed to Git, or report screenshot.

In Colab, store each sensitive value in Colab Secrets, then load it into the process only when the group intends to send a real notification:

```python
from google.colab import userdata
import os

os.environ["DECISION_API_KEY"] = userdata.get("DECISION_API_KEY")
os.environ["DECISION_NOTIFICATIONS_ENABLED"] = "true"
os.environ["DECISION_TELEGRAM_BOT_TOKEN"] = userdata.get("DECISION_TELEGRAM_BOT_TOKEN")
os.environ["DECISION_TELEGRAM_CHAT_ID"] = userdata.get("DECISION_TELEGRAM_CHAT_ID")
```

Restart the API process after changing environment values. Then call dispatch explicitly with the same API key in `X-API-Key`. Do not run this setup for preview-only demos.

| Channel | Environment variables |
| --- | --- |
| Webhook | `DECISION_WEBHOOK_URL` |
| Email | `DECISION_SMTP_HOST`, `DECISION_SMTP_PORT`, `DECISION_SMTP_USERNAME`, `DECISION_SMTP_PASSWORD`, `DECISION_EMAIL_FROM`, `DECISION_EMAIL_TO` |
| Telegram | `DECISION_TELEGRAM_BOT_TOKEN`, `DECISION_TELEGRAM_CHAT_ID` |

Real dispatch is off unless `DECISION_NOTIFICATIONS_ENABLED=true`, `DECISION_API_KEY` is set, and a configured channel is explicitly selected in `POST /notifications/dispatch` with the `X-API-Key` header. Each alert is reserved in `data/gold/decision/notification_state.sqlite` before network delivery. A repeated request for the same month and channel is skipped, including after a failed or interrupted attempt. The ledger keeps only aggregate alert data and sanitized status codes.

The service sends alerts only for actual holdout months marked `review_required`. Calibration rows, months within threshold, and future forecasts without actuals are rejected. The recipient must review the actual, forecast, and context before deciding what to do. The service does not change fares, dispatch vehicles, or take other taxi operations actions.
