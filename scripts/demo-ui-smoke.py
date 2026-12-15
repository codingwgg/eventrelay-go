#!/usr/bin/env python3
"""Live UI smoke test against a running, idle make demo stack (stdlib only)."""
import hashlib
import hmac
import http.cookiejar
import json
import os
from pathlib import Path
import re
import time
import uuid
import urllib.parse
import urllib.request
from email.utils import parsedate_to_datetime

config = {}
for line in Path(os.environ.get("ENV_FILE", ".env")).read_text().splitlines():
    if line.strip() and not line.lstrip().startswith("#") and "=" in line:
        key, value = line.split("=", 1)
        config[key.strip()] = value.strip().strip("\"'")
config.update(os.environ)
token = config["ADMIN_TOKEN"]
secret = config["DEMO_WEBHOOK_SECRET"]
api = config.get("EVENTRELAY_URL", f"http://127.0.0.1:{config.get('RELAY_API_PORT',8080)}")
ui = config.get("DEMO_UI_URL", f"http://127.0.0.1:{config.get('RELAY_UI_PORT',8083)}")
sink = f"http://127.0.0.1:{config.get('RELAY_SINK_PORT',8082)}"
browser = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))

def request(url, data=None, headers=None, opener=None):
    req = urllib.request.Request(url, data=data, headers=headers or {})
    open_request = opener.open if opener is not None else urllib.request.urlopen
    with open_request(req, timeout=10) as response:
        return response.read().decode()

def mode(value):
    request(sink + "/mode", json.dumps({"mode": value}).encode(), {"Content-Type": "application/json"})

def status(event_id, expected):
    for _ in range(60):
        detail = json.loads(request(api + "/v1/admin/events/" + event_id, headers={"Authorization": "Bearer " + token}))
        if detail["event"]["status"] == expected:
            return detail
        time.sleep(1)
    raise AssertionError("Smoke event did not reach " + expected)

def page(path):
    html = request(ui + path, opener=browser)
    assert token not in html and secret not in html, "Credential exposed in HTML"
    return html

page("/")
page("/events")
external_id = "ui-smoke-" + str(uuid.uuid4())
payload = json.dumps({"scenario": "ui-smoke"}).encode()
# Use the API clock to avoid host/Docker VM clock drift.
with urllib.request.urlopen(api + "/health/live", timeout=10) as response:
    timestamp = str(int(parsedate_to_datetime(response.headers["Date"]).timestamp()))
signature = hmac.new(secret.encode(), timestamp.encode() + b"." + payload, hashlib.sha256).hexdigest()
try:
    mode("always-400")
    result = json.loads(request(api + "/v1/webhooks/demo", payload, {
        "Content-Type": "application/json", "X-Webhook-Id": external_id,
        "X-Webhook-Timestamp": timestamp, "X-Webhook-Signature": "v1=" + signature,
    }))
    event_id = result["event_id"]
    status(event_id, "dead_letter")
    html = page("/events/" + event_id)
    assert "Confirm Replay" in html
    csrf = re.search(r'name="csrf" value="([a-f0-9]{64})"', html).group(1)
finally:
    mode("")
form = urllib.parse.urlencode({"csrf": csrf, "reason": "UI smoke: downstream recovered"}).encode()
html = request(ui + "/events/" + event_id + "/replay", form,
               {"Content-Type": "application/x-www-form-urlencoded", "Origin": ui}, browser)
assert "Replay accepted" in html and token not in html
detail = status(event_id, "processed")
assert detail["event"]["cycle_no"] == 2 and len(detail["replays"]) == 1
assert "Confirm Replay" not in page("/events/" + event_id)
print("Demo UI live smoke passed: overview, events, detail, DLQ replay, cycle 2, credential isolation.")
