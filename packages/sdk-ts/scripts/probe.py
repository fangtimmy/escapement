"""Crash and idempotency probes for the daemon.

1. kill -9 in the middle of a tool call, restart, and check what the journal says;
2. the same delivery id 20 times at once, and count what actually landed.
"""

import json
import os
import signal
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

BASE = "http://127.0.0.1:7417"
DATA = "/tmp/esc-crash"
TOKEN = None


def token():
    # Re-read every call: the daemon writes this file at startup, and a cached half-written
    # value turns every later request into a 401.
    global TOKEN
    value = open(f"{DATA}/token").read().strip()
    if value:
        TOKEN = value
    return TOKEN
KEY = os.environ["ESCAPEMENT_STRESS_API_KEY"]
BIN = os.environ.get("ESCAPEMENTD", os.path.expanduser("~/Projects/escapement/target/debug/escapementd"))


def call(method, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(BASE + path, data=data, method=method)
    request.add_header("Authorization", f"Bearer {token()}")
    request.add_header("content-type", "application/json")
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            raw = response.read()
            return response.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as error:
        raw = error.read()
        return error.code, (json.loads(raw) if raw else None)


def start_daemon():
    process = subprocess.Popen(
        [BIN, "--listen", "127.0.0.1:7417"],
        env={**os.environ, "ESCAPEMENT_DATA_DIR": DATA},
        stdout=subprocess.DEVNULL,
        stderr=subprocess.STDOUT,
    )
    for _ in range(100):
        try:
            if call("GET", "/health")[0] == 200:
                return process
        except Exception:
            pass
        time.sleep(0.1)
    raise SystemExit("daemon did not start")

def provider_model():
    status, body = call(
        "POST",
        "/provider-models",
        {"base_url": "http://127.0.0.1:3425/v1", "api_key": KEY, "model": "chainreactors/deepseek-v4.1-flash"},
    )
    assert status in (200, 201), (status, body)
    return body["id"]


def session_entries(session):
    status, body = call("GET", f"/sessions/{session}/events?limit=1000")
    assert status == 200
    return body["items"]


# ---------------------------------------------------------------- 1. crash mid-tool

daemon = start_daemon()
model = provider_model()
status, agent = call(
    "POST",
    "/agents",
    {"name": "crash", "instructions": "Use bash when asked. Be terse.", "provider_model": model},
)
assert status in (200, 201), (status, agent)
print("agent", agent["id"], "model", model)

status, ack = call(
    "POST",
    f"/agents/{agent['id']}/deliver",
    {"inject": "turn", "content": [{"type": "text", "text": "Run bash: sleep 60 && echo done"}]},
)
print("delivered", status, ack)

# Wait for the tool call to open, then kill the process mid-command.
opened = None
for _ in range(120):
    entries = session_entries(agent["session"]["id"])
    if any(item["kind"] == "toolcall.start" for item in entries):
        opened = len(entries)
        break
    time.sleep(0.25)
print("toolcall.start seen:", opened is not None)

os.kill(daemon.pid, signal.SIGKILL)
daemon.wait()
print("daemon killed with SIGKILL")

daemon = start_daemon()
print("daemon restarted")

status, body = call("GET", f"/agents/{agent['id']}")
print("agent status after restart:", body["status"])
entries = session_entries(agent["session"]["id"])
kinds = [item["kind"] for item in entries]
print("journal tail after restart:", kinds[-4:])
print("open run recorded?", "run.start" in kinds and kinds[-1] != "run.end")

status, ack = call(
    "POST",
    f"/agents/{agent['id']}/deliver",
    {"inject": "turn", "content": [{"type": "text", "text": "Say recovered in one word."}]},
)
print("deliver after restart:", status)
recovered = None
for _ in range(240):
    status, body = call("GET", f"/agents/{agent['id']}")
    entries = session_entries(agent["session"]["id"])
    runs = [item for item in entries if item["kind"] in ("run.start", "run.end")]
    if body["status"] == "idle" and runs and runs[-1]["kind"] == "run.end":
        recovered = runs[-1]["event"].get("status")
        break
    time.sleep(0.25)
print("recovered run end:", recovered)
print("status now:", call("GET", f"/agents/{agent['id']}")[1]["status"])

# ---------------------------------------------------------------- 2. idempotent deliver

status, agent2 = call(
    "POST",
    "/agents",
    {"name": "idem", "instructions": "Be terse.", "provider_model": model},
)
print("agent2", status, agent2["id"])
delivery_id = "dl_probe_0001"
acks = []


def deliver_once():
    status, body = call(
        "POST",
        f"/agents/{agent2['id']}/deliver",
        {
            "id": delivery_id,
            "inject": "turn",
            "content": [{"type": "text", "text": "Say ok."}],
        },
    )
    acks.append((status, body))


threads = [threading.Thread(target=deliver_once) for _ in range(20)]
for thread in threads:
    thread.start()
for thread in threads:
    thread.join()

duplicates = sum(1 for _, body in acks if body and body.get("duplicate"))
fresh = sum(1 for _, body in acks if body and not body.get("duplicate"))
print(f"deliver x20 same id: {fresh} fresh, {duplicates} duplicate, statuses {sorted({s for s, _ in acks})}")
assert fresh == 1 and duplicates == 19, acks

for _ in range(240):
    status, body = call("GET", f"/agents/{agent2['id']}")
    if body["status"] == "idle":
        break
    time.sleep(0.25)
entries = session_entries(agent2["session"]["id"])
messages = [item for item in entries if item["kind"] == "user.message"]
print("user messages landed:", len(messages))
print("delivery refs:", [item["event"].get("delivery") for item in messages])

os.kill(daemon.pid, signal.SIGTERM)
daemon.wait()
print("ok")
