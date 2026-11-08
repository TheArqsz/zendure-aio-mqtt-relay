"""Tests for the app entrypoint run.py against a fake Supervisor."""

import json
import os
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

APP = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "zendure_relay"
)
PASSWORD = "s3cr3t-PW-xyz"

STUB = """\
import json, os, sys
with open(os.environ["DUMP_FILE"], "w") as fh:
    json.dump(dict(os.environ), fh)
print("stub relay started")
"""


class Fake:
    """Fake Supervisor; `script` lists (status, body) replies, the last repeats."""

    def __init__(self, script):
        self.script = list(script)
        self.calls = 0
        self.auth = []
        outer = self

        class H(BaseHTTPRequestHandler):
            def do_GET(self):
                outer.auth.append(self.headers.get("Authorization"))
                idx = min(outer.calls, len(outer.script) - 1)
                outer.calls += 1
                status, body = outer.script[idx]
                raw = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def log_message(self, *a):
                pass

        self.srv = HTTPServer(("127.0.0.1", 0), H)
        self.url = f"http://127.0.0.1:{self.srv.server_port}"
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()

    def close(self):
        self.srv.shutdown()


def ok(ssl=False, port=1883):
    return (
        200,
        {
            "result": "ok",
            "data": {
                "addon": "Mosquitto broker",
                "host": "core-mosquitto",
                "port": port,
                "ssl": ssl,
                "username": "addons",
                "password": PASSWORD,
                "protocol": "3.1.1",
            },
        },
    )


@pytest.fixture
def fake():
    made = []

    def make(script):
        f = Fake(script)
        made.append(f)
        return f

    yield make
    for f in made:
        f.close()


def run(tmp_path, fake_srv, options, retry_timeout="3", token="tok-123"):
    opts = tmp_path / "options.json"
    opts.write_text(json.dumps(options))
    stub = tmp_path / "stub.py"
    stub.write_text(STUB)
    dump = tmp_path / "dump.json"
    env = {
        "PATH": os.environ.get("PATH", ""),
        "OPTIONS_FILE": str(opts),
        "SUPERVISOR_URL": fake_srv.url,
        "RELAY_SCRIPT": str(stub),
        "RELAY_RUN_UID": "0",
        "DUMP_FILE": str(dump),
        "SUPERVISOR_RETRY_TIMEOUT_S": retry_timeout,
        "SUPERVISOR_RETRY_BASE_S": "0.2",
    }
    if token:
        env["SUPERVISOR_TOKEN"] = token
    p = subprocess.run(
        [sys.executable, os.path.join(APP, "run.py")],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    child = json.loads(dump.read_text()) if dump.exists() else None
    return p, child


DEFAULTS = {
    "log_level": "WARNING",
    "log_payloads": False,
    "ingress_publish_filter": True,
    "uplink_max_age_s": 5,
    "downlink_max_age_s": 10,
    "status_topic": "zendure-relay",
    "discovery": True,
    "device_id": "deviceId",
}


def test_options_mapping(tmp_path, fake):
    f = fake([ok()])
    opts = dict(
        DEFAULTS,
        aio_allowed_ips="192.0.2.50, 192.0.2.60/32",
        topic_prefix="/abc/",
        device_id="dev1",
        log_level="debug",
        log_payloads=True,
        ingress_publish_filter=False,
        uplink_max_age_s=7,
        downlink_max_age_s=12,
        status_topic="zendure-aio-mqtt-relay",
        discovery=False,
    )
    p, e = run(tmp_path, f, opts)
    assert p.returncode == 0, p.stderr
    assert e["REMOTE_MQTT_HOST"] == "core-mosquitto"
    assert e["REMOTE_MQTT_PORT"] == "1883"
    assert e["REMOTE_MQTT_USERNAME"] == "addons"
    assert e["REMOTE_MQTT_PASSWORD"] == PASSWORD
    assert e["REMOTE_CLIENT_ID"] == "zendure-aio-mqtt-relay"
    assert e["LOG_LEVEL"] == "DEBUG"
    assert e["LOG_MQTT_PAYLOADS"] == "1"
    assert e["INGRESS_PUBLISH_FILTER"] == "0"
    assert e["DISCOVERY"] == "0"
    assert e["UPLINK_MAX_AGE_S"] == "7" and e["DOWNLINK_MAX_AGE_S"] == "12"
    assert e["STATUS_TOPIC"] == "zendure-aio-mqtt-relay"
    assert e["MQTT_TOPIC_PREFIX"] == "/abc/" and e["MQTT_DEVICE_ID"] == "dev1"
    assert e["AIO_ALLOWED_IPS"] == "192.0.2.50,192.0.2.60/32,172.30.32.2"
    assert (e["INGRESS_BIND"], e["INGRESS_PORT"], e["EMBEDDED_BROKER_PORT"]) == (
        "0.0.0.0",
        "18830",
        "1884",
    )
    assert "SUPERVISOR_TOKEN" not in e
    assert f.auth == ["Bearer tok-123"]


def test_defaults_leave_script_defaults(tmp_path, fake):
    p, e = run(tmp_path, fake([ok()]), dict(DEFAULTS))
    assert p.returncode == 0, p.stderr
    assert "MQTT_TOPIC_PREFIX" not in e
    assert e["MQTT_DEVICE_ID"] == "deviceId"
    assert e["AIO_ALLOWED_IPS"] == ""
    assert e["REMOTE_MQTT_TLS"] == "0"


def test_ssl_flag(tmp_path, fake):
    p, e = run(tmp_path, fake([ok(ssl=True, port=8883)]), dict(DEFAULTS))
    assert p.returncode == 0, p.stderr
    assert e["REMOTE_MQTT_TLS"] == "1" and e["REMOTE_MQTT_PORT"] == "8883"


def test_password_never_printed(tmp_path, fake):
    p, _ = run(tmp_path, fake([ok()]), dict(DEFAULTS, log_level="DEBUG"))
    assert p.returncode == 0
    assert PASSWORD not in p.stdout and PASSWORD not in p.stderr
    assert "password=***" in p.stdout


def test_retry_then_success(tmp_path, fake):
    f = fake([(503, {"result": "error"}), (400, {"result": "error"}), ok()])
    p, e = run(tmp_path, f, dict(DEFAULTS))
    assert p.returncode == 0, p.stderr
    assert f.calls == 3
    assert e["REMOTE_MQTT_HOST"] == "core-mosquitto"
    assert PASSWORD not in p.stdout + p.stderr


def test_retry_timeout_exit(tmp_path, fake):
    f = fake([(503, {"result": "error"})])
    p, e = run(tmp_path, f, dict(DEFAULTS), retry_timeout="1")
    assert p.returncode != 0
    assert e is None
    assert "unavailable" in p.stderr
    assert f.calls >= 2


def test_missing_token(tmp_path, fake):
    p, e = run(tmp_path, fake([ok()]), dict(DEFAULTS), token=None)
    assert p.returncode != 0 and "SUPERVISOR_TOKEN" in p.stderr and e is None


@pytest.mark.parametrize(
    "patch,msg",
    [
        ({"log_level": "LOUD"}, "log_level"),
        ({"uplink_max_age_s": 0}, "uplink_max_age_s"),
        ({"downlink_max_age_s": "10"}, "downlink_max_age_s"),
        ({"log_payloads": "yes"}, "log_payloads"),
        ({"aio_allowed_ips": "192.0.2.1, nonsense"}, "aio_allowed_ips"),
        ({"device_id": "a/b"}, "device_id"),
        ({"device_id": ""}, "device_id"),
        ({"device_id": None}, "device_id"),
        ({"topic_prefix": "//"}, "topic_prefix"),
        ({"status_topic": "a/#"}, "status_topic"),
        ({"status_topic": ""}, "status_topic"),
    ],
)
def test_invalid_options(tmp_path, fake, patch, msg):
    f = fake([ok()])
    p, e = run(tmp_path, f, dict(DEFAULTS, **patch))
    assert p.returncode != 0
    assert msg in p.stderr
    assert e is None
    assert f.calls == 0  # validated before contacting the Supervisor


def test_unreadable_options(tmp_path, fake):
    f = fake([ok()])
    opts = tmp_path / "options.json"
    opts.write_text("{not json")
    env = {
        "PATH": os.environ["PATH"],
        "OPTIONS_FILE": str(opts),
        "SUPERVISOR_URL": f.url,
        "SUPERVISOR_TOKEN": "t",
    }
    p = subprocess.run(
        [sys.executable, os.path.join(APP, "run.py")],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert p.returncode != 0 and "options.json" in p.stderr
