#!/usr/bin/env python3
"""Entrypoint of the Home Assistant app that runs the Zendure relay.

The script reads the app options from ``/data/options.json``, asks the
Supervisor for the credentials of the MQTT service, maps both to the
environment variables of the relay, drops root privileges and replaces itself
with the relay process. The broker password is never printed.

Only the standard library is used. The environment variables below exist for
tests and are not part of the app's interface: ``SUPERVISOR_URL``,
``OPTIONS_FILE``, ``RELAY_SCRIPT``, ``RELAY_RUN_UID``,
``SUPERVISOR_RETRY_TIMEOUT_S`` and ``SUPERVISOR_RETRY_BASE_S``.
"""

import ipaddress
import json
import os
import sys
import time
import urllib.error
import urllib.request
from typing import Any, NoReturn

OPTIONS_FILE = os.environ.get("OPTIONS_FILE", "/data/options.json")
SUPERVISOR_URL = os.environ.get("SUPERVISOR_URL", "http://supervisor").rstrip("/")
RELAY_SCRIPT = os.environ.get("RELAY_SCRIPT", "/app/zendure_mqtt_relay.py")
RUN_UID = int(os.environ.get("RELAY_RUN_UID", "10001"))
RETRY_TIMEOUT_S = float(os.environ.get("SUPERVISOR_RETRY_TIMEOUT_S", "60"))
RETRY_BASE_S = float(os.environ.get("SUPERVISOR_RETRY_BASE_S", "1"))
# The Supervisor's watchdog probes the ingress port from this address.
SUPERVISOR_IP = "172.30.32.2"
LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR")


def log(msg: str) -> None:
    """Print a progress message to standard output."""
    print(f"[run.py] {msg}", flush=True)


def fail(msg: str) -> NoReturn:
    """Print an error to standard error and exit with status 1."""
    print(f"[run.py] ERROR: {msg}", file=sys.stderr, flush=True)
    sys.exit(1)


def load_options() -> dict[str, Any]:
    """Load the app options.

    Returns:
        The parsed JSON object. Exits with an error if the file is unreadable
        or does not hold an object.
    """
    try:
        with open(OPTIONS_FILE, encoding="utf-8") as fh:
            opts = json.load(fh)
    except (OSError, ValueError) as err:
        fail(f"cannot read {OPTIONS_FILE}: {err}")
    if not isinstance(opts, dict):
        fail(f"{OPTIONS_FILE} must hold a JSON object")
    return opts


def _text(opts: dict[str, Any], key: str, default: str = "") -> str:
    """Return a text option, stripped, or ``default`` when it is unset."""
    value = opts.get(key)
    if value is None:
        return default
    if not isinstance(value, str):
        fail(f"option {key} must be text")
    return value.strip()


def _bool(opts: dict[str, Any], key: str, default: bool) -> bool:
    """Return a boolean option."""
    value = opts.get(key, default)
    if not isinstance(value, bool):
        fail(f"option {key} must be true or false")
    return value


def _int(opts: dict[str, Any], key: str, default: int, lo: int, hi: int) -> int:
    """Return an integer option within ``lo`` and ``hi``."""
    value = opts.get(key, default)
    if isinstance(value, bool) or not isinstance(value, int) or not lo <= value <= hi:
        fail(f"option {key} must be a whole number from {lo} to {hi}")
    return value


def options_to_env(opts: dict[str, Any]) -> dict[str, str]:
    """Validate the options and map them to relay environment variables.

    Args:
        opts: Options read from the options file.

    Returns:
        The environment variables to pass to the relay. Exits with an error on
        the first invalid or missing option.
    """
    env: dict[str, str] = {}
    level = _text(opts, "log_level", "WARNING").upper()
    if level not in LOG_LEVELS:
        fail(f"option log_level must be one of {', '.join(LOG_LEVELS)}")
    env["LOG_LEVEL"] = level
    env["LOG_MQTT_PAYLOADS"] = "1" if _bool(opts, "log_payloads", False) else "0"
    publish_filter = _bool(opts, "ingress_publish_filter", True)
    env["INGRESS_PUBLISH_FILTER"] = "1" if publish_filter else "0"
    env["DISCOVERY"] = "1" if _bool(opts, "discovery", True) else "0"
    env["UPLINK_MAX_AGE_S"] = str(_int(opts, "uplink_max_age_s", 5, 1, 600))
    env["DOWNLINK_MAX_AGE_S"] = str(_int(opts, "downlink_max_age_s", 10, 1, 600))

    status_topic = _text(opts, "status_topic", "zendure-relay").strip("/")
    if (
        not status_topic
        or any(c in status_topic for c in "+#")
        or any(c.isspace() for c in status_topic)
    ):
        fail(
            "option status_topic must be a non-empty topic without wildcards or spaces"
        )
    env["STATUS_TOPIC"] = status_topic

    prefix = _text(opts, "topic_prefix")
    if prefix:
        if not prefix.strip("/") or any(c in prefix for c in "+#"):
            fail("option topic_prefix must contain a name and no wildcards")
        env["MQTT_TOPIC_PREFIX"] = prefix
    device_id = _text(opts, "device_id")
    if not device_id:
        fail("option device_id is required, for example deviceId")
    if any(c in device_id for c in "/+#") or any(c.isspace() for c in device_id):
        fail("option device_id must be a single topic segment")
    env["MQTT_DEVICE_ID"] = device_id

    allowed = []
    for raw_item in _text(opts, "aio_allowed_ips").split(","):
        item = raw_item.strip()
        if not item:
            continue
        try:
            ipaddress.ip_network(item, strict=False)
        except ValueError as err:
            fail(f"option aio_allowed_ips has an invalid entry {item!r}: {err}")
        allowed.append(item)
    if allowed:
        # Keeps the watchdog probe from being logged as a rejected connection.
        allowed.append(SUPERVISOR_IP)
    env["AIO_ALLOWED_IPS"] = ",".join(allowed)
    return env


def fetch_mqtt_service() -> dict[str, Any]:
    """Fetch the MQTT service description from the Supervisor.

    Retries with exponential back-off (capped at 10 s) for up to
    ``RETRY_TIMEOUT_S`` seconds, because the broker app may still be starting.

    Returns:
        The ``data`` object of the Supervisor response. Exits with an error
        when the service stays unavailable.
    """
    token = os.environ.get("SUPERVISOR_TOKEN", "")
    if not token:
        fail("SUPERVISOR_TOKEN is not set")
    url = f"{SUPERVISOR_URL}/services/mqtt"
    deadline = time.monotonic() + RETRY_TIMEOUT_S
    delay = RETRY_BASE_S
    attempt = 0
    while True:
        attempt += 1
        try:
            req = urllib.request.Request(
                url, headers={"Authorization": f"Bearer {token}"}
            )
            with urllib.request.urlopen(req, timeout=10) as resp:
                payload = json.load(resp)
            data = payload.get("data") if isinstance(payload, dict) else None
            if (
                not isinstance(data, dict)
                or not data.get("host")
                or not data.get("port")
            ):
                raise ValueError("response has no data.host/data.port")
            return data
        except urllib.error.HTTPError as err:
            reason = f"HTTP {err.code} (is the MQTT broker app running?)"
        except (urllib.error.URLError, OSError, ValueError) as err:
            reason = f"{type(err).__name__}: {err}"
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            fail(
                f"Supervisor MQTT service unavailable after {attempt} attempts: "
                f"{reason}"
            )
        wait = min(delay, remaining)
        log(f"Supervisor MQTT service not ready ({reason}); retry in {wait:.1f}s")
        time.sleep(wait)
        delay = min(delay * 2, 10)


def remote_env(data: dict[str, Any]) -> dict[str, str]:
    """Map the Supervisor's MQTT service description to relay variables.

    Args:
        data: The ``data`` object returned by the Supervisor.

    Returns:
        The ``REMOTE_MQTT_*`` environment variables. Exits with an error when
        the port or the credentials are missing.
    """
    try:
        port = int(data["port"])
    except (TypeError, ValueError):
        fail("Supervisor returned an invalid MQTT port")
    user = data.get("username") or ""
    password = data.get("password") or ""
    if not user or not password:
        fail("Supervisor returned no MQTT username/password")
    return {
        "REMOTE_MQTT_HOST": str(data["host"]),
        "REMOTE_MQTT_PORT": str(port),
        "REMOTE_MQTT_TLS": "1" if data.get("ssl") else "0",
        "REMOTE_MQTT_USERNAME": str(user),
        "REMOTE_MQTT_PASSWORD": str(password),
    }


def drop_privileges() -> None:
    """Switch from root to ``RUN_UID``; do nothing if not running as root."""
    if os.geteuid() != 0 or RUN_UID == 0:
        return
    os.setgroups([])
    os.setgid(RUN_UID)
    os.setuid(RUN_UID)


def main() -> None:
    """Prepare the relay's environment and replace this process with the relay."""
    opts = load_options()
    env = options_to_env(opts)
    data = fetch_mqtt_service()
    env.update(remote_env(data))
    env.update(
        {
            "REMOTE_CLIENT_ID": "zendure-aio-mqtt-relay",
            "INGRESS_BIND": "0.0.0.0",
            "INGRESS_PORT": "18830",
            "EMBEDDED_BROKER_PORT": "1884",
        }
    )
    log(
        f"broker {env['REMOTE_MQTT_HOST']}:{env['REMOTE_MQTT_PORT']} "
        f"tls={env['REMOTE_MQTT_TLS']} user={env['REMOTE_MQTT_USERNAME']} password=***"
    )
    log(
        f"status_topic={env['STATUS_TOPIC']} log_level={env['LOG_LEVEL']} "
        f"allowed_ips={env['AIO_ALLOWED_IPS'] or '(any)'}"
    )
    child_env = dict(os.environ)
    child_env.pop("SUPERVISOR_TOKEN", None)
    child_env.update(env)
    try:
        drop_privileges()
    except OSError as err:
        fail(f"cannot drop privileges: {err}")
    os.execve(sys.executable, [sys.executable, RELAY_SCRIPT], child_env)


if __name__ == "__main__":
    main()
