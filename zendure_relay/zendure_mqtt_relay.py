#!/usr/bin/env python3
"""MQTT relay between a Zendure AIO 2400 and an authenticated MQTT broker.

The AIO connects with anonymous MQTT 3.1 to a fixed broker address. This relay
accepts that connection, rewrites it to MQTT 3.1.1 and bridges the traffic to a
broker that requires credentials, typically the one used by Home Assistant.

Data paths:
    uplink:   AIO -> ingress -> embedded broker -> remote broker
    downlink: remote broker -> embedded broker -> ingress -> AIO

All configuration comes from environment variables, read once at import time.
"""

import asyncio
import contextlib
import ipaddress
import json
import logging
import os
import queue
import re
import signal
import socket
import sys
import threading
import time
from typing import Any

import paho.mqtt.client as mqtt
from amqtt.broker import Broker

LOG = logging.getLogger("zendure_mqtt_relay")

Network = ipaddress.IPv4Network | ipaddress.IPv6Network
Peer = tuple[Any, ...] | None
UplinkItem = tuple[float, str, bytes, int, bool]
DownlinkItem = tuple[float, str, bytes, int]

DEFAULT_TOPIC_PREFIX = "/yWF7hV/"


def _topic_prefix_from_env() -> str:
    """Read and validate MQTT_TOPIC_PREFIX.

    Returns:
        The value with surrounding whitespace removed; the AIO 2400 product key
        ``/yWF7hV/`` when the variable is unset.

    Raises:
        SystemExit: If the value contains no name.
    """
    value = os.getenv("MQTT_TOPIC_PREFIX", DEFAULT_TOPIC_PREFIX).strip()
    if not value.strip("/"):
        raise SystemExit(
            "MQTT_TOPIC_PREFIX must not be empty, for example "
            f"MQTT_TOPIC_PREFIX={DEFAULT_TOPIC_PREFIX}"
        )
    return value


def _device_id_from_env() -> str:
    """Read and validate MQTT_DEVICE_ID.

    Returns:
        The device ID with surrounding whitespace removed.

    Raises:
        SystemExit: If the variable is unset or is not a single topic segment.
    """
    value = os.getenv("MQTT_DEVICE_ID", "").strip()
    if not value:
        raise SystemExit(
            "MQTT_DEVICE_ID is required, for example MQTT_DEVICE_ID=deviceId"
        )
    if any(char in value for char in "/+#"):
        raise SystemExit("MQTT_DEVICE_ID must be one topic segment")
    return value


def validate_client_id(value: str) -> str:
    """Validate an MQTT client ID.

    Args:
        value: Candidate client ID.

    Returns:
        The unchanged client ID.

    Raises:
        SystemExit: If the ID is empty, longer than 64 characters or has spaces.
    """
    if not value or len(value) > 64 or any(ch.isspace() for ch in value):
        raise SystemExit("REMOTE_CLIENT_ID must be 1-64 characters with no whitespace")
    return value


def relay_id(status_topic: str) -> str:
    """Derive the stable ID used in discovery topics, unique IDs and the device.

    Args:
        status_topic: Base topic of the relay's own status messages.

    Returns:
        A fixed ID for the default status topic, otherwise one with a slug of
        the topic appended so that several relays never share entities.
    """
    if status_topic == DEFAULT_STATUS_TOPIC:
        return BASE_RELAY_ID
    slug = re.sub(r"[^A-Za-z0-9]+", "_", status_topic).strip("_") or "x"
    return f"{BASE_RELAY_ID}_{slug}"


_topic_prefix = _topic_prefix_from_env()
TOPIC_PREFIX = _topic_prefix.rstrip("/") + "/"
TOPIC_FILTER = TOPIC_PREFIX + "#"
PRODUCT_ID = _topic_prefix.strip("/")
DEVICE_ID = _device_id_from_env()
DOWNLINK_PREFIX = f"iot/{PRODUCT_ID}/{DEVICE_ID}/"
DOWNLINK_FILTER = DOWNLINK_PREFIX + "#"
INGRESS_BIND = os.getenv("INGRESS_BIND", "0.0.0.0")
INGRESS_PORT = int(os.getenv("INGRESS_PORT", "1883"))
EMBEDDED_BROKER_PORT = int(os.getenv("EMBEDDED_BROKER_PORT", "1884"))
PENDING: queue.Queue[UplinkItem] = queue.Queue(
    maxsize=int(os.getenv("MQTT_PENDING_LIMIT", "5000"))
)
DOWNLINK_PENDING: queue.Queue[DownlinkItem] = queue.Queue(
    maxsize=int(os.getenv("MQTT_PENDING_LIMIT", "5000"))
)
STOP = threading.Event()
REMOTE_READY = threading.Event()
LOCAL_READY = threading.Event()
LOG_MQTT_PAYLOADS = os.getenv("LOG_MQTT_PAYLOADS", "0") == "1"
REDACTED_KEY_MARKERS = ("token", "password", "secret", "authorization", "apikey")

UPLINK_MAX_AGE_S = float(os.getenv("UPLINK_MAX_AGE_S", "5"))
DOWNLINK_MAX_AGE_S = float(os.getenv("DOWNLINK_MAX_AGE_S", "10"))
INGRESS_PUBLISH_FILTER = os.getenv("INGRESS_PUBLISH_FILTER", "1") != "0"
AIO_ALLOWED_IPS_RAW = os.getenv("AIO_ALLOWED_IPS", "")
STATUS_TOPIC = (
    os.getenv("STATUS_TOPIC", "zendure-relay").strip() or "zendure-relay"
).rstrip("/")
STATUS_AVAILABILITY_TOPIC = STATUS_TOPIC + "/status"
STATUS_STATE_TOPIC = STATUS_TOPIC + "/state"
DISCOVERY = os.getenv("DISCOVERY", "1") != "0"
HEARTBEAT_INTERVAL_S = 10
SUMMARY_INTERVAL_S = 60
MAX_PUBLISH_PACKET = 1024 * 1024
MAX_BLOCKED_TOPICS_LOGGED = 100
CONNECT_TIMEOUT_S = 10

DEFAULT_STATUS_TOPIC = "zendure-relay"
BASE_RELAY_ID = "zendure_aio2400_relay"

REMOTE_CLIENT_ID = validate_client_id(os.getenv("REMOTE_CLIENT_ID", "zendure-relay"))

START_TIME = time.monotonic()


class Stats:
    """Thread-safe counters shared by the asyncio loop, paho and worker threads."""

    FIELDS = (
        "dropped_uplink",
        "dropped_downlink",
        "forwarded_uplink",
        "forwarded_downlink",
        "blocked_publishes",
    )

    def __init__(self) -> None:
        """Create zeroed counters."""
        self._lock = threading.Lock()
        self._values = dict.fromkeys(self.FIELDS, 0)
        self.last_uplink: float | None = None
        self.aio_clients = 0
        self.summary_count = 0
        self.summary_started = time.monotonic()
        self.summary_last_topic: str | None = None

    def inc(self, name: str, amount: int = 1) -> None:
        """Increase a named counter.

        Args:
            name: One of ``FIELDS``.
            amount: Value to add.
        """
        with self._lock:
            self._values[name] += amount

    def get(self, name: str) -> int:
        """Return the current value of a named counter."""
        with self._lock:
            return self._values[name]

    def add_clients(self, delta: int) -> None:
        """Adjust the number of connected AIO clients by ``delta``."""
        with self._lock:
            self.aio_clients += delta

    def mark_uplink(self, topic: str, now: float) -> tuple[int, float, str] | None:
        """Record an AIO message.

        Args:
            topic: Topic of the message.
            now: Monotonic timestamp of its arrival.

        Returns:
            ``(message count, seconds, last topic)`` when a periodic summary is
            due, otherwise ``None``.
        """
        with self._lock:
            self.last_uplink = now
            self.summary_count += 1
            self.summary_last_topic = topic
            if now - self.summary_started < SUMMARY_INTERVAL_S:
                return None
            summary = (self.summary_count, now - self.summary_started, topic)
            self.summary_count = 0
            self.summary_started = now
            return summary

    def snapshot(self, now: float) -> dict[str, Any]:
        """Return all counters plus uptime, uplink age and client count.

        Args:
            now: Current monotonic timestamp.

        Returns:
            A JSON-serialisable dictionary, the payload of the state topic.
        """
        with self._lock:
            data: dict[str, Any] = dict(self._values)
            age = None if self.last_uplink is None else round(now - self.last_uplink, 1)
            data.update(
                uptime_s=int(now - START_TIME),
                uplink_age_s=age,
                aio_clients=self.aio_clients,
            )
        return data


STATS = Stats()


def parse_allowed_ips(raw: str) -> list[Network]:
    """Parse a comma-separated list of IP addresses and CIDR networks.

    Args:
        raw: Value of ``AIO_ALLOWED_IPS``.

    Returns:
        The parsed networks; empty when ``raw`` has no entries.

    Raises:
        ValueError: If an entry is not a valid address or network.
    """
    networks: list[Network] = []
    for item in raw.split(","):
        stripped = item.strip()
        if stripped:
            networks.append(ipaddress.ip_network(stripped, strict=False))
    return networks


def ip_allowed(address: str, networks: list[Network]) -> bool:
    """Check a peer address against the allow-list.

    Args:
        address: Peer address, optionally with an IPv6 zone suffix.
        networks: Allowed networks. An empty list allows every address.

    Returns:
        True if the address is allowed.
    """
    if not networks:
        return True
    try:
        ip = ipaddress.ip_address(address.split("%", 1)[0])
    except ValueError:
        return False
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    return any(ip.version == net.version and ip in net for net in networks)


def is_loopback(address: str) -> bool:
    """Return True if ``address`` is a loopback address."""
    try:
        return ipaddress.ip_address(address.split("%", 1)[0]).is_loopback
    except ValueError:
        return False


def classify_uplink(
    stamp: float, now: float, max_age: float, remote_ready: bool
) -> str:
    """Decide what to do with a dequeued uplink item.

    Args:
        stamp: Monotonic time the item was queued.
        now: Current monotonic time.
        max_age: Maximum age in seconds.
        remote_ready: Whether the remote broker connection is up.

    Returns:
        ``"stale"``, ``"not_ready"`` or ``"send"``.
    """
    if now - stamp > max_age:
        return "stale"
    if not remote_ready:
        return "not_ready"
    return "send"


def classify_downlink(stamp: float, now: float, ttl: float, local_ready: bool) -> str:
    """Decide what to do with a dequeued downlink item.

    Args:
        stamp: Monotonic time the item was queued.
        now: Current monotonic time.
        ttl: Maximum age in seconds.
        local_ready: Whether the embedded broker client is connected.

    Returns:
        ``"stale"``, ``"wait"`` or ``"send"``.
    """
    if now - stamp > ttl:
        return "stale"
    if not local_ready:
        return "wait"
    return "send"


def parse_publish(first_byte: int, body: bytes) -> tuple[str, int, int | None]:
    """Extract topic, QoS and packet ID from a PUBLISH packet.

    Only the variable header is parsed, which is enough to filter by topic and
    to acknowledge a packet that is not forwarded.

    Args:
        first_byte: First byte of the fixed header (flags carry the QoS).
        body: Packet bytes after the fixed header.

    Returns:
        ``(topic, qos, packet_id)``; ``packet_id`` is None for QoS 0.

    Raises:
        ValueError: If the packet is malformed.
    """
    qos = (first_byte >> 1) & 0x03
    if qos == 3:
        raise ValueError("PUBLISH with invalid QoS 3")
    if len(body) < 2:
        raise ValueError("PUBLISH body too short")
    topic_length = int.from_bytes(body[:2], "big")
    topic_end = 2 + topic_length
    if topic_end > len(body):
        raise ValueError("PUBLISH topic exceeds packet")
    topic = body[2:topic_end].decode("utf-8", "replace")
    packet_id = None
    if qos:
        if topic_end + 2 > len(body):
            raise ValueError("PUBLISH packet id missing")
        packet_id = int.from_bytes(body[topic_end : topic_end + 2], "big")
    return topic, qos, packet_id


def publish_topic_allowed(topic: str) -> bool:
    """Return True if an AIO publish on ``topic`` may be forwarded."""
    return topic.startswith(TOPIC_PREFIX)


class BlockedTopicLog:
    """Warn once per distinct blocked topic, bounded to a fixed number of topics."""

    def __init__(self, limit: int = MAX_BLOCKED_TOPICS_LOGGED) -> None:
        """Create the log.

        Args:
            limit: Maximum number of distinct topics that are ever logged.
        """
        self.limit = limit
        self.seen: set[str] = set()
        self._cap_logged = False

    def should_log(self, topic: str) -> bool:
        """Return True the first time ``topic`` is seen and the cap allows it."""
        if topic in self.seen:
            return False
        if len(self.seen) >= self.limit:
            return False
        self.seen.add(topic)
        return True

    def cap_reached_once(self) -> bool:
        """Return True exactly once, after the topic cap has been reached."""
        if len(self.seen) >= self.limit and not self._cap_logged:
            self._cap_logged = True
            return True
        return False


BLOCKED_TOPICS = BlockedTopicLog()


class DropLogLimiter:
    """Allow one warning per interval and category.

    The first drop of a category is reported immediately; later drops are
    counted and reported with the next due line.
    """

    def __init__(self, interval: float = 60.0) -> None:
        """Create the limiter.

        Args:
            interval: Minimum seconds between two lines of one category.
        """
        self.interval = interval
        self._lock = threading.Lock()
        self._last: dict[str, float] = {}
        self._pending: dict[str, int] = {}

    def note(self, category: str, now: float) -> int | None:
        """Record a drop.

        Args:
            category: Drop category.
            now: Current monotonic time.

        Returns:
            The number of drops since the last logged line when a line is due,
            otherwise None.
        """
        with self._lock:
            count = self._pending.get(category, 0) + 1
            last = self._last.get(category)
            if last is not None and now - last < self.interval:
                self._pending[category] = count
                return None
            self._last[category] = now
            self._pending[category] = 0
            return count


DROP_LOG = DropLogLimiter()


def required_env(name: str) -> str:
    """Return a required environment variable.

    Raises:
        SystemExit: If the variable is unset or empty.
    """
    value = os.getenv(name)
    if not value:
        raise SystemExit(f"Required environment variable is missing: {name}")
    return value


def make_client(client_id: str) -> mqtt.Client:
    """Create a paho client with bounded queues and a capped reconnect backoff."""
    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=client_id,
    )
    client.reconnect_delay_set(min_delay=1, max_delay=30)
    client.max_inflight_messages_set(20)
    client.max_queued_messages_set(100)
    return client


def discovery_messages(
    status_topic: str | None = None,
) -> list[tuple[str, dict[str, Any]]]:
    """Build the Home Assistant MQTT discovery configs for the relay's entities.

    Args:
        status_topic: Base status topic; defaults to ``STATUS_TOPIC``.

    Returns:
        A list of ``(discovery topic, config payload)`` pairs.
    """
    status_topic = STATUS_TOPIC if status_topic is None else status_topic
    rid = relay_id(status_topic)
    availability_topic = status_topic + "/status"
    state_topic = status_topic + "/state"
    device = {
        "identifiers": [rid],
        "name": "Zendure AIO 2400 relay"
        + ("" if status_topic == DEFAULT_STATUS_TOPIC else f" ({status_topic})"),
    }
    availability = {
        "availability_topic": availability_topic,
        "payload_available": "online",
        "payload_not_available": "offline",
    }
    messages: list[tuple[str, dict[str, Any]]] = [
        (
            f"homeassistant/binary_sensor/{rid}/status/config",
            {
                "name": "Zendure relay",
                "unique_id": f"{rid}_status",
                "device_class": "connectivity",
                "state_topic": availability_topic,
                "payload_on": "online",
                "payload_off": "offline",
                **availability,
                "device": device,
            },
        ),
        (
            f"homeassistant/sensor/{rid}/uplink_age_s/config",
            {
                "name": "Zendure relay uplink age",
                "unique_id": f"{rid}_uplink_age_s",
                "state_topic": state_topic,
                "value_template": "{{ value_json.uplink_age_s }}",
                "unit_of_measurement": "s",
                "device_class": "duration",
                "state_class": "measurement",
                "expire_after": 60,
                **availability,
                "device": device,
            },
        ),
    ]
    for key, label in (
        ("dropped_uplink", "Zendure relay dropped uplink"),
        ("dropped_downlink", "Zendure relay dropped downlink"),
    ):
        messages.append(
            (
                f"homeassistant/sensor/{rid}/{key}/config",
                {
                    "name": label,
                    "unique_id": f"{rid}_{key}",
                    "state_topic": state_topic,
                    "value_template": "{{ value_json." + key + " }}",
                    "state_class": "total_increasing",
                    "entity_category": "diagnostic",
                    **availability,
                    "device": device,
                },
            )
        )
    return messages


def on_remote_connect() -> Any:
    """Build the ``on_connect`` callback of the remote broker client.

    On success the callback publishes availability and discovery, then
    subscribes to the downlink topics.
    """

    def callback(
        client: mqtt.Client,
        _userdata: Any,
        _flags: Any,
        reason_code: Any,
        _properties: Any,
    ) -> None:
        if reason_code != 0:
            REMOTE_READY.clear()
            LOG.error("Connection to remote broker rejected: %s", reason_code)
            return
        REMOTE_READY.set()
        client.publish(STATUS_AVAILABILITY_TOPIC, "online", qos=1, retain=True)
        if DISCOVERY:
            for topic, payload in discovery_messages():
                client.publish(topic, json.dumps(payload), qos=1, retain=True)
        result, _mid = client.subscribe(DOWNLINK_FILTER, qos=1)
        if result != mqtt.MQTT_ERR_SUCCESS:
            LOG.error(
                "Could not subscribe to HA downlink filter %s (rc=%s)",
                DOWNLINK_FILTER,
                result,
            )
            return
        LOG.info("Subscribed to HA downlink filter %s", DOWNLINK_FILTER)

    return callback


def on_remote_subscribe(
    _client: Any, _userdata: Any, _mid: Any, reason_codes: Any, _properties: Any
) -> None:
    """Log whether the remote broker accepted the downlink subscription."""
    if any(reason_code.is_failure for reason_code in reason_codes):
        LOG.error("HA rejected the downlink subscription: %s", reason_codes)
    else:
        LOG.info("HA accepted the downlink subscription: %s", reason_codes)


def on_remote_disconnect(
    _client: Any, _userdata: Any, _flags: Any, _reason_code: Any, _properties: Any
) -> None:
    """Mark the remote broker connection as down."""
    REMOTE_READY.clear()


def on_local_disconnect(
    _client: Any, _userdata: Any, _flags: Any, _reason_code: Any, _properties: Any
) -> None:
    """Mark the embedded broker connection as down."""
    LOCAL_READY.clear()


def on_local_connect(local: mqtt.Client) -> Any:
    """Build the ``on_connect`` callback of the embedded broker client.

    Args:
        local: The client that subscribes to the AIO uplink topics.
    """

    def callback(
        _client: Any,
        _userdata: Any,
        _flags: Any,
        reason_code: Any,
        _properties: Any,
    ) -> None:
        if reason_code != 0:
            LOG.error("Connection to embedded broker rejected: %s", reason_code)
            return
        LOG.info("Observing AIO uplink topics %s", TOPIC_FILTER)
        result, _mid = local.subscribe(TOPIC_FILTER, qos=1)
        if result != mqtt.MQTT_ERR_SUCCESS:
            LOG.error("Could not subscribe to local uplink filter %s", TOPIC_FILTER)
            return
        LOCAL_READY.set()

    return callback


def on_local_message(_client: Any, _userdata: Any, message: mqtt.MQTTMessage) -> None:
    """Handle an AIO message from the embedded broker without raising."""
    try:
        handle_local_message(message)
    except Exception:
        LOG.exception("Failed to handle AIO message on %s", message.topic)


def handle_local_message(message: mqtt.MQTTMessage) -> None:
    """Log an AIO message and queue it for the uplink worker.

    Messages outside ``TOPIC_PREFIX`` are not queued. When the queue is full the
    message is dropped and counted.

    Args:
        message: Message received from the embedded broker.
    """
    now = time.monotonic()
    summary = STATS.mark_uplink(message.topic, now)
    if summary is not None:
        count, seconds, last_topic = summary
        LOG.info(
            "AIO uplink: %s messages in %.0f s, last topic=%s",
            count,
            seconds,
            last_topic,
        )
    if LOG_MQTT_PAYLOADS:
        shown: str
        try:
            parsed = json.loads(message.payload)
        except (json.JSONDecodeError, UnicodeDecodeError):
            shown = f"<non-JSON payload, {len(message.payload)} bytes>"
        else:
            shown = json.dumps(
                redact_payload(parsed), ensure_ascii=False, separators=(",", ":")
            )
            if len(shown) > 2048:
                shown = shown[:2048] + "...<truncated>"
        LOG.info(
            "Incoming MQTT topic=%s qos=%s retain=%s payload=%s",
            message.topic,
            message.qos,
            message.retain,
            shown,
        )
    else:
        LOG.debug(
            "AIO MQTT topic=%s qos=%s retain=%s payload_bytes=%s",
            message.topic,
            message.qos,
            message.retain,
            len(message.payload),
        )
    if not message.topic.startswith(TOPIC_PREFIX):
        LOG.info("Not forwarding topic outside allowed prefix: %s", message.topic)
        return
    try:
        PENDING.put_nowait(
            (now, message.topic, bytes(message.payload), message.qos, message.retain)
        )
    except queue.Full:
        STATS.inc("dropped_uplink")
        LOG.error("Relay queue is full; dropping message on %s", message.topic)


def on_remote_message(_client: Any, _userdata: Any, message: mqtt.MQTTMessage) -> None:
    """Queue a live command from the remote broker for delivery to the AIO.

    Retained messages and topics outside the downlink prefix are skipped.
    """
    try:
        if not message.topic.startswith(DOWNLINK_PREFIX):
            LOG.warning(
                "Ignoring remote topic outside downlink prefix: %s", message.topic
            )
            return
        if message.retain:
            # Zendure-HA clears the topic with an empty retained payload on every
            # connect, so only a non-empty retained payload is unexpected.
            level = logging.WARNING if message.payload else logging.INFO
            LOG.log(
                level,
                "Skipping retained HA downlink message on %s (payload_bytes=%s)",
                message.topic,
                len(message.payload),
            )
            return
        try:
            DOWNLINK_PENDING.put_nowait(
                (time.monotonic(), message.topic, bytes(message.payload), message.qos)
            )
        except queue.Full:
            STATS.inc("dropped_downlink")
            LOG.error("Downlink queue is full; dropping message on %s", message.topic)
    except Exception:
        LOG.exception("Failed to handle HA message on %s", message.topic)


def redact_payload(value: Any) -> Any:
    """Replace values of secret-looking JSON keys with ``<redacted>``.

    Args:
        value: Parsed JSON value; dictionaries and lists are processed
            recursively.

    Returns:
        A copy of ``value`` with sensitive values masked.
    """
    if isinstance(value, dict):
        redacted = {}
        for key, item in value.items():
            normalized_key = key.casefold().replace("_", "").replace("-", "")
            is_sensitive = any(
                marker in normalized_key for marker in REDACTED_KEY_MARKERS
            )
            redacted[key] = "<redacted>" if is_sensitive else redact_payload(item)
        return redacted
    if isinstance(value, list):
        return [redact_payload(item) for item in value]
    return value


async def read_remaining_length(reader: asyncio.StreamReader) -> int:
    """Decode the variable-length "remaining length" field of an MQTT packet.

    Raises:
        ValueError: If the field is longer than four bytes.
        asyncio.IncompleteReadError: If the stream ends inside the field.
    """
    value = 0
    multiplier = 1
    for _ in range(4):
        byte = (await reader.readexactly(1))[0]
        value += (byte & 0x7F) * multiplier
        if byte & 0x80 == 0:
            return value
        multiplier *= 128
    raise ValueError("Invalid MQTT remaining length")


def encode_remaining_length(value: int) -> bytes:
    """Encode an MQTT "remaining length" value."""
    encoded = bytearray()
    while True:
        digit = value % 128
        value //= 128
        if value:
            digit |= 0x80
        encoded.append(digit)
        if not value:
            return bytes(encoded)


def translate_connect(body: bytes) -> bytes:
    """Rewrite an MQTT 3.1 CONNECT body to MQTT 3.1.1.

    The AIO announces protocol name ``MQIsdp`` level 3, which the embedded
    broker does not accept. The remainder of the packet has the same layout in
    both versions.

    Args:
        body: CONNECT packet bytes after the fixed header.

    Returns:
        The body with protocol name ``MQTT`` and level 4. A body that already
        uses MQTT 3.1.1 is returned unchanged.

    Raises:
        ValueError: If the protocol name or level is not supported.
    """
    if len(body) >= 9 and body[:9] == b"\x00\x06MQIsdp\x03":
        return b"\x00\x04MQTT\x04" + body[9:]
    if len(body) >= 7 and body[:7] == b"\x00\x04MQTT\x04":
        return body
    raise ValueError("Unsupported MQTT CONNECT protocol name or level")


def connect_client_id(body: bytes) -> str:
    """Extract the client ID from a CONNECT body.

    Returns:
        The client ID, or ``"<unknown>"`` if the packet is truncated.
    """
    protocol_length = int.from_bytes(body[:2], "big")
    client_id_offset = 2 + protocol_length + 4
    if client_id_offset + 2 > len(body):
        return "<unknown>"
    client_id_length = int.from_bytes(
        body[client_id_offset : client_id_offset + 2], "big"
    )
    client_id_start = client_id_offset + 2
    client_id_end = client_id_start + client_id_length
    if client_id_end > len(body):
        return "<unknown>"
    return body[client_id_start:client_id_end].decode("utf-8", "replace")


def parse_subscribe_filters(body: bytes) -> list[tuple[str, int]]:
    """Extract ``(topic filter, requested QoS)`` pairs from a SUBSCRIBE body.

    A truncated trailing entry is ignored.
    """
    filters = []
    offset = 2
    while offset + 2 <= len(body):
        topic_length = int.from_bytes(body[offset : offset + 2], "big")
        offset += 2
        qos_offset = offset + topic_length
        if qos_offset >= len(body):
            break
        topic = body[offset:qos_offset].decode("utf-8", "replace")
        filters.append((topic, body[qos_offset]))
        offset = qos_offset + 1
    return filters


async def copy_broker_stream(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    write_lock: asyncio.Lock,
) -> None:
    """Copy packets from the embedded broker to the AIO.

    Each packet is written under ``write_lock`` so that the acknowledgements
    the relay sends for blocked PUBLISH packets never land in the middle of it.
    """
    while fixed_header := await reader.read(1):
        remaining_length = await read_remaining_length(reader)
        async with write_lock:
            writer.write(fixed_header + encode_remaining_length(remaining_length))
            remaining = remaining_length
            while remaining:
                chunk = await reader.read(min(65536, remaining))
                if not chunk:
                    raise asyncio.IncompleteReadError(b"", remaining)
                writer.write(chunk)
                remaining -= len(chunk)
            await writer.drain()


async def copy_client_stream(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    peer: Peer,
    client_writer: asyncio.StreamWriter | None = None,
    write_lock: asyncio.Lock | None = None,
) -> None:
    """Copy packets from the AIO to the embedded broker, filtering PUBLISH.

    SUBSCRIBE packets are logged. With the publish filter on, PUBLISH packets
    outside ``TOPIC_PREFIX`` are dropped and acknowledged to the AIO. Other
    packets are passed through unchanged.

    Args:
        reader: Stream from the AIO.
        writer: Stream to the embedded broker.
        peer: Peer address of the AIO, used for logging.
        client_writer: Stream to the AIO, used for acknowledgements.
        write_lock: Lock shared with ``copy_broker_stream``.
    """
    source = f"{peer[0]}:{peer[1]}" if peer is not None else "unknown"
    swallowed_qos2: set[int] = set()

    async def reply(data: bytes) -> None:
        if client_writer is None or write_lock is None:
            return
        async with write_lock:
            client_writer.write(data)
            await client_writer.drain()

    while fixed_header := await reader.read(1):
        remaining_length = await read_remaining_length(reader)
        packet_header = fixed_header + encode_remaining_length(remaining_length)
        packet_type = fixed_header[0] >> 4

        if packet_type == 8 and remaining_length <= 65536:
            body = await reader.readexactly(remaining_length)
            LOG.info(
                "MQTT SUBSCRIBE from %s filters=%s",
                source,
                parse_subscribe_filters(body),
            )
            writer.write(packet_header + body)
            await writer.drain()
            continue

        if INGRESS_PUBLISH_FILTER and packet_type == 3:
            if remaining_length > MAX_PUBLISH_PACKET:
                raise ValueError(
                    f"PUBLISH packet of {remaining_length} bytes exceeds the "
                    f"{MAX_PUBLISH_PACKET} byte limit"
                )
            body = await reader.readexactly(remaining_length)
            topic, qos, packet_id = parse_publish(fixed_header[0], body)
            if publish_topic_allowed(topic):
                writer.write(packet_header + body)
                await writer.drain()
                continue
            STATS.inc("blocked_publishes")
            if BLOCKED_TOPICS.should_log(topic):
                LOG.warning(
                    "BLOCKED AIO publish outside prefix %s: topic=%s qos=%s "
                    "retain=%s payload_bytes=%s peer=%s (logged once per topic)",
                    TOPIC_PREFIX,
                    topic,
                    qos,
                    bool(fixed_header[0] & 1),
                    max(0, len(body) - 2 - len(topic.encode()) - (2 if qos else 0)),
                    source,
                )
            elif BLOCKED_TOPICS.cap_reached_once():
                LOG.warning(
                    "Blocked-topic log cap (%s) reached; further distinct "
                    "topics are blocked silently",
                    MAX_BLOCKED_TOPICS_LOGGED,
                )
            # Acknowledge the dropped packet so the AIO does not retransmit it.
            if qos == 1:
                assert packet_id is not None
                await reply(b"\x40\x02" + packet_id.to_bytes(2, "big"))
            elif qos == 2:
                assert packet_id is not None
                swallowed_qos2.add(packet_id)
                await reply(b"\x50\x02" + packet_id.to_bytes(2, "big"))
            continue

        if packet_type == 6 and remaining_length == 2 and swallowed_qos2:
            body = await reader.readexactly(2)
            packet_id = int.from_bytes(body, "big")
            if packet_id in swallowed_qos2:
                # The matching PUBLISH never reached the broker, so the relay
                # completes the QoS 2 handshake itself.
                swallowed_qos2.discard(packet_id)
                await reply(b"\x70\x02" + body)
                continue
            writer.write(packet_header + body)
            await writer.drain()
            continue

        writer.write(packet_header)
        await writer.drain()
        remaining = remaining_length
        while remaining:
            chunk = await reader.read(min(65536, remaining))
            if not chunk:
                raise asyncio.IncompleteReadError(b"", remaining)
            writer.write(chunk)
            await writer.drain()
            remaining -= len(chunk)


def log_direction_end(name: str, task: asyncio.Task[None], peer: Peer) -> None:
    """Log how one direction of an ingress connection ended.

    Normal closes are logged at DEBUG, unexpected errors at WARNING.
    """
    if task.cancelled():
        return
    err = task.exception()
    source = f"{peer[0]}:{peer[1]}" if peer is not None else "unknown"
    if err is None:
        LOG.debug("Ingress %s stream from %s closed", name, source)
    elif isinstance(err, asyncio.IncompleteReadError | ConnectionError):
        LOG.debug("Ingress %s stream from %s ended: %r", name, source, err)
    else:
        LOG.warning("Ingress %s stream from %s ended: %r", name, source, err)


async def relay_streams(
    client_reader: asyncio.StreamReader,
    client_writer: asyncio.StreamWriter,
    broker_reader: asyncio.StreamReader,
    broker_writer: asyncio.StreamWriter,
    peer: Peer,
) -> None:
    """Run both copy directions until either one ends, then cancel the other."""
    write_lock = asyncio.Lock()
    names = {
        asyncio.create_task(
            copy_client_stream(
                client_reader, broker_writer, peer, client_writer, write_lock
            )
        ): "AIO->broker",
        asyncio.create_task(
            copy_broker_stream(broker_reader, client_writer, write_lock)
        ): "broker->AIO",
    }
    done, pending = await asyncio.wait(names, return_when=asyncio.FIRST_COMPLETED)
    for task in pending:
        task.cancel()
    await asyncio.gather(*done, *pending, return_exceptions=True)
    for task in done:
        log_direction_end(names[task], task, peer)


def enable_keepalive(writer: asyncio.StreamWriter) -> None:
    """Enable TCP keepalive on the AIO connection.

    Dead peers are detected after about two minutes (60 s idle, then four
    probes 15 s apart) instead of the operating system default of hours.
    """
    sock = writer.get_extra_info("socket")
    if sock is None:
        return
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        for option, value in (
            ("TCP_KEEPIDLE", 60),
            ("TCP_KEEPINTVL", 15),
            ("TCP_KEEPCNT", 4),
        ):
            if hasattr(socket, option):
                sock.setsockopt(socket.IPPROTO_TCP, getattr(socket, option), value)
    except OSError as err:
        LOG.debug("Could not enable TCP keepalive: %s", err)


async def read_connect_packet(client_reader: asyncio.StreamReader) -> bytes:
    """Read the first packet of a connection, which must be a CONNECT.

    Returns:
        The packet bytes after the fixed header.

    Raises:
        ValueError: If the packet is not a CONNECT or is larger than 1 MiB.
        asyncio.IncompleteReadError: If the stream ends early.
    """
    fixed_header = await client_reader.readexactly(1)
    if fixed_header != b"\x10":
        raise ValueError("Expected an MQTT CONNECT packet")
    remaining_length = await read_remaining_length(client_reader)
    if remaining_length > 1024 * 1024:
        raise ValueError("MQTT CONNECT packet is too large")
    return await client_reader.readexactly(remaining_length)


ALLOWED_NETWORKS: list[Network] = []


async def handle_ingress(
    client_reader: asyncio.StreamReader,
    client_writer: asyncio.StreamWriter,
) -> None:
    """Serve one AIO connection.

    Checks the allow-list, translates the CONNECT packet, opens a connection to
    the embedded broker and relays packets in both directions until one side
    closes.
    """
    broker_writer = None
    counted = False
    peer = client_writer.get_extra_info("peername")
    try:
        peer_ip = peer[0] if peer else ""
        if not ip_allowed(peer_ip, ALLOWED_NETWORKS):
            # Loopback connections come from the container health check.
            level = logging.DEBUG if is_loopback(peer_ip) else logging.WARNING
            LOG.log(
                level,
                "Rejected MQTT ingress connection from %s (not in AIO_ALLOWED_IPS)",
                peer,
            )
            return
        enable_keepalive(client_writer)
        body = await asyncio.wait_for(
            read_connect_packet(client_reader), timeout=CONNECT_TIMEOUT_S
        )
        translated_body = translate_connect(body)
        client_id = connect_client_id(body)
        if peer is not None:
            LOG.info(
                "MQTT ingress connection from %s:%s client_id=%s",
                peer[0],
                peer[1],
                client_id,
            )
        broker_reader, broker_writer = await asyncio.open_connection(
            "127.0.0.1", EMBEDDED_BROKER_PORT
        )
        broker_writer.write(
            b"\x10" + encode_remaining_length(len(translated_body)) + translated_body
        )
        await broker_writer.drain()
        STATS.add_clients(1)
        counted = True
        await relay_streams(
            client_reader,
            client_writer,
            broker_reader,
            broker_writer,
            peer,
        )
    except (asyncio.IncompleteReadError, OSError, ValueError) as err:
        if (
            isinstance(err, asyncio.IncompleteReadError)
            and not err.partial
            and is_loopback(peer[0] if peer else "")
        ):
            LOG.debug("Loopback probe closed without data (healthcheck)")
        else:
            LOG.warning("MQTT ingress connection closed: %r", err)
    finally:
        if counted:
            STATS.add_clients(-1)
        client_writer.close()
        with contextlib.suppress(OSError):
            await client_writer.wait_closed()
        if broker_writer is not None:
            broker_writer.close()
            with contextlib.suppress(OSError):
                await broker_writer.wait_closed()


def forward_uplink_item(
    remote: mqtt.Client, item: UplinkItem, now: float | None = None
) -> None:
    """Publish one queued AIO message to the remote broker, or drop it.

    A message is dropped when it is older than ``UPLINK_MAX_AGE_S``, when the
    remote connection is down, or when the publish fails. QoS 2 is lowered to
    QoS 1.

    Args:
        remote: Client connected to the remote broker.
        item: ``(queued at, topic, payload, qos, retain)``.
        now: Current monotonic time; defaults to the clock.
    """
    stamp, topic, payload, qos, retain = item
    now = time.monotonic() if now is None else now
    outcome = classify_uplink(stamp, now, UPLINK_MAX_AGE_S, REMOTE_READY.is_set())
    if outcome != "send":
        STATS.inc("dropped_uplink")
        reason = (
            "older than UPLINK_MAX_AGE_S"
            if outcome == "stale"
            else "remote broker not connected"
        )
        LOG.debug("Dropped uplink on %s: %s (age %.1f s)", topic, reason, now - stamp)
        count = DROP_LOG.note(f"uplink_{outcome}", time.monotonic())
        if count is not None:
            LOG.warning(
                "Dropped %s uplink message(s) since last report (%s); latest on %s",
                count,
                reason,
                topic,
            )
        return
    info = remote.publish(topic, payload, qos=min(qos, 1), retain=retain)
    if info.rc != mqtt.MQTT_ERR_SUCCESS:
        STATS.inc("dropped_uplink")
        LOG.warning("Publish to remote failed for %s (rc=%s); dropped", topic, info.rc)
        return
    STATS.inc("forwarded_uplink")
    LOG.debug("Forwarded uplink %s", topic)


def forward_messages(remote: mqtt.Client) -> None:
    """Uplink worker loop: forward queued AIO messages until ``STOP`` is set."""
    while not STOP.is_set():
        try:
            item = PENDING.get(timeout=1)
        except queue.Empty:
            continue
        try:
            forward_uplink_item(remote, item)
        except Exception:
            STATS.inc("dropped_uplink")
            LOG.exception("Uplink worker failed on %s; message dropped", item[1])
        finally:
            PENDING.task_done()


def forward_downlink_item(local: mqtt.Client, item: DownlinkItem) -> None:
    """Publish one queued command to the embedded broker, or drop it.

    Waits while the embedded broker client is disconnected. The command is
    dropped once it is older than ``DOWNLINK_MAX_AGE_S`` so that a stale
    command is never executed late.

    Args:
        local: Client connected to the embedded broker.
        item: ``(queued at, topic, payload, qos)``.
    """
    stamp, topic, payload, qos = item
    while not STOP.is_set():
        now = time.monotonic()
        outcome = classify_downlink(
            stamp, now, DOWNLINK_MAX_AGE_S, LOCAL_READY.is_set()
        )
        if outcome == "stale":
            STATS.inc("dropped_downlink")
            LOG.debug(
                "Dropped HA command on %s: older than DOWNLINK_MAX_AGE_S (age %.1f s)",
                topic,
                now - stamp,
            )
            count = DROP_LOG.note("downlink_stale", time.monotonic())
            if count is not None:
                LOG.warning(
                    "Dropped %s HA command(s) older than DOWNLINK_MAX_AGE_S since "
                    "last report; latest on %s (age %.1f s)",
                    count,
                    topic,
                    now - stamp,
                )
            return
        if outcome == "wait":
            LOCAL_READY.wait(
                timeout=min(1.0, max(0.05, stamp + DOWNLINK_MAX_AGE_S - now))
            )
            continue
        info = local.publish(topic, payload, qos=qos, retain=False)
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            STATS.inc("dropped_downlink")
            LOG.warning("Local publish failed for %s (rc=%s); dropped", topic, info.rc)
            return
        STATS.inc("forwarded_downlink")
        LOG.info("Forwarded HA message to local broker: topic=%s qos=%s", topic, qos)
        return


def forward_downlink_messages(local: mqtt.Client) -> None:
    """Downlink worker loop: forward queued commands until ``STOP`` is set."""
    while not STOP.is_set():
        try:
            item = DOWNLINK_PENDING.get(timeout=1)
        except queue.Empty:
            continue
        try:
            forward_downlink_item(local, item)
        except Exception:
            STATS.inc("dropped_downlink")
            LOG.exception("Downlink worker failed on %s; message dropped", item[1])
        finally:
            DOWNLINK_PENDING.task_done()


def heartbeat(remote: mqtt.Client) -> None:
    """Publish the retained state message every ``HEARTBEAT_INTERVAL_S`` seconds."""
    while not STOP.is_set():
        try:
            if REMOTE_READY.is_set():
                payload = json.dumps(
                    STATS.snapshot(time.monotonic()), separators=(",", ":")
                )
                remote.publish(STATUS_STATE_TOPIC, payload, qos=0, retain=True)
        except Exception:
            LOG.exception("Heartbeat failed")
        STOP.wait(HEARTBEAT_INTERVAL_S)


def dead_components(
    threads: list[threading.Thread],
    ingress_server: asyncio.Server | None,
    broker: Broker,
) -> list[str]:
    """List the components that stopped unexpectedly.

    Args:
        threads: Worker threads.
        ingress_server: The ingress server, if started.
        broker: The embedded broker.

    Returns:
        Names of the stopped components; empty when all are running.
    """
    dead = [t.name for t in threads if not t.is_alive()]
    if ingress_server is not None and not ingress_server.is_serving():
        dead.append("ingress server")
    if getattr(getattr(broker, "transitions", None), "state", "started") != "started":
        dead.append("embedded broker")
    broadcast = getattr(broker, "_broadcast_task", None)
    if broadcast is not None and broadcast.done():
        dead.append("embedded broker broadcast task")
    return dead


async def run() -> int:
    """Run the relay until a signal arrives or a component fails.

    Returns:
        0 after a requested shutdown, 1 after a component stopped unexpectedly.
        The non-zero code lets a restart policy bring the relay back.

    Raises:
        SystemExit: If the configuration is invalid.
    """
    global ALLOWED_NETWORKS
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(message)s",
    )
    logging.getLogger("amqtt").setLevel(logging.WARNING)
    logging.getLogger("transitions").setLevel(logging.WARNING)

    remote_host = required_env("REMOTE_MQTT_HOST")
    remote_port = int(os.getenv("REMOTE_MQTT_PORT", "8883"))
    remote_user = required_env("REMOTE_MQTT_USERNAME")
    remote_password = required_env("REMOTE_MQTT_PASSWORD")

    try:
        ALLOWED_NETWORKS = parse_allowed_ips(AIO_ALLOWED_IPS_RAW)
    except ValueError as err:
        raise SystemExit(f"AIO_ALLOWED_IPS is invalid: {err}") from err
    if ALLOWED_NETWORKS:
        LOG.info("MQTT ingress accepts only: %s", ", ".join(map(str, ALLOWED_NETWORKS)))
    else:
        LOG.warning(
            "AIO_ALLOWED_IPS is not set: the anonymous MQTT ingress accepts "
            "connections from any address"
        )

    remote = make_client(REMOTE_CLIENT_ID)
    remote.username_pw_set(remote_user, remote_password)
    remote.will_set(STATUS_AVAILABILITY_TOPIC, "offline", qos=1, retain=True)
    if os.getenv("REMOTE_MQTT_TLS", "1") != "0":
        remote.tls_set(ca_certs=os.getenv("REMOTE_MQTT_CA_CERT"))
    else:
        LOG.warning("TLS is disabled for the authenticated broker connection")
    remote.on_connect = on_remote_connect()
    remote.on_disconnect = on_remote_disconnect
    remote.on_subscribe = on_remote_subscribe
    remote.on_message = on_remote_message

    local = make_client("zendure-local-relay")
    local.on_connect = on_local_connect(local)
    local.on_disconnect = on_local_disconnect
    local.on_message = on_local_message

    broker = Broker(
        {
            "listeners": {
                "default": {
                    "type": "tcp",
                    "bind": f"127.0.0.1:{EMBEDDED_BROKER_PORT}",
                    "max_connections": 8,
                }
            },
            "plugins": {
                "amqtt.plugins.authentication.AnonymousAuthPlugin": {
                    "allow_anonymous": True
                },
            },
        }
    )
    await broker.start()
    ingress_server = None
    exit_code = 0
    try:
        ingress_server = await asyncio.start_server(
            handle_ingress, INGRESS_BIND, INGRESS_PORT
        )
        LOG.info("MQTT ingress is listening on %s:%s", INGRESS_BIND, INGRESS_PORT)
        LOG.info(
            "Embedded MQTT 3.1.1 broker is private on 127.0.0.1:%s",
            EMBEDDED_BROKER_PORT,
        )
        threads = [
            threading.Thread(
                target=forward_messages,
                args=(remote,),
                daemon=True,
                name="uplink worker",
            ),
            threading.Thread(
                target=forward_downlink_messages,
                args=(local,),
                daemon=True,
                name="downlink worker",
            ),
            threading.Thread(
                target=heartbeat, args=(remote,), daemon=True, name="heartbeat"
            ),
        ]
        for thread in threads:
            thread.start()
        remote.connect_async(remote_host, remote_port, keepalive=60)
        remote.loop_start()
        local.connect_async("127.0.0.1", EMBEDDED_BROKER_PORT, keepalive=60)
        local.loop_start()

        LOG.info(
            "Relaying %s to HA and live messages on %s back to the AIO",
            TOPIC_FILTER,
            DOWNLINK_FILTER,
        )

        loop = asyncio.get_running_loop()
        stopped = asyncio.Event()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, stopped.set)
        while not stopped.is_set():
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stopped.wait(), timeout=1)
            dead = dead_components(threads, ingress_server, broker)
            if dead and not stopped.is_set():
                LOG.critical(
                    "Component stopped unexpectedly: %s; exiting", ", ".join(dead)
                )
                exit_code = 1
                break
    finally:
        STOP.set()
        with contextlib.suppress(Exception):
            local.disconnect()
        with contextlib.suppress(Exception):
            if REMOTE_READY.is_set():
                # A clean disconnect does not fire the will message.
                remote.publish(
                    STATUS_AVAILABILITY_TOPIC, "offline", qos=1, retain=True
                ).wait_for_publish(timeout=2)
            remote.disconnect()
        local.loop_stop()
        remote.loop_stop()
        if ingress_server is not None:
            ingress_server.close()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(ingress_server.wait_closed(), timeout=5)
        with contextlib.suppress(Exception):
            await asyncio.wait_for(broker.shutdown(), timeout=10)
    return exit_code


if __name__ == "__main__":
    sys.exit(asyncio.run(run()))
