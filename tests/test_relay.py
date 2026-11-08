"""Unit tests for the pure logic of the relay."""

import asyncio
import os
import subprocess
import sys
import threading

import pytest

import zendure_mqtt_relay as r


def run(coro):
    return asyncio.run(coro)


async def _read_len(data: bytes) -> int:
    reader = asyncio.StreamReader()
    reader.feed_data(data)
    reader.feed_eof()
    return await r.read_remaining_length(reader)


@pytest.mark.parametrize(
    "value", [0, 1, 127, 128, 129, 16383, 16384, 2097151, 2097152, 268435455]
)
def test_remaining_length_round_trip(value):
    encoded = r.encode_remaining_length(value)
    assert run(_read_len(encoded)) == value


def test_encode_known_vectors():
    assert r.encode_remaining_length(127) == b"\x7f"
    assert r.encode_remaining_length(128) == b"\x80\x01"
    assert r.encode_remaining_length(16383) == b"\xff\x7f"
    assert r.encode_remaining_length(16384) == b"\x80\x80\x01"
    assert r.encode_remaining_length(2097151) == b"\xff\xff\x7f"


def test_read_remaining_length_too_long():
    with pytest.raises(ValueError):
        run(_read_len(b"\xff\xff\xff\xff\x01"))


def test_read_remaining_length_truncated():
    with pytest.raises(asyncio.IncompleteReadError):
        run(_read_len(b"\x80"))


def test_translate_connect_v31_to_v311():
    body = b"\x00\x06MQIsdp\x03\x02\x00\x3c\x00\x04abcd"
    assert r.translate_connect(body) == b"\x00\x04MQTT\x04\x02\x00\x3c\x00\x04abcd"


def test_translate_connect_already_v311():
    body = b"\x00\x04MQTT\x04\x02\x00\x3c\x00\x04abcd"
    assert r.translate_connect(body) == body


@pytest.mark.parametrize(
    "body",
    [b"\x00\x04MQTT\x05\x02", b"\x00\x06MQIsdp\x04", b"", b"\x00\x04MQTT"],
)
def test_translate_connect_unsupported(body):
    with pytest.raises(ValueError):
        r.translate_connect(body)


def test_connect_client_id():
    body = b"\x00\x06MQIsdp\x03\x02\x00\x3c\x00\x04abcd"
    assert r.connect_client_id(body) == "abcd"
    assert r.connect_client_id(r.translate_connect(body)) == "abcd"


def test_connect_client_id_truncated():
    assert (
        r.connect_client_id(b"\x00\x06MQIsdp\x03\x02\x00\x3c\x00\x09ab") == "<unknown>"
    )
    assert r.connect_client_id(b"\x00\x06MQIsdp\x03") == "<unknown>"


def test_parse_subscribe_filters_multiple():
    body = (
        b"\x00\x01" + b"\x00\x03a/b\x01" + b"\x00\x04c/#\x00"[:0] + b"\x00\x03c/#\x02"
    )
    assert r.parse_subscribe_filters(body) == [("a/b", 1), ("c/#", 2)]


def test_parse_subscribe_filters_truncated():
    # second filter is cut before its QoS byte
    body = b"\x00\x01" + b"\x00\x03a/b\x01" + b"\x00\x03c/#"
    assert r.parse_subscribe_filters(body) == [("a/b", 1)]
    assert r.parse_subscribe_filters(b"\x00\x01\x00\x09ab") == []


def _publish(topic: str, qos=0, pid=1, payload=b"x"):
    tb = topic.encode()
    body = len(tb).to_bytes(2, "big") + tb
    if qos:
        body += pid.to_bytes(2, "big")
    return (0x30 | (qos << 1)), body + payload


def test_parse_publish_qos0():
    first, body = _publish("/yWF7hV/a/b")
    assert r.parse_publish(first, body) == ("/yWF7hV/a/b", 0, None)


def test_parse_publish_qos1_and_2():
    first, body = _publish("/t", qos=1, pid=513)
    assert r.parse_publish(first, body) == ("/t", 1, 513)
    first, body = _publish("/t", qos=2, pid=7)
    assert r.parse_publish(first, body) == ("/t", 2, 7)


@pytest.mark.parametrize(
    "first,body",
    [
        (0x30, b""),
        (0x30, b"\x00"),
        (0x30, b"\x00\x09ab"),
        (0x32, b"\x00\x01a"),
        (0x36, b"\x00\x01a\x00\x01"),
    ],
)
def test_parse_publish_malformed(first, body):
    with pytest.raises(ValueError):
        r.parse_publish(first, body)


def test_publish_topic_allowed():
    assert r.publish_topic_allowed(r.TOPIC_PREFIX + "x/properties/report")
    assert not r.publish_topic_allowed("/other/x")
    assert not r.publish_topic_allowed("yWF7hV/x")


def test_blocked_topic_log_once_and_cap():
    log = r.BlockedTopicLog(limit=3)
    assert log.should_log("a")
    assert not log.should_log("a")
    assert log.should_log("b")
    assert not log.cap_reached_once()
    assert log.should_log("c")
    assert not log.should_log("d")
    assert log.cap_reached_once()
    assert not log.cap_reached_once()
    assert len(log.seen) == 3


def test_ip_allowlist():
    nets = r.parse_allowed_ips("192.0.2.50, 198.51.100.0/24 ,fd00::/8")
    assert len(nets) == 3
    assert r.ip_allowed("192.0.2.50", nets)
    assert not r.ip_allowed("192.0.2.51", nets)
    assert r.ip_allowed("198.51.100.77", nets)
    assert not r.ip_allowed("198.51.101.1", nets)
    assert r.ip_allowed("fd12::1", nets)
    assert r.ip_allowed("::ffff:192.0.2.50", nets)
    assert not r.ip_allowed("garbage", nets)
    assert not r.ip_allowed("127.0.0.1", nets)


def test_ip_allowlist_empty_is_open():
    assert r.parse_allowed_ips("") == []
    assert r.ip_allowed("203.0.113.9", [])


def test_ip_allowlist_invalid():
    with pytest.raises(ValueError):
        r.parse_allowed_ips("192.0.2.1, nope")


def test_is_loopback():
    assert r.is_loopback("127.0.0.1")
    assert not r.is_loopback("192.0.2.1")
    assert not r.is_loopback("")


def test_classify_uplink():
    assert r.classify_uplink(100.0, 102.0, 5, True) == "send"
    assert r.classify_uplink(100.0, 105.0, 5, True) == "send"  # exactly at the limit
    assert r.classify_uplink(100.0, 105.1, 5, True) == "stale"
    assert r.classify_uplink(100.0, 101.0, 5, False) == "not_ready"
    assert r.classify_uplink(100.0, 120.0, 5, False) == "stale"


def test_classify_downlink():
    assert r.classify_downlink(100.0, 101.0, 10, True) == "send"
    assert r.classify_downlink(100.0, 101.0, 10, False) == "wait"
    assert r.classify_downlink(100.0, 110.1, 10, False) == "stale"
    assert r.classify_downlink(100.0, 110.1, 10, True) == "stale"


def test_downlink_item_drops_when_local_never_ready(monkeypatch):
    monkeypatch.setattr(r, "DOWNLINK_MAX_AGE_S", 0.3)
    r.LOCAL_READY.clear()
    r.STOP.clear()
    before = r.STATS.get("dropped_downlink")

    class Local:
        def publish(self, *a, **k):
            raise AssertionError("must not publish")

    import time

    r.forward_downlink_item(Local(), (time.monotonic(), "iot/x", b"1", 1))
    assert r.STATS.get("dropped_downlink") == before + 1


def test_uplink_item_stale_and_not_ready(monkeypatch):
    class Remote:
        def publish(self, *a, **k):
            raise AssertionError("must not publish")

    before = r.STATS.get("dropped_uplink")
    r.REMOTE_READY.set()
    r.forward_uplink_item(Remote(), (0.0, "/t", b"", 0, False), now=100.0)
    r.REMOTE_READY.clear()
    r.forward_uplink_item(Remote(), (99.0, "/t", b"", 0, False), now=100.0)
    assert r.STATS.get("dropped_uplink") == before + 2


def test_uplink_item_publishes_with_capped_qos_and_retain():
    calls = []

    class Info:
        rc = 0

    class Remote:
        def publish(self, topic, payload, qos, retain):
            calls.append((topic, payload, qos, retain))
            return Info()

    r.REMOTE_READY.set()
    r.forward_uplink_item(Remote(), (100.0, "/t", b"p", 2, True), now=101.0)
    r.REMOTE_READY.clear()
    assert calls == [("/t", b"p", 1, True)]


def test_worker_loop_survives_exception(monkeypatch):
    r.STOP.clear()
    seen = []

    def fake(remote, item, now=None):
        seen.append(item[1])
        if item[1] == "bad":
            raise RuntimeError("boom")

    monkeypatch.setattr(r, "forward_uplink_item", fake)
    while not r.PENDING.empty():
        r.PENDING.get_nowait()
    thread = threading.Thread(target=r.forward_messages, args=(None,), daemon=True)
    thread.start()
    for t in ("bad", "good"):
        r.PENDING.put((0.0, t, b"", 0, False))
    r.PENDING.join()
    assert seen == ["bad", "good"]
    assert thread.is_alive()
    r.STOP.set()
    thread.join(3)
    r.STOP.clear()


def test_discovery_messages_shape():
    msgs = r.discovery_messages()
    ids = [p["unique_id"] for _t, p in msgs]
    assert len(ids) == len(set(ids)) == 4
    for _t, payload in msgs:
        assert payload["device"]["identifiers"] == ["zendure_aio2400_relay"]
    age = next(p for _t, p in msgs if p["unique_id"].endswith("uplink_age_s"))
    assert age["expire_after"] == 60 and age["unit_of_measurement"] == "s"


def test_drop_log_limiter():
    lim = r.DropLogLimiter(interval=60)
    assert lim.note("a", 0.0) == 1  # first drop logs immediately
    assert lim.note("a", 1.0) is None
    assert lim.note("a", 59.9) is None
    assert lim.note("b", 5.0) == 1  # categories are independent
    assert lim.note("a", 60.0) == 3  # count since the last line, includes this one
    assert lim.note("a", 61.0) is None
    assert lim.note("a", 121.0) == 2


def test_remote_client_id_validation():
    assert r.validate_client_id("zendure-relay") == "zendure-relay"
    assert r.validate_client_id("a" * 64)
    for bad in ("", "a" * 65, "has space", "tab\tx"):
        with pytest.raises(SystemExit):
            r.validate_client_id(bad)
    assert r.REMOTE_CLIENT_ID == "zendure-relay"


def test_discovery_ids_follow_status_topic():
    default = r.discovery_messages("zendure-relay")
    assert r.relay_id("zendure-relay") == "zendure_aio2400_relay"
    assert {p["unique_id"] for _t, p in default} == {
        "zendure_aio2400_relay_status",
        "zendure_aio2400_relay_uplink_age_s",
        "zendure_aio2400_relay_dropped_uplink",
        "zendure_aio2400_relay_dropped_downlink",
    }
    assert all(
        p["device"]["identifiers"] == ["zendure_aio2400_relay"] for _t, p in default
    )
    assert (
        default[0][0]
        == "homeassistant/binary_sensor/zendure_aio2400_relay/status/config"
    )
    other = r.discovery_messages("ha-app/relay")
    assert {t for t, _ in other}.isdisjoint({t for t, _ in default})
    assert {p["unique_id"] for _t, p in other}.isdisjoint(
        {p["unique_id"] for _t, p in default}
    )
    assert other[0][1]["device"]["identifiers"] == [
        "zendure_aio2400_relay_ha_app_relay"
    ]
    assert other[0][1]["availability_topic"] == "ha-app/relay/status"
    assert other[1][1]["state_topic"] == "ha-app/relay/state"


class _Msg:
    def __init__(self, topic, payload, retain):
        self.topic, self.payload, self.retain, self.qos = topic, payload, retain, 1


@pytest.mark.parametrize("payload,level", [(b"", "INFO"), (b"{}", "WARNING")])
def test_retained_downlink_skipped_with_level(caplog, payload, level):
    import logging

    while not r.DOWNLINK_PENDING.empty():
        r.DOWNLINK_PENDING.get_nowait()
    with caplog.at_level(logging.INFO, logger="zendure_mqtt_relay"):
        r.on_remote_message(None, None, _Msg(r.DOWNLINK_PREFIX + "x", payload, True))
    records = [x for x in caplog.records if "retained HA downlink" in x.getMessage()]
    assert [x.levelname for x in records] == [level]
    assert r.DOWNLINK_PENDING.empty()


def test_live_downlink_still_queued():
    while not r.DOWNLINK_PENDING.empty():
        r.DOWNLINK_PENDING.get_nowait()
    r.on_remote_message(None, None, _Msg(r.DOWNLINK_PREFIX + "x", b"1", False))
    assert r.DOWNLINK_PENDING.qsize() == 1
    r.DOWNLINK_PENDING.get_nowait()


def test_topic_prefix_defaults_to_product_key():
    assert r.TOPIC_PREFIX == "/yWF7hV/"
    assert r.DOWNLINK_PREFIX == "iot/yWF7hV/deviceId/"


@pytest.mark.parametrize(
    ("env", "message"),
    [
        ({}, "MQTT_DEVICE_ID is required"),
        ({"MQTT_DEVICE_ID": "a/b"}, "MQTT_DEVICE_ID must be one topic segment"),
        (
            {"MQTT_DEVICE_ID": "deviceId", "MQTT_TOPIC_PREFIX": "//"},
            "MQTT_TOPIC_PREFIX must not be empty",
        ),
    ],
)
def test_topic_settings_validation(env, message):
    root = os.path.join(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "zendure_relay"
    )
    result = subprocess.run(
        [sys.executable, "-c", "import zendure_mqtt_relay"],
        env={"PATH": os.environ["PATH"], "PYTHONPATH": root, **env},
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode != 0
    assert message in result.stderr
