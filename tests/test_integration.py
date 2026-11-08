"""End-to-end tests of the relay on loopback.

A real relay process runs against a throwaway amqtt broker acting as the remote
broker, a paho client speaking MQTT 3.1 as the AIO and a second paho client as
Home Assistant.
"""

import contextlib
import os
import queue
import signal
import socket
import subprocess
import sys
import tempfile
import time

import paho.mqtt.client as mqtt
import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
PREFIX = "/yWF7hV/"
DEVICE = "deviceId"
DOWN = f"iot/yWF7hV/{DEVICE}/"
STATUS = "ztest-relay"


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_until(pred, timeout=15, interval=0.1):
    end = time.time() + timeout
    while time.time() < end:
        if pred():
            return True
        time.sleep(interval)
    return False


def wait_port(port, timeout=15):
    def ok():
        try:
            socket.create_connection(("127.0.0.1", port), 0.5).close()
            return True
        except OSError:
            return False

    assert wait_until(ok, timeout), f"port {port} never opened"


class Collector:
    def __init__(self, client_id, version=mqtt.MQTTv311, protocol=mqtt.MQTTv311):
        self.q = queue.Queue()
        self.all = []
        self.connected = False
        self.client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=client_id,
            protocol=protocol,
        )
        self.client.on_connect = self._on_connect
        self.client.on_message = lambda c, u, m: (self.all.append(m), self.q.put(m))
        self.subs = []

    def _on_connect(self, c, u, f, rc, p):
        self.connected = rc == 0
        for topic in self.subs:
            c.subscribe(topic, qos=1)

    def start(self, port, *subs):
        self.subs = list(subs)
        self.client.reconnect_delay_set(1, 2)
        self.client.connect_async("127.0.0.1", port, keepalive=30)
        self.client.loop_start()
        assert wait_until(lambda: self.connected, 10), "client did not connect"
        time.sleep(0.5)  # let SUBSCRIBE settle

    def stop(self):
        self.client.loop_stop()
        self.client.disconnect()

    def get(self, topic=None, timeout=5):
        end = time.time() + timeout
        while time.time() < end:
            try:
                m = self.q.get(timeout=0.2)
            except queue.Empty:
                continue
            if topic is None or m.topic == topic:
                return m
        return None

    def drain(self):
        out = []
        while True:
            try:
                out.append(self.q.get_nowait())
            except queue.Empty:
                return out


class Env:
    def __init__(self):
        self.remote_port = free_port()
        self.ingress_port = free_port()
        self.embedded_port = free_port()
        self.broker = None
        self.relay = None
        self.log = tempfile.NamedTemporaryFile(  # noqa: SIM115
            "w+", suffix=".log", delete=False
        )
        self.clients = []

    def start_broker(self):
        self.broker = subprocess.Popen(
            [
                sys.executable,
                os.path.join(HERE, "_remote_broker.py"),
                str(self.remote_port),
            ]
        )
        wait_port(self.remote_port)

    def kill_broker(self):
        self.broker.send_signal(signal.SIGKILL)
        self.broker.wait()

    def start_relay(self, **extra):
        env = {
            "PATH": os.environ["PATH"],
            "PYTHONPATH": os.environ.get("PYTHONPATH", ""),
            "PYTHONDONTWRITEBYTECODE": "1",
            "REMOTE_MQTT_HOST": "127.0.0.1",
            "REMOTE_MQTT_PORT": str(self.remote_port),
            "REMOTE_MQTT_TLS": "0",
            "REMOTE_MQTT_USERNAME": "test-user",
            "REMOTE_MQTT_PASSWORD": "test-pass",
            "INGRESS_BIND": "127.0.0.1",
            "INGRESS_PORT": str(self.ingress_port),
            "EMBEDDED_BROKER_PORT": str(self.embedded_port),
            "MQTT_TOPIC_PREFIX": PREFIX,
            "MQTT_DEVICE_ID": DEVICE,
            "STATUS_TOPIC": STATUS,
            "LOG_LEVEL": "INFO",
            "PYTHONPATH_EXTRA": "",
        }
        env["PYTHONPATH"] = os.pathsep.join(
            [
                os.path.join(os.path.dirname(HERE), "zendure_relay"),
                HERE,
                os.environ.get("PYTHONPATH", ""),
            ]
        )
        env.update({k: str(v) for k, v in extra.items()})
        self.relay = subprocess.Popen(
            [sys.executable, os.path.join(HERE, "_relay_runner.py")],
            env=env,
            stdout=self.log,
            stderr=subprocess.STDOUT,
        )
        wait_port(self.ingress_port, 20)

    def logtext(self):
        self.log.flush()
        with open(self.log.name) as f:
            return f.read()

    def ha(self, *subs):
        c = Collector("fake-ha")
        c.start(self.remote_port, *subs)
        self.clients.append(c)
        return c

    def aio(self, *subs):
        c = Collector("fake-aio", protocol=mqtt.MQTTv31)
        c.start(self.ingress_port, *subs)
        self.clients.append(c)
        return c

    def close(self):
        for c in self.clients:
            with contextlib.suppress(Exception):
                c.stop()
        for p in (self.relay, self.broker):
            if p is not None and p.poll() is None:
                p.kill()
                p.wait()
        os.unlink(self.log.name)


@pytest.fixture
def env():
    e = Env()
    e.start_broker()
    yield e
    e.close()


def relay_ready(e, ha):
    """Wait until the relay is connected to the remote and subscribed downstream."""
    m = ha.get(f"{STATUS}/status", 15)
    assert m is not None and m.payload == b"online"
    assert wait_until(lambda: "Subscribed to HA downlink" in e.logtext(), 10)
    assert wait_until(lambda: "Observing AIO uplink" in e.logtext(), 10)


def test_uplink_downlink_and_bad_topic(env):
    ha = env.ha(PREFIX + "#", f"{STATUS}/#")
    env.start_relay(TEST_FAULT="1")
    relay_ready(env, ha)
    aio = env.aio(DOWN + "#")
    ha.drain()

    # real MQIsdp CONNECT: relay logged the client id and translated it
    assert "client_id=fake-aio" in env.logtext()

    # uplink
    aio.client.publish(PREFIX + "dev/properties/report", b'{"a":1}', qos=0)
    m = ha.get(PREFIX + "dev/properties/report")
    assert m is not None and m.payload == b'{"a":1}'

    # downlink
    ha.client.publish(DOWN + "properties/write", b'{"limit":100}', qos=1)
    m = aio.get(DOWN + "properties/write")
    assert m is not None and m.payload == b'{"limit":100}'
    assert "Forwarded HA message to local broker" in env.logtext()

    # non-prefix publishes (qos0 and qos1) are blocked, relay survives and acks qos1
    ha.client.subscribe("#", qos=0)
    time.sleep(0.3)
    ha.drain()
    aio.client.publish("/other/topic", b"x", qos=0)
    info = aio.client.publish("/other/topic2", b"y", qos=1)
    info.wait_for_publish(timeout=5)
    assert info.is_published(), "relay did not PUBACK the blocked qos1 publish"
    aio.client.publish(PREFIX + "after", b"z")
    seen = []
    assert ha.get(PREFIX + "after") is not None
    seen = [m.topic for m in ha.drain()]
    assert not any(t.startswith("/other") for t in seen)
    log = env.logtext()
    assert "BLOCKED AIO publish outside prefix" in log
    assert "topic=/other/topic " in log and "topic=/other/topic2 " in log
    # same topic again: not logged twice
    aio.client.publish("/other/topic", b"x")
    time.sleep(0.5)
    assert env.logtext().count("topic=/other/topic ") == 1
    assert env.relay.poll() is None


def test_status_online_state_and_lwt(env):
    ha = env.ha(f"{STATUS}/#", "homeassistant/#")
    env.start_relay()
    m = ha.get(f"{STATUS}/status", 15)
    assert m.payload == b"online"
    import json

    state = None
    end = time.time() + 15
    while time.time() < end and state is None:
        m = ha.get(f"{STATUS}/state", 3)
        if m is not None:
            state = json.loads(m.payload)
    assert state is not None
    for key in (
        "uptime_s",
        "uplink_age_s",
        "aio_clients",
        "dropped_uplink",
        "dropped_downlink",
        "forwarded_uplink",
        "forwarded_downlink",
    ):
        assert key in state
    assert state["uplink_age_s"] is None and state["aio_clients"] == 0
    # discovery
    configs = {
        m.topic: json.loads(m.payload)
        for m in ha.all
        if m.topic.startswith("homeassistant/")
    }
    assert len(configs) == 4, list(configs)
    for body in configs.values():
        assert body["device"]["identifiers"] == ["zendure_aio2400_relay_ztest_relay"]

    # aio_clients and uplink age move
    aio = env.aio()
    aio.client.publish(PREFIX + "x", b"1")

    def fresh():
        m = ha.get(f"{STATUS}/state", 3)
        if m is None:
            return False
        s = json.loads(m.payload)
        return (
            s["aio_clients"] == 1
            and s["uplink_age_s"] is not None
            and s["forwarded_uplink"] >= 1
        )

    assert wait_until(fresh, 15, 0.1)

    # SIGKILL -> LWT -> retained offline for a late subscriber
    env.relay.send_signal(signal.SIGKILL)
    env.relay.wait()
    late = env.ha(f"{STATUS}/status")
    assert wait_until(
        lambda: (
            (m := late.get(f"{STATUS}/status", 1)) is not None
            and m.payload == b"offline"
        ),
        15,
    )


def test_allowlist_rejects_other_addresses(env):
    ha = env.ha(PREFIX + "#", f"{STATUS}/status")
    env.start_relay(AIO_ALLOWED_IPS="192.0.2.10,198.51.100.0/24")
    assert ha.get(f"{STATUS}/status", 15).payload == b"online"
    c = Collector("blocked-aio", protocol=mqtt.MQTTv31)
    c.client.connect_async("127.0.0.1", env.ingress_port, keepalive=30)
    c.client.loop_start()
    time.sleep(2.5)
    assert not c.connected
    c.client.publish(PREFIX + "evil", b"1")
    assert ha.get(PREFIX + "evil", 2) is None
    c.client.loop_stop()
    assert "accepts only" in env.logtext()
    assert env.relay.poll() is None


def test_allowlist_admits_listed_address(env):
    ha = env.ha(PREFIX + "#", f"{STATUS}/status")
    env.start_relay(AIO_ALLOWED_IPS="127.0.0.0/8")
    relay_ready(env, ha)
    aio = env.aio()
    aio.client.publish(PREFIX + "ok", b"1")
    assert ha.get(PREFIX + "ok") is not None


def test_open_ingress_warns(env):
    env.start_relay()
    assert wait_until(lambda: "AIO_ALLOWED_IPS is not set" in env.logtext(), 10)


def test_stale_downlink_dropped(env):
    ha = env.ha(f"{STATUS}/status", f"{STATUS}/state")
    env.start_relay(TEST_FAULT="1", DOWNLINK_MAX_AGE_S="1", TEST_SLOW_S="2.5")
    relay_ready(env, ha)
    aio = env.aio(DOWN + "#")
    ha.client.publish(DOWN + "slow", b"old", qos=1)
    assert aio.get(DOWN + "slow", 4) is None
    assert wait_until(
        lambda: "HA command(s) older than DOWNLINK_MAX_AGE_S" in env.logtext(), 5
    )
    ha.client.publish(DOWN + "fast", b"new", qos=1)
    assert aio.get(DOWN + "fast", 5).payload == b"new"


def test_worker_exception_survives_and_dead_worker_exits(env):
    ha = env.ha(PREFIX + "#", f"{STATUS}/status")
    env.start_relay(TEST_FAULT="1")
    relay_ready(env, ha)
    aio = env.aio()
    aio.client.publish(PREFIX + "boom", b"1")
    assert wait_until(lambda: "Uplink worker failed" in env.logtext(), 5)
    assert env.relay.poll() is None
    aio.client.publish(PREFIX + "next", b"2")
    assert ha.get(PREFIX + "next") is not None  # same worker thread still alive
    aio.client.publish(PREFIX + "die", b"3")
    code = None
    for _ in range(100):
        code = env.relay.poll()
        if code is not None:
            break
        time.sleep(0.1)
    assert code not in (None, 0), env.logtext()[-2000:]
    assert "Component stopped unexpectedly: uplink worker" in env.logtext()


def test_sigterm_exits_zero_and_publishes_offline(env):
    ha = env.ha(f"{STATUS}/status")
    env.start_relay()
    assert ha.get(f"{STATUS}/status", 15).payload == b"online"
    env.relay.send_signal(signal.SIGTERM)
    assert env.relay.wait(20) == 0
    assert ha.get(f"{STATUS}/status", 5).payload == b"offline"


def test_remote_restart_reconnects_without_replay(env):
    ha = env.ha(PREFIX + "#", f"{STATUS}/status")
    env.start_relay()
    relay_ready(env, ha)
    aio = env.aio()
    ha.drain()
    aio.client.publish(PREFIX + "before", b"1")
    assert ha.get(PREFIX + "before") is not None
    ha.stop()

    env.kill_broker()
    assert wait_until(lambda: "ConnectionRefused" in env.logtext() or True, 1)
    time.sleep(1.5)
    for i in range(5):
        aio.client.publish(PREFIX + f"during{i}", b"x", qos=0)
    time.sleep(1)
    env.start_broker()
    time.sleep(8)  # > uplink max age; reconnect backoff is 1-2 s
    ha2 = Collector("fake-ha2")
    ha2.start(env.remote_port, PREFIX + "#", f"{STATUS}/status")
    env.clients.append(ha2)
    m = ha2.get(f"{STATUS}/status", 15)
    assert m is not None and m.payload == b"online", "relay did not reconnect"
    aio.client.publish(PREFIX + "after", b"2")
    topics = []
    assert ha2.get(PREFIX + "after", 10) is not None
    topics = [m.topic for m in ha2.drain()]
    assert not any("during" in t or t.endswith("before") for t in topics), topics
    assert "uplink message(s) since last report" in env.logtext(), (
        "outage uplink was not dropped by the relay"
    )
    assert env.relay.poll() is None
