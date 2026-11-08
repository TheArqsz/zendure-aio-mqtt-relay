# Zendure AIO 2400 local MQTT relay

A small relay that connects a Zendure AIO 2400 battery to an authenticated MQTT
broker, such as the one used by Home Assistant, so the
[Zendure-HA](https://github.com/Zendure/Zendure-HA) integration can talk to the
device over the local network.

> **Disclaimer.** This is an unofficial project. It is not affiliated with,
> endorsed by or supported by Zendure. It is provided as is, without warranty.
> It sits in the control path of a battery inverter that feeds power into a
> household circuit. Use it at your own risk and review the
> [security model](#security-model) before exposing it.

## Contents

- [The problem](#the-problem)
- [How it works](#how-it-works)
- [Features](#features)
- [Requirements](#requirements)
- [Quick start](#quick-start)
- [Pointing the AIO at the relay](#pointing-the-aio-at-the-relay)
- [Port 1883 requirement](#port-1883-requirement)
- [Running next to the Mosquitto app](#running-next-to-the-mosquitto-app)
- [Configuration reference](#configuration-reference)
- [Security model](#security-model)
- [Topics](#topics)
- [Home Assistant entities](#home-assistant-entities)
- [Reliability](#reliability)
- [Logging](#logging)
- [Limitations and non-goals](#limitations-and-non-goals)
- [Troubleshooting](#troubleshooting)
- [Development](#development)
- [Acknowledgements](#acknowledgements)
- [License](#license)

## The problem

The AIO can be switched from Zendure's cloud to a local MQTT broker, but its
MQTT client is minimal:

- It speaks anonymous MQTT 3.1 (protocol name `MQIsdp`) and cannot send a
  username or password.
- It connects to a broker address that is fixed at provisioning time.

The broker of a typical Home Assistant installation requires authentication
and speaks MQTT 3.1.1. The AIO cannot join it directly.

The relay closes that gap. It accepts the AIO's anonymous MQTT 3.1 connection,
rewrites it to MQTT 3.1.1 and forwards the traffic to the real broker with
credentials. Commands from Home Assistant travel the opposite way.

## How it works

```
                      +----------------------------------------------+
                      |                  relay process               |
                      |                                              |
 +-----+  MQTT 3.1    |  +---------+  3.1.1   +------------------+   |
 | AIO |------------->|  | ingress |--------->| embedded broker  |   |
 |     |  anonymous   |  | filter  |          | (127.0.0.1 only) |   |
 |     |<-------------|  +---------+<---------+------------------+   |
 +-----+   downlink   |                          |            ^      |
                      |                  uplink  v   downlink |      |
                      |              +------------------------+--+   |
                      |              | uplink / downlink workers |   |
                      |              +------------+-------------+    |
                      +---------------------------|------------------+
                                                  | MQTT 3.1.1,
                                                  | username + password
                                                  v
                                    +--------------------------+
                                    | authenticated broker     |
                                    | (Home Assistant, Zendure-|
                                    |  HA integration)         |
                                    +--------------------------+
```

- **Ingress.** A TCP listener accepts the AIO, checks the source address
  against an optional allow-list, rewrites the CONNECT packet from 3.1 to
  3.1.1 and passes packets on to the embedded broker. PUBLISH packets outside
  the device's topic prefix are dropped and acknowledged.
- **Embedded broker.** A private [amqtt](https://github.com/Yakifo/amqtt)
  broker on `127.0.0.1` that terminates the AIO's session. It is not reachable
  from the network.
- **Uplink.** Messages the AIO publishes under the topic prefix are observed
  on the embedded broker by a client and re-published, with the original QoS
  (at most 1) and retain flag, to the authenticated broker.
- **Downlink.** The relay subscribes on the authenticated broker to the
  device's command topics. Live messages are published to the embedded broker,
  which delivers them to the AIO.
- **Status.** The relay publishes its own availability (with a last-will
  message), a periodic state message and Home Assistant discovery configs to
  the authenticated broker.

## Features

- MQTT 3.1 to 3.1.1 translation for the AIO's anonymous connection.
- Authenticated, optionally TLS-protected connection to the upstream broker
  with automatic reconnect.
- Source address allow-list for the anonymous ingress (`AIO_ALLOWED_IPS`).
- Publish filter: the AIO can only publish under its own topic prefix.
- Message time-to-live in both directions, so stale commands are never
  executed late and stale telemetry is not replayed after an outage.
- Bounded queues with drop counters.
- Home Assistant MQTT discovery: connectivity, uplink age and drop counters.
- Availability via a retained status topic and an MQTT last-will message.
- Exits with a non-zero code when a component stops, so a restart
  policy can recover it.
- Runs as an unprivileged user in a small container, with a health check.
- Payload logging is off by default and redacts secret-looking fields.

## Requirements

- A Zendure AIO 2400 that can be pointed at a local MQTT broker (see
  [Pointing the AIO at the relay](#pointing-the-aio-at-the-relay)).
- An MQTT broker with username and password authentication, reachable from the
  relay. The Zendure-HA integration must use the same broker.
- The device ID of the AIO.
- Docker with Docker Compose, or Python 3.12 with the packages in
  `standalone/requirements.txt`.
- On Home Assistant OS or a Supervised install, the packaged app is the
  simpler route, see [`zendure_relay/DOCS.md`](../zendure_relay/DOCS.md). This
  document describes the standalone deployment.
- A network path from the AIO to the relay host, and from the relay host to
  the broker.

## Quick start

Home Assistant users can skip this and install the app instead, see
[`zendure_relay/DOCS.md`](../zendure_relay/DOCS.md).

1. Create the settings file in `standalone/` and edit it.

   ```sh
   cd standalone
   cp .env.example .env
   ```

   At minimum set `MQTT_DEVICE_ID`, `REMOTE_MQTT_HOST`, `REMOTE_MQTT_USERNAME`
   and `REMOTE_MQTT_PASSWORD`. Set `AIO_ALLOWED_IPS` to the address of the AIO.

2. Build and start.

   ```sh
   docker compose up -d --build
   docker compose logs -f
   ```

   The container listens on port 18830; Compose publishes it on host port
   1883. The AIO only connects to port 1883, so keep the left side of the
   `ports` mapping in `standalone/compose.yaml` at 1883 (see
   [Port 1883 requirement](#port-1883-requirement)). Free the port if another
   broker on this host uses it.

3. Look for these log lines:

   ```
   MQTT ingress is listening on 0.0.0.0:18830
   Subscribed to HA downlink filter iot/yWF7hV/<deviceId>/#
   ```

4. Point the AIO at `<relay-host>`. See below.

Running without Docker:

```sh
pip install -r standalone/requirements.txt
export MQTT_DEVICE_ID=deviceId REMOTE_MQTT_HOST=broker.example.lan \
       REMOTE_MQTT_USERNAME=relay REMOTE_MQTT_PASSWORD=change-me \
       REMOTE_MQTT_TLS=0 REMOTE_MQTT_PORT=1883
python zendure_relay/zendure_mqtt_relay.py
```

## Pointing the AIO at the relay

The AIO is switched to a local broker over Bluetooth with
[solarflow-bt-manager](https://github.com/reinhard-brandstaedter/solarflow-bt-manager).
Run it from a machine within Bluetooth range of the device:

```sh
python src/solarflow-bt-manager.py -d -b <relay-host> -w "<wifi password>"
```

`<relay-host>` is the host name or address of the machine running the relay.
Do not append a port: the AIO does not receive it (see below). The tool's README
describes offline/local mode and its other options in detail; refer to it for
current usage. The AIO is offline while it is re-provisioned.

The machine that runs the tool also connects to the relay while pairing. Add
its address to `AIO_ALLOWED_IPS` for the pairing and remove it afterwards.

## Port 1883 requirement

The BLE payload that points the AIO at a broker (`iotUrl`) contains only a host
name. The AIO appears to have port 1883 hardcoded: in testing it connected to
that host on port 1883 and never to another port. This is an observation of the
behaviour, not something confirmed from the firmware.
solarflow-bt-manager parses `host:port` only for its own MQTT client, so a port
in `-b` does not reach the device. The relay must therefore be reachable on
port 1883 of the host given to the AIO.

With the standalone setup, publish the container on host port 1883. The
provided `compose.yaml` does this with `1883:18830`. If another broker already
uses port 1883 on that host, run the relay on a different host or move that
broker to another port.

## Running next to the Mosquitto app

This applies to the Home Assistant app, when the relay and the Mosquitto broker
app run on the same host. Both want host port 1883, so swap them:

1. Mosquitto app, Network tab: change the host port of `1883/tcp` to a free one,
   for example 1885, and restart the app.
2. Relay app, Network tab: change the host port of `18830/tcp` from the default
   1885 to 1883, and restart the app.

Home Assistant's MQTT integration, Zigbee2MQTT and other apps use the internal
address `core-mosquitto:1883` and are unaffected.

Every other device on the LAN that connects to `<Home Assistant host>:1883`
(Tasmota devices, scripts, other MQTT clients) must be changed to the new
Mosquitto port, for example `MqttPort 1885` on Tasmota. Until then the relay's
allowlist rejects them and they go offline.

When two relays run in parallel, for example while migrating from a standalone
relay to the app, give each a different `STATUS_TOPIC` (`status_topic` in the
app). A relay that shuts down publishes a retained `offline` message on its
status topic. The other relay publishes `online` only when it connects, so it
does not correct the retained value and the entities show a wrong state.

## Configuration reference

All configuration is read from environment variables at start-up. In the
provided `compose.yaml` the variables are read from `standalone/.env`; the "Compose
default" column shows what the Compose file applies when a variable is not set.
Where the Compose default differs from the default of the script itself, both
are listed.

| Variable | Type | Default | Meaning |
|---|---|---|---|
| `MQTT_DEVICE_ID` | string | required | Device ID of the AIO. One topic segment, no `/`, `+` or `#`. |
| `MQTT_TOPIC_PREFIX` | string | `/yWF7hV/` | Topic prefix the AIO publishes under. The default is the AIO 2400 product key, as used by solarflow-bt-manager. Must contain a name. The downlink prefix is derived from it as `iot/<product key>/<device ID>/`. |
| `REMOTE_MQTT_HOST` | string | required | Host name or address of the authenticated broker. |
| `REMOTE_MQTT_PORT` | integer | `8883` (script), `1883` (Compose) | Port of the authenticated broker. |
| `REMOTE_MQTT_TLS` | `0` or `1` | `1` (script), `0` (Compose) | Any value other than `0` enables TLS to the broker. |
| `REMOTE_MQTT_CA_CERT` | path | unset | CA certificate file for TLS. When unset the system trust store is used. |
| `REMOTE_MQTT_USERNAME` | string | required | Broker user name. |
| `REMOTE_MQTT_PASSWORD` | string | required | Broker password. Never logged. |
| `REMOTE_CLIENT_ID` | string | `zendure-relay` | MQTT client ID on the authenticated broker. 1 to 64 characters, no whitespace. Use a unique value per relay instance. |
| `INGRESS_BIND` | address | `0.0.0.0` | Address the anonymous ingress listens on. Fixed to `0.0.0.0` in Compose. |
| `INGRESS_PORT` | integer | `1883` (script), `18830` (Compose) | Port of the anonymous ingress inside the container. |
| `EMBEDDED_BROKER_PORT` | integer | `1884` | Loopback port of the embedded broker. |
| `AIO_ALLOWED_IPS` | list | empty | Comma-separated IP addresses or CIDR networks allowed to use the ingress. Empty allows every address and logs a warning. IPv4-mapped IPv6 addresses are matched as IPv4. |
| `INGRESS_PUBLISH_FILTER` | `0` or `1` | `1` | Drop AIO publishes outside `MQTT_TOPIC_PREFIX`. `0` forwards them to the embedded broker unfiltered. |
| `UPLINK_MAX_AGE_S` | number | `5` | Seconds an AIO message may wait before it is dropped instead of forwarded. |
| `DOWNLINK_MAX_AGE_S` | number | `10` | Seconds a command may wait before it is dropped instead of delivered. |
| `MQTT_PENDING_LIMIT` | integer | `5000` | Capacity of each of the two queues (uplink and downlink). A full queue drops new messages. |
| `STATUS_TOPIC` | string | `zendure-relay` | Base topic for the relay's availability (`<base>/status`) and state (`<base>/state`). A non-default value also changes the discovery IDs, see [Home Assistant entities](#home-assistant-entities). |
| `DISCOVERY` | `0` or `1` | `1` | Publish Home Assistant discovery configs. |
| `LOG_LEVEL` | string | `INFO` | `DEBUG`, `INFO`, `WARNING` or `ERROR`. |
| `LOG_MQTT_PAYLOADS` | `0` or `1` | `0` | Log AIO payloads (JSON only, secret-looking keys redacted, truncated at 2048 characters). For debugging. |

Invalid settings stop the relay at start-up with a message that names the
variable.

## Security model

The relay deliberately exposes an **anonymous** MQTT endpoint, because the AIO
cannot authenticate. The measures below limit what that endpoint allows.

- **Anonymous ingress.** Anyone who can reach the ingress port can open an MQTT
  session and, without the filter, publish to the embedded broker. Treat the
  port as unauthenticated.
- **`AIO_ALLOWED_IPS`.** Set it to the address of the AIO. Connections from
  other addresses are closed before any MQTT data is read. This is the main
  access control; it relies on the network not allowing address spoofing, so
  keep the ingress on a trusted LAN or VLAN. An empty list allows everyone and
  is logged as a warning.
- **Publish filter.** With `INGRESS_PUBLISH_FILTER=1` the AIO can only publish
  under `MQTT_TOPIC_PREFIX`. Other publishes are dropped, counted in
  `blocked_publishes` and logged once per topic. Even without the filter the
  relay only forwards uplink messages under the prefix to the authenticated
  broker.
- **Downlink scope.** The relay subscribes only to
  `iot/<product key>/<device ID>/#` on the authenticated broker and ignores
  retained messages. Use broker ACLs to limit who can publish there, since a
  message on those topics can change the inverter's behaviour.
- **Network exposure.** Do not publish the ingress port to the internet. In
  Compose the embedded broker listens on loopback inside the container and has
  no published port.
- **Plain MQTT versus TLS.** The AIO's leg is always plain, unencrypted MQTT
  and cannot be changed. The upstream leg can use TLS (`REMOTE_MQTT_TLS=1`,
  optionally with `REMOTE_MQTT_CA_CERT`). Compose defaults to plain MQTT on the
  assumption that broker and relay share a trusted network; enable TLS when
  they do not. With TLS disabled the credentials cross the network in clear
  text, and the relay logs a warning.
- **Credentials.** The broker password is only read from the environment and
  never logged. Keep `standalone/.env` out of version control (see `.gitignore`) and give
  the relay a dedicated broker user with minimal permissions.
- **Process.** The container runs as an unprivileged user (UID 10001).

## Topics

`<prefix>` is `MQTT_TOPIC_PREFIX` with exactly one trailing slash,
`<product key>` is the prefix without slashes.

| Direction | Topic | Meaning |
|---|---|---|
| Uplink | `<prefix>#` | Everything the AIO publishes under its prefix, for example `/yWF7hV/<device ID>/properties/report`. Forwarded unchanged to the authenticated broker, with QoS capped at 1. |
| Downlink | `iot/<product key>/<device ID>/#` | Live commands from the authenticated broker, for example `.../properties/write`. Delivered to the AIO with the original QoS, never retained. |
| Status | `<STATUS_TOPIC>/status` | Retained `online` or `offline`. `offline` is also the last-will message. |
| Status | `<STATUS_TOPIC>/state` | Retained JSON snapshot every 10 seconds while connected. |
| Discovery | `homeassistant/binary_sensor/<relay id>/status/config`, `homeassistant/sensor/<relay id>/<key>/config` | Retained discovery configs, only when `DISCOVERY=1`. |

State message keys: `uptime_s`, `uplink_age_s` (seconds since the last AIO
message, `null` before the first), `aio_clients`, `forwarded_uplink`,
`forwarded_downlink`, `dropped_uplink`, `dropped_downlink`,
`blocked_publishes`.

## Home Assistant entities

With discovery enabled and the MQTT integration set up, one device
"Zendure AIO 2400 relay" appears with:

| Entity | Type | Meaning |
|---|---|---|
| Zendure relay | binary sensor, connectivity | On while the relay is connected to the broker. |
| Zendure relay uplink age | sensor, duration (s) | Seconds since the last AIO message. Expires after 60 seconds without update. |
| Zendure relay dropped uplink | sensor, diagnostic | Total uplink messages dropped. |
| Zendure relay dropped downlink | sensor, diagnostic | Total commands dropped. |

The device and entity IDs derive from `STATUS_TOPIC`. For the default
`zendure-relay` they are `zendure_aio2400_relay...`; for any other value a slug
of the topic is appended and shown in the device name, so several relays on one
broker never share entities.

## Reliability

- **Message TTL.** An uplink message older than `UPLINK_MAX_AGE_S` or queued
  while the broker connection is down is dropped. A command older than
  `DOWNLINK_MAX_AGE_S` is dropped. Commands wait for the embedded broker
  connection within that time. The relay never delivers a command late.
- **Drop counters.** Every drop increments `dropped_uplink` or
  `dropped_downlink`, published in the state message. Warnings about drops are
  rate-limited to one line per minute and category, with the number of drops
  since the previous line.
- **Bounded queues.** Each direction holds at most `MQTT_PENDING_LIMIT`
  messages; when full, new messages are dropped.
- **Reconnects.** Both MQTT clients reconnect with a back-off of 1 to 30
  seconds. Uplink messages produced during an outage expire instead of being
  replayed.
- **Exit on failure.** If a worker thread, the ingress server or the embedded
  broker stops, the relay logs a critical message and exits with code 1. An
  error while handling a single message is logged and does not stop it. The
  Compose file sets `restart: unless-stopped` to bring the relay back.
- **Shutdown.** On `SIGTERM` or `SIGINT` the relay publishes `offline` and
  exits with code 0.
- **Health check.** The image opens a TCP connection to the ingress port every
  30 seconds. The check connects from loopback and closes without data, which is
  logged only at DEBUG level.
- **Dead connections.** TCP keepalive is enabled on the AIO connection.

## Logging

Logs go to standard output. `LOG_LEVEL` selects the verbosity. At `INFO` the
relay logs connections, subscriptions, forwarded commands, blocked publishes
and a one-line summary of the AIO uplink per minute. `LOG_MQTT_PAYLOADS=1`
logs payloads for debugging; keys containing `token`, `password`, `secret`,
`authorization` or `apikey` are masked. Compose rotates the container log at
3 files of 10 MB.

## Limitations and non-goals

- Only MQTT 3.1 and 3.1.1 clients are accepted on the ingress. MQTT 5 is not
  supported.
- The AIO leg cannot use TLS or authentication.
- One AIO per relay instance. Run several instances with different
  `MQTT_DEVICE_ID`, `REMOTE_CLIENT_ID`, `STATUS_TOPIC` and host ports for more.
- QoS 2 from the AIO is forwarded upstream as QoS 1.
- The embedded broker keeps retained messages in memory only. They are lost
  when the relay restarts. If the relay's client reconnects to the embedded
  broker while running, retained uplink messages are received again and are
  forwarded as fresh messages.
- The relay is a transport. It does not interpret, validate or rate-limit the
  content of messages, and it does not implement any battery control logic.
- It does not replace Zendure's cloud app or the Zendure-HA integration.
- No web interface and no persistence.

## Troubleshooting

| Symptom | Likely cause | What to do |
|---|---|---|
| Relay exits at start with `... is required` or `Required environment variable is missing` | A required variable is not set | Set `MQTT_DEVICE_ID`, `REMOTE_MQTT_HOST`, `REMOTE_MQTT_USERNAME` and `REMOTE_MQTT_PASSWORD`. |
| `Connection to remote broker rejected` | Wrong credentials, ACL, or TLS setting | Check user, password and `REMOTE_MQTT_TLS` against the broker. Test with a normal MQTT client. |
| `Rejected MQTT ingress connection from ...` | Address not in `AIO_ALLOWED_IPS` | Add the AIO's address, as the relay sees it (behind NAT or a container network it may differ). |
| AIO never connects, no `MQTT ingress connection from` line | AIO points at the wrong address, a firewall blocks it, or the relay is not on host port 1883 | Re-provision the AIO with the right host (no port); publish the relay on host port 1883. |
| The AIO log shows nothing, the relay has no `MQTT ingress connection from` line, relay entities are unavailable, and the Mosquitto log shows the AIO's device ID connecting on port 1883 with `protocol error: RESERVED packet` or session takeovers | The AIO connects to port 1883 and another broker, such as the Mosquitto app, owns it | Move that broker to another host port and publish the relay on 1883 (see [Running next to the Mosquitto app](#running-next-to-the-mosquitto-app)). |
| Tasmota devices or scripts went offline after the port swap | They still connect to port 1883, which is now the relay | Change them to the new Mosquitto port, for example `MqttPort 1885`. |
| Status entities show `offline` while the relay runs | Two relays share one `STATUS_TOPIC` and the one that stopped left a retained `offline` | Give each relay its own `STATUS_TOPIC`, or publish `online` retained on the topic. |
| `MQTT ingress connection closed: ValueError(... CONNECT ...)` | Client is not an MQTT 3.1 or 3.1.1 client | Only the AIO should use this port. |
| `BLOCKED AIO publish outside prefix` | `MQTT_TOPIC_PREFIX` does not match the device | Set the prefix to the one the AIO publishes under. |
| `HA rejected the downlink subscription` | Broker ACL | Allow the relay user to subscribe to `iot/<product key>/<device ID>/#`. |
| Commands from Home Assistant have no effect | Wrong `MQTT_DEVICE_ID`, or the AIO is offline | Compare the ID with the topics in Home Assistant; check `aio_clients` in the state message. |
| Warnings `Dropped N HA command(s) older than DOWNLINK_MAX_AGE_S` | AIO connection down or slow | Check the AIO's connection. Raise `DOWNLINK_MAX_AGE_S` only if late commands are acceptable. |
| Warnings `Dropped N uplink message(s)` | Broker unreachable or slow | Check broker connectivity. |
| Entities missing in Home Assistant | Discovery disabled or MQTT integration not using this broker | Set `DISCOVERY=1` and check the MQTT integration. |
| Container restarts repeatedly | A component failed | Read the last `CRITICAL` log line. |

## Development

The repository has one `pyproject.toml` at its root. The relay is the single
file `zendure_relay/zendure_mqtt_relay.py`; the Home Assistant app and the
standalone Docker image both use it. Tests are in `tests/`.

Install the development tools:

```sh
pip install -r requirements-dev.txt
```

Lint, format and type-check:

```sh
ruff format --check .
ruff check .
mypy zendure_relay tests
```

Run the tests. They need `amqtt` and `paho-mqtt`; `pytest` runs the unit tests
in `tests/test_relay.py`, the app entrypoint tests in `tests/test_run.py` and
the end-to-end tests in `tests/test_integration.py`, which start the real relay
and a throwaway broker on loopback ports. No external host is contacted. In a
container:

```sh
docker run --rm -v "$PWD":/src:ro python:3.12-slim sh -c \
  'cp -r /src /tmp/work && cd /tmp/work \
   && pip install -q -r requirements-dev.txt \
   && python -m pytest -q -p no:cacheprovider tests'
```

The integration tests take about a minute.

Build the standalone image from the repository root:

```sh
docker build -f standalone/Dockerfile .
```

## Acknowledgements

[solarflow-bt-manager](https://github.com/reinhard-brandstaedter/solarflow-bt-manager)
was the first source used when preparing this project. It is the tool used to
point the device at a local broker over Bluetooth, and it documents the
device's MQTT topic layout. This project is independent and is not affiliated
with it. No code or text from it is included here.

## Third-party software

| Package | License |
|---|---|
| [amqtt](https://github.com/Yakifo/amqtt) 0.12.1 | MIT |
| [paho-mqtt](https://github.com/eclipse/paho.mqtt.python) 2.2.0 | EPL-2.0 / EDL-1.0 (BSD-3-Clause) |

## License

MIT, see [LICENSE](../LICENSE).

Copyright (c) 2026 Arqsz.
