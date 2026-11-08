# Zendure AIO MQTT relay

Connects a Zendure AIO 2400 to Home Assistant's MQTT broker. The battery uses
an anonymous MQTT 3.1 client that cannot log in to a broker. This app accepts
that connection and forwards the messages to the broker with the credentials
that the Supervisor provides. No password is stored in the app options.

## Requirements

- The Mosquitto broker app (or another broker that provides the Supervisor MQTT
  service), running, with the MQTT integration set up.
- The [Zendure-HA](https://github.com/Zendure/Zendure-HA) integration
  configured for local MQTT.
- The device ID of the AIO.
- Network access from the AIO to Home Assistant on the app's host port.

## Installation

1. Open Settings, Apps, App store, the three-dot menu, then Repositories.
2. Add `https://github.com/TheArqsz/zendure-aio-mqtt-relay` and close the dialog.
3. "Zendure AIO MQTT relay" appears in the store. Install it.
4. Set `device_id` and `aio_allowed_ips` on the Configuration tab, then start
   the app.

## Installation as a local app

1. Copy the `zendure_relay` directory into the local app folder of Home Assistant, for
   example through the Samba or SSH app. The folder is `/addons` (or
   `/local_apps` on newer releases).
2. Open Settings, Apps, App store, the three-dot menu, then Check for updates.
3. "Zendure AIO MQTT relay" appears under local apps. Install it.
4. Set `device_id` and `aio_allowed_ips` on the Configuration tab, then start
   the app.

To update, raise `version` in `config.yaml`, copy the directory again and
rebuild the app.

## Options

| Option | Default | Meaning |
|---|---|---|
| `device_id` | required | Device ID of the AIO, one topic segment. |
| `aio_allowed_ips` | empty | Comma-separated IP addresses or CIDR networks allowed to connect to the ingress. Empty accepts any address and logs a warning. Set it to the address of the AIO. The Supervisor address (172.30.32.2) is added automatically so the watchdog probe is not logged as a rejection. |
| `topic_prefix` | `/yWF7hV/` | Topic prefix the AIO publishes under. The default is the AIO 2400 product key. Clear it to use the default. |
| `log_level` | `WARNING` | `DEBUG`, `INFO`, `WARNING` or `ERROR`. |
| `log_payloads` | off | Log AIO payloads, with secret-looking fields redacted. For debugging only. |
| `ingress_publish_filter` | on | Drop AIO publishes outside the topic prefix. |
| `uplink_max_age_s` | 5 | Drop AIO messages that waited longer than this many seconds (1 to 600). |
| `downlink_max_age_s` | 10 | Drop commands that waited longer than this many seconds (1 to 600). |
| `status_topic` | `zendure-relay` | Base topic for the relay's availability and state. |
| `discovery` | on | Publish MQTT discovery entities for the relay. |

An invalid option stops the app with an error in the log.

## Networking

The relay listens on container port 18830. The app maps it to host port
**1885**, because the Mosquitto broker app commonly uses host ports 1883, 1884,
8883 and 8884. Change the host port on the app's Network tab if 1885 is in use.
The AIO must be pointed at this host port.

The port accepts anonymous MQTT. Set `aio_allowed_ips` and keep the port on a
trusted network.

## Pointing the AIO at the app

The AIO is switched to a local broker over Bluetooth with
[solarflow-bt-manager](https://github.com/reinhard-brandstaedter/solarflow-bt-manager).
Run it from a machine within Bluetooth range of the device:

```
python src/solarflow-bt-manager.py -d -b <home-assistant-host>:1885 -w "<wifi password>"
```

The tool's README describes offline/local mode in detail. The AIO is offline
while it is re-provisioned.

## Entities

With `discovery` on, one device "Zendure AIO 2400 relay" appears with:

- Zendure relay: connectivity, on while the relay is connected to the broker.
- Zendure relay uplink age: seconds since the last AIO message. Expires after
  60 seconds.
- Zendure relay dropped uplink and Zendure relay dropped downlink: diagnostic
  counters of dropped messages.

With a `status_topic` other than the default, the device name carries the topic
and the entity IDs get a suffix, so two relays never share entities.

## Troubleshooting

| Symptom | What to check |
|---|---|
| App stops at start with `device_id` error | Set the `device_id` option. |
| App log says the Supervisor MQTT service is unavailable | Start the Mosquitto broker app and set up the MQTT integration. |
| `Rejected MQTT ingress connection from ...` | The address is not in `aio_allowed_ips`. Add the address of the AIO as the app sees it. |
| The AIO never connects | The AIO must point at the Home Assistant host and port 1885, and nothing may block that port. |
| `BLOCKED AIO publish outside prefix` | `topic_prefix` does not match the device. |
| Commands have no effect | `device_id` does not match the device, or the AIO is offline. |
| No entities | `discovery` is off, or the MQTT integration does not use this broker. |

## Notes

- The app connects to the broker with client ID `zendure-aio-mqtt-relay`.
- The watchdog restarts the app if port 18830 stops accepting connections.
- The relay process runs as an unprivileged user (UID 10001).
- This is an unofficial project, not affiliated with Zendure. It is part of the
  control path of a battery inverter. Use it at your own risk.
- For the full behaviour of the relay, including the security model, topics and
  reliability, see the
  [relay documentation](https://github.com/TheArqsz/zendure-aio-mqtt-relay/blob/main/docs/relay.md).
