# Zendure AIO MQTT relay

[![Add to Home Assistant](https://my.home-assistant.io/badges/supervisor_add_addon_repository.svg)](https://my.home-assistant.io/redirect/supervisor_add_addon_repository/?repository_url=https%3A%2F%2Fgithub.com%2FTheArqsz%2Fzendure-aio-mqtt-relay)

A relay that connects a Zendure AIO 2400 battery to an authenticated MQTT
broker, such as the one in Home Assistant, so the
[Zendure-HA](https://github.com/Zendure/Zendure-HA) integration can talk to the
device over the local network. The AIO can be switched to a local broker, but
its MQTT client is anonymous, speaks MQTT 3.1 and cannot log in. The relay
accepts that connection and forwards the traffic to the real broker with
credentials.

> **Disclaimer.** This is an unofficial project. It is not affiliated with,
> endorsed by or supported by Zendure. It is provided as is, without warranty.
> It sits in the control path of a battery inverter that feeds power into a
> household circuit. Use it at your own risk.

## Ways to run it

### Home Assistant app

Click the badge above, or add the repository by hand:

1. Open Settings, Apps, App store, the three-dot menu, then Repositories.
2. Add `https://github.com/TheArqsz/zendure-aio-mqtt-relay`.
3. Install "Zendure AIO MQTT relay", set `device_id` and `aio_allowed_ips`,
   and start it.

The app takes the broker credentials from the Supervisor, so no password is
configured. The AIO appears to have port 1883 hardcoded, so the app has to be published
on host port 1883; when the Mosquitto app is on the same host, move Mosquitto to
another host port. See [zendure_relay/DOCS.md](zendure_relay/DOCS.md).

### Standalone Docker Compose

```sh
cd standalone
cp .env.example .env    # set the device ID and the broker login
docker compose up -d --build
```

The container is published on host port 1883, the only port the AIO uses. See the Quick start in [docs/relay.md](docs/relay.md).

## Documentation

- [docs/relay.md](docs/relay.md): how the relay works, configuration
  reference, security model, topics, troubleshooting.
- [zendure_relay/DOCS.md](zendure_relay/DOCS.md): the Home Assistant app.

## Repository layout

| Path | Purpose |
|---|---|
| `repository.yaml` | Home Assistant app repository manifest. |
| `zendure_relay/` | The Home Assistant app: manifest, Dockerfile, entrypoint and the relay script. |
| `zendure_relay/zendure_mqtt_relay.py` | The relay. The only copy, used by both deployments. |
| `standalone/` | Docker Compose deployment, built from the repository root. |
| `docs/relay.md` | Full documentation of the relay. |
| `tests/` | Unit, app entrypoint and end-to-end tests. |

## Development

```sh
pip install -r requirements-dev.txt
ruff format --check .
ruff check .
mypy zendure_relay tests
python -m pytest -q tests
```

The integration tests start the real relay and a throwaway broker on loopback
ports and take about a minute. More in [docs/relay.md](docs/relay.md#development).

## Acknowledgements

[solarflow-bt-manager](https://github.com/reinhard-brandstaedter/solarflow-bt-manager)
was the first source used when preparing this project. It is the tool used to
point the device at a local broker over Bluetooth, and it documents the
device's MQTT topic layout. This project is independent and is not affiliated
with it. No code or text from it is included here.

## License

MIT, see [LICENSE](LICENSE).

Copyright (c) 2026 Arqsz.
