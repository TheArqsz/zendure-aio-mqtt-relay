# Changelog

All notable changes to this app are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Documentation

- Document that the AIO always connects to port 1883 and ignores other ports,
  the port swap with the Mosquitto app, and the related troubleshooting.

## [1.0.0]

### Added

- Initial release.
- Accepts the anonymous MQTT 3.1 connection of a Zendure AIO 2400 and forwards
  it to the Home Assistant MQTT broker with Supervisor credentials.
- Source address allow-list, publish filter and message time-to-live.
- MQTT discovery entities for relay status, uplink age and drop counters.
