"""Pytest configuration: import path and required relay settings."""

import os
import sys

TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
RELAY_DIR = os.path.join(os.path.dirname(TESTS_DIR), "zendure_relay")
sys.path.insert(0, RELAY_DIR)
sys.path.insert(0, TESTS_DIR)

os.environ.pop("MQTT_TOPIC_PREFIX", None)
os.environ["MQTT_DEVICE_ID"] = "deviceId"
