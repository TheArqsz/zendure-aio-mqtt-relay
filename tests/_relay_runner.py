"""Run the real relay with optional test-only fault injection (TEST_FAULT env)."""

import asyncio
import os
import sys
import time

import zendure_mqtt_relay as relay

relay.HEARTBEAT_INTERVAL_S = 1

if os.getenv("TEST_FAULT") == "1":
    original_up = relay.forward_uplink_item
    original_down = relay.forward_downlink_item

    def faulty_up(remote, item, now=None):
        topic = item[1]
        if topic.endswith("/boom"):
            raise RuntimeError("injected worker failure")
        if topic.endswith("/die"):
            raise SystemExit("injected worker death")
        return original_up(remote, item, now)

    def slow_down(local, item):
        if item[1].endswith("/slow"):
            time.sleep(float(os.getenv("TEST_SLOW_S", "2")))
        return original_down(local, item)

    relay.forward_uplink_item = faulty_up
    relay.forward_downlink_item = slow_down

sys.exit(asyncio.run(relay.run()))
