"""Throwaway amqtt broker used as the fake remote (HA) broker in integration tests."""

import asyncio
import signal
import sys

from amqtt.broker import Broker


async def main(port: int):
    broker = Broker(
        {
            "listeners": {"default": {"type": "tcp", "bind": f"127.0.0.1:{port}"}},
            "plugins": {
                "amqtt.plugins.authentication.AnonymousAuthPlugin": {
                    "allow_anonymous": True
                }
            },
        }
    )
    await broker.start()
    stop = asyncio.Event()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop.set)
    await stop.wait()
    await broker.shutdown()


asyncio.run(main(int(sys.argv[1])))
