#!/usr/bin/env python3
"""Run one motor forward and backward; make sure it can move safely."""

import argparse
import asyncio

from motoloom import discover

from common import add_hub_options, select_hub, wait_for_motor


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    add_hub_options(parser)
    parser.add_argument("--port", required=True, choices=("A", "B", "C", "D"))
    args = parser.parse_args()
    hub = select_hub(await discover(), args)
    async with hub:
        await wait_for_motor(hub, args.port)
        print(f"Starting {args.port} forward at power 4")
        await hub.start_motor(args.port, 4)
        await asyncio.sleep(2)
        print("Changing power to 8")
        await hub.set_power(args.port, 8)
        await asyncio.sleep(2)
        await hub.stop_motor(args.port)
        await asyncio.sleep(1)
        print("Running in reverse at power 4")
        await hub.start_motor(args.port, -4)
        await asyncio.sleep(2)
        await hub.stop_motor(args.port)
        print("Stopped")
    print("Disconnected")


if __name__ == "__main__":
    asyncio.run(main())
