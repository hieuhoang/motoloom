#!/usr/bin/env python3
"""Connect two selected hubs at the same time without moving motors."""

import argparse
import asyncio
from contextlib import AsyncExitStack

from motoloom import discover

from common import add_hub_options, select_hub


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    add_hub_options(parser)
    add_hub_options(parser, other=True)
    args = parser.parse_args()
    if args.address.lower() == args.other_address.lower():
        parser.error("Choose two different hub addresses")
    devices = await discover()
    first = select_hub(devices, args)
    second = select_hub(devices, args, other=True)
    async with AsyncExitStack() as stack:
        await stack.enter_async_context(first)
        await stack.enter_async_context(second)
        await asyncio.sleep(2)
        for hub in (first, second):
            if not hub.connected:
                raise RuntimeError(f"{hub.device.name} disconnected unexpectedly")
            print(f"{hub.device.name}: connected, peripherals={hub.peripherals}")
    print("Both hubs disconnected")


if __name__ == "__main__":
    asyncio.run(main())
