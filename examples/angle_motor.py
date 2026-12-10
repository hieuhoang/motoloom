#!/usr/bin/env python3
"""Move a LEGO encoder motor to angles relative to its starting position."""

import argparse
import asyncio

from motoloom import discover

from common import add_hub_options, select_hub, wait_for_motor


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    add_hub_options(parser)
    parser.add_argument("--port", required=True, choices=("A", "B", "C", "D"))
    parser.add_argument("--speed", type=int, choices=range(1, 101), default=30,
                        metavar="1-100", help="Motor speed from 1 to 100")
    args = parser.parse_args()
    hub = select_hub(await discover(), args)
    async with hub:
        await wait_for_motor(hub, args.port)
        if not hub.supports_motor_position(args.port):
            raise RuntimeError(f"Motor on {args.port} does not support angle control")
        print("Setting current position to zero")
        await hub.set_motor_zero(args.port)
        for angle in (90, -90, 0):
            print(f"Moving to {angle} degrees")
            await hub.move_motor_to_angle(args.port, angle, speed=args.speed)
            await asyncio.sleep(1)
            print(f"Latest encoder reading: {hub.reading(args.port, 'motor_angle').value}")
        await hub.stop_motor(args.port)
    print("Disconnected")


if __name__ == "__main__":
    asyncio.run(main())
