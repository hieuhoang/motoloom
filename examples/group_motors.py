#!/usr/bin/env python3
"""Run motors A and B briefly; raise the wheels before starting."""

import argparse
import asyncio

from motoloom import discover

from common import add_hub_options, select_hub, wait_for_motor


def nonzero_power(value: str) -> int:
    try:
        power = int(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("power must be an integer") from error
    if not 1 <= abs(power) <= 10:
        raise argparse.ArgumentTypeError("power must be -10..-1 or 1..10")
    return power


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    add_hub_options(parser)
    parser.add_argument("--power-a", type=nonzero_power, required=True)
    parser.add_argument("--power-b", type=nonzero_power, required=True)
    args = parser.parse_args()
    hub = select_hub(await discover(), args)
    async with hub:
        await wait_for_motor(hub, "A")
        await wait_for_motor(hub, "B")
        try:
            await hub.start_motors({"A": args.power_a, "B": args.power_b})
            await asyncio.sleep(1)
        finally:
            await hub.stop_motors(("A", "B"))
        print("Stop commands completed.")


if __name__ == "__main__":
    asyncio.run(main())
