#!/usr/bin/env python3
"""Wait for a calibrated distance threshold without moving motors."""

import argparse
import asyncio

from motoloom import SensorReading, discover

from common import add_hub_options, select_hub


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    add_hub_options(parser)
    parser.add_argument("--port", required=True, help="Distance sensor port, e.g. C")
    parser.add_argument("--threshold", required=True, type=int, choices=range(11))
    parser.add_argument("--near-is", required=True, choices=("lower", "higher"))
    args = parser.parse_args()
    hub = select_hub(await discover(), args)

    def at_threshold(reading: SensorReading) -> bool:
        if isinstance(reading.value, bool) or not isinstance(reading.value, int):
            raise ValueError(f"Invalid distance reading: {reading.value!r}")
        return (reading.value <= args.threshold if args.near_is == "lower"
                else reading.value >= args.threshold)

    async with hub:
        print("Waiting up to 10 seconds for the threshold; move an object towards the sensor.")
        reading = await hub.wait_for_reading(
            args.port, "distance", predicate=at_threshold, timeout=10, max_age=2,
        )
        print(f"{reading.port}: distance={reading.value}")


if __name__ == "__main__":
    asyncio.run(main())
