#!/usr/bin/env python3
"""Print sensor and remote-button readings; press Ctrl+C to stop."""

import argparse
import asyncio

from motoloom import HubError, RemoteButtonState, discover

from common import add_hub_options, select_hub


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    add_hub_options(parser)
    args = parser.parse_args()
    hub = select_hub(await discover(), args)
    async with hub:
        print("Connected; waiting for readings (Ctrl+C to stop)")
        async for reading in hub.readings():
            if reading.kind == "remote_button":
                value = RemoteButtonState(reading.value).name
            elif reading.kind == "hub_button":
                value = "pressed" if reading.value else "released"
            else:
                value = reading.value
            print(f"{reading.port}: {reading.kind} = {value} (monotonic {reading.timestamp:.2f})")
            try:
                latest = hub.reading(reading.port, reading.kind)
            except HubError:
                print("  Cached value is no longer available")
            else:
                if latest.value != reading.value:
                    print(f"  Latest cached value: {latest.value}")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nStopped")
