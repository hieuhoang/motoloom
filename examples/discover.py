#!/usr/bin/env python3
"""List supported hubs without connecting."""

import argparse
import asyncio

from motoloom import HubScanner, discover


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--timeout", type=float, default=10, help="Scan duration in seconds")
    parser.add_argument("--monitor", action="store_true",
                        help="Continuously print advertisements and button states")
    args = parser.parse_args()
    if args.monitor:
        async with HubScanner() as scanner:
            async for event in scanner.advertisements():
                print(f"{event.hub.address}  {event.hub.name}  {event.hub.kind.value}"
                      f"  {event.hub.rssi} dBm  button={event.button_pressed}"
                      f"{' (inferred release)' if event.synthetic else ''}")
        return
    hubs = await discover(timeout=args.timeout)
    if not hubs:
        print("No supported hubs found.")
    for hub in hubs:
        print(f"{hub.address}  {hub.name}  {hub.kind.value}  {hub.rssi} dBm")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nStopped")
