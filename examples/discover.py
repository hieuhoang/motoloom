"""List supported hubs without connecting."""

import argparse
import asyncio

from motoloom import discover


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--timeout", type=float, default=10, help="Scan duration in seconds")
    args = parser.parse_args()
    hubs = await discover(timeout=args.timeout)
    if not hubs:
        print("No supported hubs found.")
    for hub in hubs:
        print(f"{hub.address}  {hub.name}  {hub.kind.value}  {hub.rssi} dBm")


if __name__ == "__main__":
    asyncio.run(main())
